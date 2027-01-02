"""A PostgreSQL outage longer than 1,024 consecutive transient failures settles or keeps every message.

`groovemap-runtime` before 0.3.3 computed its retry delay as `multiplier ** failures` before applying
the cap, so the 1,025th failure in a row raised OverflowError. `run_delivery` then left the message
unsettled, and the batch engine dropped the batch it had taken and reported nothing pending.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aio_pika.abc import AbstractIncomingMessage
from common.outage_backoff import OutageBackoff
from psycopg.errors import OperationalError

from tableinator.batch_processor import BatchWriteResult, PostgreSQLBatchProcessor
from tableinator.tableinator import on_data_message
from tests.hashes import content_hash
from tests.test_batch_processor import processor_config


OUTAGE_LENGTH = 1_100  # past the 1,024 failures a float power survives


@pytest.fixture(autouse=True)
def fast_outage_backoff() -> None:
    """Override the suite-wide stub: this module exercises the runtime's real delay calculation."""


@pytest.mark.asyncio
@patch("tableinator.tableinator.shutdown_requested", False)
async def test_delivery_path_settles_every_message_through_a_1100_failure_outage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr("common.outage_backoff.asyncio.sleep", fake_sleep)
    pool = MagicMock()
    pool.connection.side_effect = OperationalError("Database unavailable")
    backoff = OutageBackoff("test")
    messages = []

    with patch("tableinator.tableinator.connection_pool", pool), patch("tableinator.tableinator.outage_backoff", backoff):
        for _ in range(OUTAGE_LENGTH):
            message = AsyncMock(spec=AbstractIncomingMessage)
            message.body = b'{"id": "1", "sha256": "aaa9402664f1a41f40ebbc52c9993eb66aeb366602958fdfaa283b71e64db123"}'
            message.routing_key = "artists"
            message.headers = {}
            messages.append(message)
            await on_data_message(message, "artists")

    assert backoff.consecutive_failures == OUTAGE_LENGTH
    for message in messages:
        message.nack.assert_called_once_with(requeue=True)
        message.ack.assert_not_called()
    assert len(sleeps) == OUTAGE_LENGTH
    assert max(sleeps) == backoff.max_delay  # the delay stays at the cap however long the outage


@pytest.mark.asyncio
async def test_batch_engine_keeps_the_message_pending_through_a_1100_failure_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    async def no_sleep(_delay: float) -> None:
        return None

    clock = [1_000.0]
    monkeypatch.setattr("asyncio.sleep", no_sleep)
    monkeypatch.setattr("common.batch.monotonic", lambda: clock[0])
    processor = PostgreSQLBatchProcessor(
        MagicMock(),
        processor_config(batch_size=1, max_flush_retries=1, backoff_initial=0.001, backoff_max=1.0, backoff_multiplier=2.0),
    )
    processor._process_batch = AsyncMock(side_effect=OperationalError("down"))  # type: ignore[method-assign]
    ack = AsyncMock()
    nack = AsyncMock()

    assert await processor.add_message("artists", {"id": "1", "sha256": content_hash("h")}, ack, nack)
    for _ in range(OUTAGE_LENGTH - 1):
        clock[0] += 1.01  # the engine holds the key off for at most backoff_max
        assert not await processor.flush_queue("artists")  # never reports "nothing pending" while it is unwritten
        assert processor.get_stats()["pending"]["artists"] == 1

    ack.assert_not_awaited()
    nack.assert_not_awaited()
    assert processor._process_batch.await_count == OUTAGE_LENGTH  # the first write ran on add_message

    processor._process_batch = AsyncMock(return_value=BatchWriteResult(set(), set(), set()))  # type: ignore[method-assign]
    clock[0] += 1.01
    assert await processor.flush_queue("artists")
    ack.assert_awaited_once()
