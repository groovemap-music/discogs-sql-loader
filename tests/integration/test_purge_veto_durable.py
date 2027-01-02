"""The purge veto on real RabbitMQ and real PostgreSQL, through the real handler.

A record in the DLQ never refreshed its row, so a purge would delete a current record. This
proves the veto survives what process memory cannot: a restart between the dead-letter and the
signal, and a dead-letter the broker made itself, which this process never hears about.
"""

from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, patch

import aio_pika
import psycopg
import pytest
import pytest_asyncio
import structlog
from common import AsyncPostgreSQLPool, WriteAdmission
from meteorjson import dumps

import tableinator.tableinator as service
from tableinator.batch_processor import BatchConfig, PostgreSQLBatchProcessor
from tableinator.extraction_latch import probe_latch_relation


if TYPE_CHECKING:
    from collections.abc import AsyncIterator


pytestmark = [pytest.mark.asyncio, pytest.mark.integration, pytest.mark.timeout(60)]

# Preserved before the default suite fixture stubs them: these are what is under test.
_DEAD_LETTERS_WAITING = service.dead_letters_waiting
_PURGE_WAS_VETOED = service.purge_was_vetoed
_RECORD_PURGE_VETO = service.record_purge_veto
_CONSECUTIVE_PURGE_VETOES = service.consecutive_purge_vetoes

DATA_TYPE = "artists"
FRESH_IDS = ("2", "3", "4", "5")
STALE_ID = "1"
STALE_AT = "2026-01-15T00:00:00Z"


@dataclass
class Stack:
    url: str
    dsn: str
    pool: AsyncPostgreSQLPool
    connection: aio_pika.abc.AbstractRobustConnection
    channel: aio_pika.abc.AbstractChannel
    queue: aio_pika.abc.AbstractQueue
    dlq: aio_pika.abc.AbstractQueue
    consuming: list[str]
    settled: asyncio.Queue[str]

    async def publish(self, body: bytes) -> None:
        await self.channel.default_exchange.publish(
            aio_pika.Message(body, delivery_mode=aio_pika.DeliveryMode.PERSISTENT), routing_key=self.queue.name
        )

    async def consume(self) -> None:
        handler = service.make_data_handler(DATA_TYPE)

        async def handle(message: aio_pika.abc.AbstractIncomingMessage) -> None:
            await handler(message)
            if b"extraction_complete" in message.body:
                self.settled.put_nowait("marker")

        self.consuming.append(await self.queue.consume(handle))

    async def stop_consuming(self) -> None:
        await self.queue.cancel(self.consuming.pop())

    async def load_rows(self, dump_version: str | None = None) -> None:
        """Write one row to go stale and four current ones, through the real batch path."""
        for record_id in (STALE_ID, *FRESH_IDS):
            await self.publish(self.record(record_id, dump_version))
        assert service.batch_processor is not None
        async with asyncio.timeout(20):
            while await self.rows() != 1 + len(FRESH_IDS):
                await service.batch_processor.flush_queue(DATA_TYPE)
                await asyncio.sleep(0.05)
        async with await psycopg.AsyncConnection.connect(self.dsn, autocommit=True) as connection:
            await connection.execute("UPDATE artists SET updated_at = %s WHERE data_id = %s", (STALE_AT, STALE_ID))

    @staticmethod
    def record(record_id: str, dump_version: str | None, sha: str | None = None) -> bytes:
        body: dict[str, Any] = {"id": record_id, "name": f"Artist {record_id}", "sha256": (sha or record_id) * 64}
        if dump_version is not None:
            body["dump_version"] = dump_version
        return dumps(body)

    async def settle_batch(self, count: int, dead: int = 0) -> None:
        """Wait for `count` published records to settle: all but `dead` acknowledged, `dead` in the DLQ."""
        assert service.batch_processor is not None
        observer = service.batch_processor._observer
        target = count - dead  # a fresh processor per batch, so the count starts at zero
        async with asyncio.timeout(20):
            while observer.processed_counts[DATA_TYPE] < target:
                await asyncio.sleep(0.02)
        await self.dead_lettered(dead)

    async def rows(self) -> int:
        async with await psycopg.AsyncConnection.connect(self.dsn) as connection:
            cursor = await connection.execute("SELECT count(*) FROM artists")
            row = await cursor.fetchone()
        assert row is not None
        return int(row[0])

    async def vetoed(self, version: str) -> list[str]:
        async with await psycopg.AsyncConnection.connect(self.dsn) as connection:
            cursor = await connection.execute(
                "SELECT purge_vetoed FROM loader_extraction_latch WHERE loader = 'discogs' AND version = %s", (version,)
            )
            row = await cursor.fetchone()
        return list(row[0]) if row else []

    async def signal(self, version: str) -> None:
        await self.publish(
            dumps(
                {
                    "type": "extraction_complete",
                    "version": version,
                    "started_at": "2026-02-02T00:00:00Z",
                    "record_counts": {DATA_TYPE: 5},
                    "total_processed": 5,
                }
            )
        )
        await asyncio.wait_for(self.settled.get(), 20)

    async def dead_lettered(self, count: int) -> None:
        async with asyncio.timeout(20):
            while await _DEAD_LETTERS_WAITING(DATA_TYPE) != count:
                await asyncio.sleep(0.05)


def fresh_processor(stack_pool: AsyncPostgreSQLPool, admission: WriteAdmission, *, guard: bool = False, batch: int = 10) -> PostgreSQLBatchProcessor:
    """What a restart leaves: a processor that has never heard of any dead letter.

    `batch` is also the smallest batch, so a processor flushes exactly when that many records have arrived.
    """
    config = BatchConfig(batch_size=batch, min_batch_size=min(batch, 10), flush_interval=0.05)
    return PostgreSQLBatchProcessor(stack_pool, config, admission, version_guard=guard, completion_latch=service.extraction_latch)


@pytest_asyncio.fixture
async def stack() -> AsyncIterator[Stack]:
    url = os.environ.get("TEST_AMQP_URL")
    dsn = os.environ.get("TEST_DATABASE_URL")
    if not url or not dsn:
        pytest.skip("scripts/test-consumer-recovery.sh must set TEST_AMQP_URL and TEST_DATABASE_URL")

    pool = AsyncPostgreSQLPool(connection_params={"conninfo": dsn}, min_connections=1, max_connections=4, max_retries=1, health_check_interval=3600)
    await pool.initialize()
    admission = WriteAdmission(2)
    latch = await probe_latch_relation(pool, structlog.get_logger(__name__))
    assert latch is not None

    connection = await aio_pika.connect_robust(url)
    channel = await connection.channel(publisher_confirms=True)
    await channel.set_qos(prefetch_count=20, global_=False)
    dlx_name = service.catalog_dead_letter_exchange_name(service.AMQP_CONSUMER_NAME, DATA_TYPE)
    exchange = await channel.declare_exchange(dlx_name, service.AMQP_EXCHANGE_TYPE, durable=True, auto_delete=False)
    dlq = await channel.declare_queue(
        name=service.catalog_dead_letter_queue_name(service.AMQP_CONSUMER_NAME, DATA_TYPE), durable=True, arguments={"x-queue-type": "classic"}
    )
    await dlq.bind(exchange)
    queue = await channel.declare_queue(
        name=service.catalog_queue_name(service.AMQP_CONSUMER_NAME, DATA_TYPE),
        durable=True,
        arguments={"x-queue-type": "quorum", "x-dead-letter-exchange": dlx_name, "x-delivery-limit": 20},
    )
    await queue.purge()
    await dlq.purge()
    built = Stack(url, dsn, pool, connection, channel, queue, dlq, [], asyncio.Queue())

    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as admin:
        await admin.execute("DELETE FROM loader_extraction_latch WHERE loader = 'discogs'")
        await admin.execute("TRUNCATE artists CASCADE")

    with (
        patch.object(service, "active_connection", connection),
        patch.object(service, "dead_letters_waiting", _DEAD_LETTERS_WAITING),
        patch.object(service, "purge_was_vetoed", _PURGE_WAS_VETOED),
        patch.object(service, "record_purge_veto", _RECORD_PURGE_VETO),
        patch.object(service, "consecutive_purge_vetoes", _CONSECUTIVE_PURGE_VETOES),
        patch.object(service, "connection_pool", pool),
        patch.object(service, "write_admission", admission),
        patch.object(service, "extraction_latch", latch),
        patch.object(service, "durable_refresh_active", False),
        patch.object(service, "batch_processor", fresh_processor(pool, admission)),
        patch.object(service, "BATCH_MODE", True),
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "CONSUMER_CANCEL_DELAY", 0),
        patch.object(service, "refresh_derived_relations", _no_refresh),
    ):
        await built.consume()
        try:
            yield built
        finally:
            await queue.delete(if_unused=False, if_empty=False)
            await dlq.delete(if_unused=False, if_empty=False)
            await connection.close()
            await pool.close()


async def _no_refresh(*_args: Any, **_kwargs: Any) -> None:
    return None


async def poison(stack: Stack, waiting: int = 1) -> None:
    """A record PostgreSQL itself refuses: jsonb cannot hold a NUL, so it is dead-lettered."""
    await stack.publish(dumps({"id": "99", "name": "bad\x00name", "sha256": "9" * 64}))
    assert service.batch_processor is not None
    async with asyncio.timeout(20):
        while not service.batch_processor.had_dlq_nacks(DATA_TYPE):
            await service.batch_processor.flush_queue(DATA_TYPE)
            await asyncio.sleep(0.02)
    await stack.dead_lettered(waiting)


async def test_a_clean_type_purges_and_records_no_veto(stack: Stack) -> None:
    await stack.load_rows()
    await stack.signal("20260201")
    assert await stack.rows() == len(FRESH_IDS)
    assert await stack.vetoed("20260201") == []


async def test_a_restart_between_the_dead_letter_and_the_signal_still_vetoes(stack: Stack) -> None:
    await stack.load_rows()
    await poison(stack)
    assert service.batch_processor is not None
    assert service.batch_processor.had_dlq_nacks(DATA_TYPE)

    with patch.object(service, "batch_processor", fresh_processor(stack.pool, service.write_admission)):
        assert not service.batch_processor.had_dlq_nacks(DATA_TYPE)
        await stack.signal("20260201")

    assert await stack.rows() == 1 + len(FRESH_IDS)
    assert await stack.vetoed("20260201") == [DATA_TYPE]


async def test_a_broker_delivery_limit_dead_letter_vetoes(stack: Stack) -> None:
    """Twenty-one closed channels: the broker dead-letters and this process never knows."""
    await stack.load_rows()
    await stack.stop_consuming()
    await stack.publish(dumps({"id": "77", "name": "never settled", "sha256": "7" * 64}))
    for _ in range(21):
        connection = await aio_pika.connect(stack.url)
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)
        queue = await channel.declare_queue(stack.queue.name, passive=True)
        arrived = asyncio.Event()

        async def hold(_message: aio_pika.abc.AbstractIncomingMessage, arrived: asyncio.Event = arrived) -> None:
            arrived.set()

        await queue.consume(hold)
        await asyncio.wait_for(arrived.wait(), 5)
        await connection.close()
    await stack.dead_lettered(1)
    message = await stack.dlq.get(fail=True, timeout=5)
    assert message is not None
    assert (message.headers or {})["x-first-death-reason"] == "delivery_limit"
    await message.nack(requeue=True)
    await stack.dead_lettered(1)
    await stack.consume()
    assert service.batch_processor is not None
    assert not service.batch_processor.had_dlq_nacks(DATA_TYPE)

    await stack.signal("20260201")

    assert await stack.rows() == 1 + len(FRESH_IDS)
    assert await stack.vetoed("20260201") == [DATA_TYPE]


async def test_clearing_the_dlq_lets_the_next_extraction_purge(stack: Stack) -> None:
    """The operator path: the dead letter is handled, and the next dump purges."""
    await stack.load_rows()
    await poison(stack)
    await stack.signal("20260201")
    assert await stack.rows() == 1 + len(FRESH_IDS)

    await stack.dlq.purge()
    await stack.signal("20260301")

    assert await stack.rows() == len(FRESH_IDS)
    assert await stack.vetoed("20260301") == []


async def test_two_vetoed_extractions_alert_across_a_restart_and_the_veto_still_holds(stack: Stack) -> None:
    await stack.load_rows()
    await poison(stack)
    with patch.object(service.telemetry, "record_purge_consecutive_vetoes") as gauge, patch.object(service, "logger", wraps=service.logger) as logger:
        await stack.signal("20260201")
        assert gauge.call_args.args == (DATA_TYPE, 1)
        assert logger.error.call_count == 0

        with patch.object(service, "batch_processor", fresh_processor(stack.pool, service.write_admission)):
            await stack.signal("20260301")

        assert gauge.call_args.args == (DATA_TYPE, 2)
        assert logger.error.call_count == 1
    assert await stack.rows() == 1 + len(FRESH_IDS)


async def test_one_veto_then_a_clean_purge_does_not_alert(stack: Stack) -> None:
    await stack.load_rows()
    await poison(stack)
    with patch.object(service.telemetry, "record_purge_consecutive_vetoes") as gauge, patch.object(service, "logger", wraps=service.logger) as logger:
        await stack.signal("20260201")
        assert gauge.call_args.args == (DATA_TYPE, 1)
        await stack.dlq.purge()
        await stack.signal("20260301")
        assert gauge.call_args.args == (DATA_TYPE, 0)
        assert logger.error.call_count == 0
    assert await stack.rows() == len(FRESH_IDS)


async def test_a_non_batch_rejection_vetoes(stack: Stack) -> None:
    """Non-batch mode has no in-memory flag at all, so the broker's DLQ is what carries the veto."""
    await stack.load_rows()
    with patch.object(service, "BATCH_MODE", False), patch.object(service, "batch_processor", None):
        await stack.publish(dumps({"id": "99", "name": "bad\x00name", "sha256": "9" * 64}))
        await stack.dead_lettered(1)
        await stack.signal("20260201")

    assert await stack.rows() == 1 + len(FRESH_IDS)
    assert await stack.vetoed("20260201") == [DATA_TYPE]


# ── gm-discogs-sql-loader-tzlf: the veto for a refused record with no dump_version ────────────────
# The refused delivery is dead-lettered, so the broker holds the veto. These run with the ordering guard
# on, against the promoted schema's own `dump_version` column, on real RabbitMQ and PostgreSQL.

STORED = "20261201"
OLDER = "20261101"
SIGNALLED = "20261215"


@pytest_asyncio.fixture
async def guarded(stack: Stack) -> AsyncIterator[Stack]:
    """The ordering guard on, with rows stored at STORED. Each test brings its own batch processor."""
    with patch.object(service, "version_guard", True):
        with batching(1 + len(FRESH_IDS)):
            await stack.load_rows(STORED)
            await stack.settle_batch(1 + len(FRESH_IDS))
        async with await psycopg.AsyncConnection.connect(stack.dsn, autocommit=True) as connection:
            await connection.execute("UPDATE artists SET updated_at = %s WHERE data_id = %s", (STALE_AT, STALE_ID))
        yield stack


def batching(size: int) -> Any:
    """A processor, guard on, that writes one batch of exactly `size` records."""
    admission, pool = service.write_admission, service.connection_pool
    assert admission is not None
    assert pool is not None
    return patch.object(service, "batch_processor", fresh_processor(pool, admission, guard=True, batch=size))


def restart() -> Any:
    """What a restart leaves: no process memory of the refusal, the guard still on."""
    admission, pool = service.write_admission, service.connection_pool
    assert admission is not None
    assert pool is not None
    return patch.object(service, "batch_processor", fresh_processor(pool, admission, guard=True))


async def test_an_unversioned_refusal_in_batch_mode_vetoes_across_a_restart(guarded: Stack) -> None:
    with batching(1):
        await guarded.publish(Stack.record("2", None, "a"))
        await guarded.settle_batch(1, dead=1)
        assert service.batch_processor is not None
        assert service.batch_processor.had_dlq_nacks(DATA_TYPE)
    assert await guarded.rows() == 1 + len(FRESH_IDS)

    with restart():
        assert service.batch_processor is not None
        assert not service.batch_processor.had_dlq_nacks(DATA_TYPE)
        await guarded.signal(SIGNALLED)

    assert await guarded.rows() == 1 + len(FRESH_IDS)
    assert await guarded.vetoed(SIGNALLED) == [DATA_TYPE]


async def test_an_unversioned_refusal_in_single_mode_vetoes_across_a_restart(guarded: Stack) -> None:
    with patch.object(service, "BATCH_MODE", False), patch.object(service, "batch_processor", None):
        await guarded.publish(Stack.record("2", None, "a"))
        await guarded.dead_lettered(1)
        await guarded.signal(SIGNALLED)

    assert await guarded.rows() == 1 + len(FRESH_IDS)
    assert await guarded.vetoed(SIGNALLED) == [DATA_TYPE]


async def test_a_mixed_batch_dead_letters_only_the_unversioned_copy_and_vetoes(guarded: Stack) -> None:
    """The stored row is newer than both copies. The versioned one is a late replay and is acknowledged."""
    with batching(2):
        await guarded.publish(Stack.record("2", OLDER, "b"))
        await guarded.publish(Stack.record("2", None, "a"))
        await guarded.settle_batch(2, dead=1)
    message = await guarded.dlq.get(fail=True, timeout=5)
    assert message is not None
    assert b"dump_version" not in message.body
    await message.nack(requeue=True)
    await guarded.dead_lettered(1)

    with restart():
        await guarded.signal(SIGNALLED)

    assert await guarded.rows() == 1 + len(FRESH_IDS)
    assert await guarded.vetoed(SIGNALLED) == [DATA_TYPE]


async def test_a_mixed_batch_whose_versioned_copy_is_written_refreshes_the_row_and_vetoes_nothing(guarded: Stack) -> None:
    with batching(2):
        await guarded.publish(Stack.record("2", "20270101", "b"))
        await guarded.publish(Stack.record("2", None, "a"))
        await guarded.settle_batch(2)

    await guarded.signal(SIGNALLED)

    assert await guarded.rows() == len(FRESH_IDS)
    assert await guarded.vetoed(SIGNALLED) == []


async def test_a_late_versioned_replay_is_acknowledged_and_does_not_block_the_purge(guarded: Stack) -> None:
    with batching(1):
        await guarded.publish(Stack.record("2", OLDER, "b"))
        await guarded.settle_batch(1)

    await guarded.signal(SIGNALLED)

    assert await guarded.rows() == len(FRESH_IDS)
    assert await guarded.vetoed(SIGNALLED) == []


async def test_a_whole_unversioned_dump_overflowing_the_capped_dlq_still_vetoes(guarded: Stack) -> None:
    """The production DLQ is capped with drop-head. A dump of unversioned records pushes the oldest dead
    letters out, but the queue is never empty, so the veto holds. What it pushes out is the cost: see
    docs/operations.md, Unversioned dead letters."""
    cap = 2
    await guarded.dlq.delete(if_unused=False, if_empty=False)
    dlx_name = service.catalog_dead_letter_exchange_name(service.AMQP_CONSUMER_NAME, DATA_TYPE)
    guarded.dlq = await guarded.channel.declare_queue(
        name=service.catalog_dead_letter_queue_name(service.AMQP_CONSUMER_NAME, DATA_TYPE),
        durable=True,
        arguments={"x-queue-type": "classic", "x-max-length": cap, "x-overflow": "drop-head"},
    )
    await guarded.dlq.bind(await guarded.channel.get_exchange(dlx_name))

    with batching(1 + len(FRESH_IDS)):
        for record_id in (STALE_ID, *FRESH_IDS):
            await guarded.publish(Stack.record(record_id, None, "a"))
        # Every delivery is refused and dead-lettered; the broker keeps only the newest `cap`.
        observer = service.batch_processor._observer  # type: ignore[union-attr]
        async with asyncio.timeout(20):
            while sum(observer.outstanding_accepted().values()) or not observer.had_dlq_nacks(DATA_TYPE):
                await asyncio.sleep(0.02)
        await guarded.dead_lettered(cap)

    with restart():
        await guarded.signal(SIGNALLED)

    assert await guarded.rows() == 1 + len(FRESH_IDS)
    assert await guarded.vetoed(SIGNALLED) == [DATA_TYPE]


async def test_an_unreadable_dlq_depth_never_purges(guarded: Stack) -> None:
    with patch.object(service, "dead_letters_waiting", AsyncMock(return_value=None)):
        await guarded.signal(SIGNALLED)

    assert await guarded.rows() == 1 + len(FRESH_IDS)
    assert await guarded.vetoed(SIGNALLED) == [DATA_TYPE]


# ── gm-discogs-sql-loader-pgvf ───────────────────────────────────────────────────────────────────
# F3: a purged row leaves no version to compare an old dead letter with. The completed extraction does.


async def ids(stack: Stack) -> list[str]:
    async with await psycopg.AsyncConnection.connect(stack.dsn) as connection:
        rows = await (await connection.execute("SELECT data_id FROM artists ORDER BY data_id")).fetchall()
    return [str(row[0]) for row in rows]


async def replay(stack: Stack, mode: str, record_id: str, dump_version: str) -> None:
    """Redeliver one record through the real queue and handler, and wait until it is acknowledged."""
    if mode == "batch":
        with batching(1):
            await stack.publish(Stack.record(record_id, dump_version))
            await stack.settle_batch(1)
        return
    write = service.PostgreSQLRecordPersistence.persist_record
    settled: list[str] = []

    async def persist(self: Any, *args: Any, **kwargs: Any) -> str:
        outcome = await write(self, *args, **kwargs)
        settled.append(outcome)
        return outcome

    with (
        patch.object(service, "BATCH_MODE", False),
        patch.object(service, "batch_processor", None),
        patch.object(service.PostgreSQLRecordPersistence, "persist_record", persist),
    ):
        await stack.publish(Stack.record(record_id, dump_version))
        async with asyncio.timeout(20):
            while not settled:
                await asyncio.sleep(0.02)
    await stack.dead_lettered(0)


@pytest.mark.parametrize("mode", ["batch", "single"])
@pytest.mark.parametrize("restarted", [False, True])
async def test_an_old_dead_letter_does_not_bring_back_a_purged_row(guarded: Stack, mode: str, restarted: bool) -> None:
    await guarded.signal(SIGNALLED)
    assert await ids(guarded) == list(FRESH_IDS)

    latch = service.extraction_latch
    if restarted:
        # A new process knows only what its startup probe finds.
        latch = await probe_latch_relation(guarded.pool, structlog.get_logger(__name__))
        assert latch is not None
        assert latch is not service.extraction_latch
    with patch.object(service, "extraction_latch", latch):
        await replay(guarded, mode, STALE_ID, STORED)

    assert await ids(guarded) == list(FRESH_IDS)


@pytest.mark.parametrize("mode", ["batch", "single"])
async def test_the_completed_extractions_own_records_and_newer_ones_are_still_written(guarded: Stack, mode: str) -> None:
    """A dead letter of the completed extraction itself is replayed to refresh its row, so it must be written."""
    await guarded.signal(SIGNALLED)

    await replay(guarded, mode, "6", SIGNALLED)
    await replay(guarded, mode, "7", "20270101")

    assert await ids(guarded) == [*FRESH_IDS, "6", "7"]


@pytest.mark.parametrize("mode", ["batch", "single"])
async def test_a_first_import_is_not_refused(guarded: Stack, mode: str) -> None:
    """An empty table with no completed extraction of its own takes any dump, whatever other types finished."""
    async with await psycopg.AsyncConnection.connect(guarded.dsn, autocommit=True) as admin:
        await admin.execute("TRUNCATE artists CASCADE")
        await admin.execute("INSERT INTO loader_extraction_latch (loader, version, signals) VALUES ('discogs', '20261215', ARRAY['labels'])")
        await admin.execute("INSERT INTO loader_extraction_latch (loader, version, signals) VALUES ('musicbrainz', '20261215', ARRAY['artists'])")
        # Neither of these can name a dump that exists, so neither may hold an import back.
        await admin.execute(
            "INSERT INTO loader_extraction_latch (loader, version, signals) "
            "VALUES ('discogs', '20269999', ARRAY['artists']), ('discogs', '99991231', ARRAY['artists'])"
        )
    try:
        await replay(guarded, mode, "1", "20200101")
        assert await ids(guarded) == ["1"]
    finally:
        async with await psycopg.AsyncConnection.connect(guarded.dsn, autocommit=True) as admin:
            await admin.execute("DELETE FROM loader_extraction_latch WHERE loader = 'musicbrainz'")


# F4: a refused terminal marker names no row, so it must not stop the purge. A record still must.


async def refuse_marker(stack: Stack, waiting: int) -> None:
    """Send an extraction_complete the handler refuses to the DLQ."""
    await stack.publish(dumps({"type": "extraction_complete", "version": "20260115", "started_at": "2026-02-02T00:00:00Z", "record_counts": "x"}))
    await asyncio.wait_for(stack.settled.get(), 20)
    await stack.dead_lettered(waiting)


async def test_refused_markers_in_the_dlq_do_not_veto(stack: Stack) -> None:
    await stack.load_rows()
    for waiting in range(1, 7):
        await refuse_marker(stack, waiting)

    await stack.signal("20260201")

    assert await stack.rows() == len(FRESH_IDS)
    assert await stack.vetoed("20260201") == []
    # Read, not consumed: the operator still finds every one of them.
    await stack.dead_lettered(6)


@pytest.mark.parametrize("record_first", [True, False])
async def test_an_unrefreshed_record_among_refused_markers_still_vetoes(stack: Stack, record_first: bool) -> None:
    await stack.load_rows()
    if record_first:
        await poison(stack)
        await refuse_marker(stack, 2)
    else:
        await refuse_marker(stack, 1)
        await poison(stack, 2)

    # A restart, so the broker is the only thing that knows.
    with patch.object(service, "batch_processor", fresh_processor(stack.pool, service.write_admission)):
        await stack.signal("20260201")

    assert await stack.rows() == 1 + len(FRESH_IDS)
    assert await stack.vetoed("20260201") == [DATA_TYPE]
    await stack.dead_lettered(2)
    first = await stack.dlq.get(fail=True, timeout=5)
    assert first is not None
    assert (b"extraction_complete" in first.body) is not record_first, "the peek must put messages back in their places"
    await first.nack(requeue=True)
