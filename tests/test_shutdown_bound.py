"""The shutdown flush is bounded below Docker's stop grace and never settles what it did not write."""

from __future__ import annotations

import asyncio
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from psycopg.errors import OperationalError

import tableinator.tableinator as service
from tableinator.batch_processor import BatchConfig, BatchWriteResult, PostgreSQLBatchProcessor
from tests.hashes import content_hash


def make_processor(**overrides: Any) -> PostgreSQLBatchProcessor:
    values: dict[str, Any] = {
        "batch_size": 100,
        "flush_interval": 5.0,
        "max_pending": 200,
        "min_batch_size": 1,
        "backoff_initial": 1.0,
        "backoff_max": 30.0,
        "max_flush_retries": 5,
    }
    values.update(overrides)
    return PostgreSQLBatchProcessor(MagicMock(), BatchConfig(**values))


async def submit(processor: PostgreSQLBatchProcessor, ack: AsyncMock, nack: AsyncMock) -> None:
    assert await processor.add_message("artists", {"id": "1", "sha256": content_hash("h")}, ack, nack)
    assert processor.get_stats()["pending"]["artists"] == 1


@pytest.mark.asyncio
async def test_stuck_batch_at_shutdown_ends_within_bound_and_is_not_acked() -> None:
    processor = make_processor()
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def stuck(*_args: Any) -> BatchWriteResult:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()  # the write's transaction is rolled back by the cancelled connection context
            raise
        raise AssertionError("unreachable")

    processor._process_batch = stuck  # type: ignore[method-assign,assignment]
    ack, nack = AsyncMock(), AsyncMock()
    await submit(processor, ack, nack)

    began = time.monotonic()
    settled = await processor.flush_for_shutdown(0.3, cancel_wait_s=0.5)
    elapsed = time.monotonic() - began

    assert settled is False
    assert started.is_set()
    assert cancelled.is_set()
    assert elapsed < 2.0
    ack.assert_not_awaited()
    nack.assert_not_awaited()
    assert processor.get_stats()["pending"]["artists"] == 1


@pytest.mark.asyncio
async def test_failing_batch_at_shutdown_does_not_run_the_backoff_ladder() -> None:
    """Before: flush_all slept 1+2+4+8+16 s (31 s) retrying a failing write."""
    processor = make_processor()
    processor._process_batch = AsyncMock(side_effect=OperationalError("down"))  # type: ignore[method-assign]
    ack, nack = AsyncMock(), AsyncMock()
    await submit(processor, ack, nack)

    began = time.monotonic()
    settled = await processor.flush_for_shutdown(2.0, cancel_wait_s=0.5)

    assert time.monotonic() - began < 3.0
    assert settled is False
    ack.assert_not_awaited()
    assert processor.get_stats()["pending"]["artists"] == 1


@pytest.mark.asyncio
async def test_normal_batch_still_finishes_and_acks_at_shutdown() -> None:
    processor = make_processor()
    processor._process_batch = AsyncMock(return_value=BatchWriteResult(set(), set(), set()))  # type: ignore[method-assign]
    ack, nack = AsyncMock(), AsyncMock()
    await submit(processor, ack, nack)

    assert await processor.flush_for_shutdown(5.0) is True

    processor._process_batch.assert_awaited_once()  # type: ignore[attr-defined]
    ack.assert_awaited_once()
    nack.assert_not_awaited()
    assert processor.get_stats()["pending"]["artists"] == 0


@pytest.mark.asyncio
async def test_step_past_the_deadline_is_abandoned_and_teardown_continues() -> None:
    async def hang() -> bool:
        await asyncio.sleep(60)
        return True

    began = time.monotonic()
    assert await service.within_shutdown_deadline(hang(), time.monotonic() + 0.2, "hang") is None
    assert time.monotonic() - began < 1.0
    assert await service.within_shutdown_deadline(hang(), time.monotonic() - 1, "spent") is None


@pytest.mark.asyncio
async def test_step_inside_the_deadline_returns_its_result() -> None:
    async def quick() -> str:
        return "done"

    assert await service.within_shutdown_deadline(quick(), time.monotonic() + 5, "quick") == "done"


@pytest.mark.parametrize(("raw", "expected"), [(None, 8.0), ("", 8.0), ("2", 2.0), ("9.5", 9.5), ("600", 600.0)])
def test_shutdown_grace_parses(raw: str | None, expected: float) -> None:
    assert service.parse_shutdown_grace_s(raw) == expected


@pytest.mark.parametrize("raw", ["abc", "0", "1.9", "-3", "601", "nan"])
def test_shutdown_grace_rejects_nonsense(raw: str) -> None:
    with pytest.raises(ValueError, match="SHUTDOWN_GRACE_S"):
        service.parse_shutdown_grace_s(raw)


def test_default_grace_fits_inside_dockers_ten_second_stop() -> None:
    assert service.SHUTDOWN_GRACE_S + 1.0 < 10.0


@pytest.mark.asyncio
async def test_whole_shutdown_with_every_step_stuck_ends_inside_the_grace() -> None:
    """SIGTERM to return from main(): every teardown step hangs, the total stays under the grace + 1 s."""
    grace = 3.0
    original = (service.shutdown_requested, service.consumer_cancellation_failed)
    service.shutdown_requested = False
    forever = asyncio.Event()

    async def stuck(*_args: Any, **_kwargs: Any) -> bool:
        await forever.wait()
        return True

    async def stubborn(*_args: Any, **_kwargs: Any) -> None:
        # Swallows cancellation, as a task wedged in a driver call can.
        while not forever.is_set():
            try:
                await forever.wait()
            except asyncio.CancelledError:
                continue

    telemetry_calls: list[float] = []

    def slow_telemetry(timeout_s: float = 5.0) -> None:
        telemetry_calls.append(timeout_s)
        time.sleep(3 * timeout_s)  # an unreachable collector: three calls, each its full timeout

    async def cancel_stuck() -> None:
        service.consumer_cancellation_failed = True
        await forever.wait()

    real_sleep = asyncio.sleep

    async def sleep_trips_shutdown(delay: float) -> None:
        if delay == 1.0:
            service.shutdown_requested = True
            service.shutdown_requested_at = time.monotonic()
        await real_sleep(0)

    amqp = AsyncMock()
    channel = AsyncMock()
    queue = AsyncMock()
    queue.consume = AsyncMock(return_value="ctag")
    channel.declare_queue = AsyncMock(return_value=queue)
    channel.declare_exchange = AsyncMock(return_value=AsyncMock())
    amqp.channel = AsyncMock(return_value=channel)
    rabbit = AsyncMock()
    rabbit.connect = AsyncMock(return_value=amqp)
    pool = MagicMock()
    pool.initialize = AsyncMock()
    pool.close = AsyncMock()
    began = 0.0
    try:
        with (
            patch.dict("os.environ", {"STARTUP_DELAY": "0"}),
            patch.object(service, "SHUTDOWN_GRACE_S", grace),
            patch.object(service, "setup_logging"),
            patch.object(service, "HealthServer"),
            patch.object(service, "AsyncPostgreSQLPool", return_value=pool),
            patch.object(
                service, "probe_latch_relation", new=AsyncMock(return_value=service.LatchRelation(schema="public", table="loader_extraction_latch"))
            ),
            patch.object(service, "AsyncResilientRabbitMQ", return_value=rabbit),
            patch.object(service, "BATCH_MODE", True),
            patch.object(service, "progress_reporter", new=stubborn),
            patch.object(service, "periodic_queue_checker", new=stubborn),
            patch.object(service, "cancel_all_consumers", new=cancel_stuck),
            patch.object(service, "_reset_durable_broker", new=stuck),
            patch.object(service, "close_rabbitmq_connection", new=stuck),
            patch.object(service.PostgreSQLBatchProcessor, "periodic_flush", new=stubborn),
            patch.object(service.PostgreSQLBatchProcessor, "flush_for_shutdown", new=stuck),
            patch.object(service, "shutdown_telemetry", new=slow_telemetry),
            patch.object(service.asyncio, "sleep", side_effect=sleep_trips_shutdown),
            patch.object(service.signal, "signal"),
        ):
            began = time.monotonic()
            await service.main()
            elapsed = time.monotonic() - began
    finally:
        service.shutdown_requested, service.consumer_cancellation_failed = original
        service.reset_shutdown_clock()
        forever.set()  # release the wedged fakes so the loop can close
        await real_sleep(0.05)

    assert elapsed < grace + 1.0, f"shutdown took {elapsed:.2f} s with a {grace:g} s grace"
    assert telemetry_calls
