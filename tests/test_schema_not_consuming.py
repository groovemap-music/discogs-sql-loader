"""The start-up log and /health say the same true thing about whether the loader is consuming.

Offline: fakes only, no PostgreSQL and no RabbitMQ.
"""

import asyncio
import contextlib
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import tableinator.tableinator as service
from tableinator.durable_refresh import probe_durable_schema


STARTED = "started!"
NOT_CONSUMING = "Not consuming: the database schema is missing. Apply database-schema, then restart."


@pytest.mark.asyncio
async def test_probe_reports_every_missing_table_not_only_refresh_ones(mock_postgres_connection: AsyncMock, mock_async_pool: Any) -> None:
    cursor = mock_postgres_connection.cursor.return_value
    cursor.fetchall.side_effect = [[], [("artists",), ("releases",)]]
    gaps: list[str] = []
    assert not await probe_durable_schema(mock_async_pool(mock_postgres_connection), MagicMock(), gaps)
    assert gaps == ["labels", "loader_derived_refresh_cursor", "loader_derived_refresh_job", "loader_extraction_latch", "masters"]


def test_health_body_says_why_when_the_schema_is_missing() -> None:
    with (
        patch.object(service, "durable_refresh_active", True),
        patch.object(service, "durable_refresh_ready", False),
        patch.object(service, "schema_missing_tables", ["artists", "loader_derived_refresh_job"]),
        patch.object(service, "connection_pool", MagicMock()),
    ):
        body = service.get_health_data()
    assert body["status"] == "unhealthy"  # the HealthServer turns anything but healthy into 503
    assert body["reason"] == "schema_missing"
    assert body["message"].startswith(NOT_CONSUMING)
    assert body["missing_tables"] == ["artists", "loader_derived_refresh_job"]


def test_health_body_has_no_schema_reason_when_the_schema_is_ready() -> None:
    with (
        patch.object(service, "durable_refresh_active", True),
        patch.object(service, "durable_refresh_ready", True),
        patch.object(service, "schema_missing_tables", []),
        patch.object(service, "connection_pool", MagicMock()),
    ):
        body = service.get_health_data()
    assert "reason" not in body
    assert "missing_tables" not in body


async def _run_main(*, schema_complete: bool) -> tuple[list[str], int]:
    """Run main() against fakes until its first loop sleep; return the log lines and consumer starts."""

    async def probe(_pool: Any, _logger: Any, gaps: list[str] | None = None) -> bool:
        if gaps is not None:
            gaps[:] = [] if schema_complete else ["artists", "labels", "loader_derived_refresh_job"]
        return schema_complete

    pool = MagicMock()
    pool.initialize = AsyncMock()
    pool.close = AsyncMock()
    conn = MagicMock()
    connection_cm = AsyncMock()
    connection_cm.__aenter__ = AsyncMock(return_value=conn)
    connection_cm.__aexit__ = AsyncMock(return_value=None)
    pool.connection = MagicMock(return_value=connection_cm)
    rabbit = AsyncMock()
    rabbit.connect.return_value = AsyncMock()
    rabbit.channel.return_value = AsyncMock()
    log = MagicMock()
    started = MagicMock()
    created: list[asyncio.Task[Any]] = []
    real_create_task = asyncio.create_task
    real_sleep = asyncio.sleep

    def track(coro: Any) -> asyncio.Task[Any]:
        task = real_create_task(coro)
        created.append(task)
        return task

    async def stop(_delay: float) -> None:
        service.shutdown_requested = True
        await real_sleep(0)

    with (
        patch.object(service, "setup_logging"),
        patch.object(service, "setup_telemetry"),
        patch.object(service, "shutdown_telemetry"),
        patch.object(service, "HealthServer"),
        patch.object(service, "AsyncPostgreSQLPool", return_value=pool),
        patch.object(service, "AsyncResilientRabbitMQ", return_value=rabbit),
        patch.object(service, "logger", log),
        patch.dict("os.environ", {"DERIVED_REFRESH_MODE": "durable"}),
        patch.object(service, "probe_durable_schema", new=probe),
        patch.object(service, "reconcile_legacy_latches", new=AsyncMock()),
        patch.object(service, "read_refresh_health", new=AsyncMock(return_value={"status": "enabled"})),
        patch.object(service, "report_purge_vetoes", new=AsyncMock()),
        patch.object(service, "keep_seen_lists", new=AsyncMock()),
        patch.object(service, "_start_consumer", new=AsyncMock(return_value="tag")),
        patch.object(service.telemetry, "record_consumer_started", started),
        patch.object(service, "shutdown_requested", False),
        patch("asyncio.create_task", side_effect=track),
        patch("asyncio.sleep", stop),
    ):
        await service.main()
    for task in created:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
    lines = [str(call.args[0]) for call in (*log.info.call_args_list, *log.error.call_args_list) if call.args]
    return lines, started.call_count


@pytest.mark.asyncio
async def test_empty_schema_logs_not_consuming_with_the_missing_tables_and_never_started() -> None:
    lines, started = await _run_main(schema_complete=False)
    assert started == 0
    assert not any(STARTED in line for line in lines)
    (line,) = [entry for entry in lines if entry.startswith("Not consuming")]
    assert line.startswith(NOT_CONSUMING)
    for table in ("artists", "labels", "loader_derived_refresh_job"):
        assert table in line


@pytest.mark.asyncio
async def test_complete_schema_logs_started_with_the_number_of_queues_started() -> None:
    lines, started = await _run_main(schema_complete=True)
    assert started == 4
    (line,) = [entry for entry in lines if STARTED in entry]
    assert "Consuming from 4 queues" in line
    assert not any(entry.startswith("Not consuming") for entry in lines)
