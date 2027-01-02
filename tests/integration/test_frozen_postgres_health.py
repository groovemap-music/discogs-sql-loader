"""A write PostgreSQL never answers shows in /health and the log, and health itself keeps answering.

The database is really frozen (`docker pause` of the lane's own container) or another session
really holds the table's lock. Only the watch's limits are scaled down. Runs in
`scripts/test-consumer-recovery.sh`, which owns the container.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import time
import urllib.request
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, patch

import psycopg
import pytest
import pytest_asyncio
from common import AsyncPostgreSQLPool, HealthServer, WriteAdmission

import tableinator.tableinator as service
from tableinator import write_watch
from tableinator.batch_processor import BatchConfig, PostgreSQLBatchProcessor
from tests.hashes import content_hash


if TYPE_CHECKING:
    from collections.abc import AsyncIterator


pytestmark = [pytest.mark.asyncio, pytest.mark.integration, pytest.mark.timeout(60)]

OVERDUE_S = 1.0


@pytest_asyncio.fixture
async def dsn() -> AsyncIterator[str]:
    url = os.environ.get("TEST_DATABASE_URL")
    if not url or not os.environ.get("POSTGRES_CONTAINER"):
        pytest.skip("scripts/test-consumer-recovery.sh must set TEST_DATABASE_URL and POSTGRES_CONTAINER")
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as admin:
        await admin.execute("TRUNCATE artists CASCADE")
    yield url


@asynccontextmanager
async def frozen(how: str, dsn: str) -> AsyncIterator[None]:
    """PostgreSQL answering nothing at all, or only the write's own table being locked."""
    if how == "lock":
        async with await psycopg.AsyncConnection.connect(dsn) as holder:
            await holder.execute("LOCK TABLE artists IN ACCESS EXCLUSIVE MODE")
            yield
        return
    container = os.environ["POSTGRES_CONTAINER"]
    await asyncio.to_thread(subprocess.run, ["docker", "pause", container], check=True, capture_output=True)
    try:
        yield
    finally:
        await asyncio.to_thread(subprocess.run, ["docker", "unpause", container], check=True, capture_output=True)


@pytest.mark.parametrize("batch", [True, False], ids=["batch", "single"])
@pytest.mark.parametrize("how", ["pause", "lock"])
async def test_a_write_postgresql_does_not_answer_is_logged_and_aged_in_health(dsn: str, how: str, batch: bool) -> None:
    pool = AsyncPostgreSQLPool(connection_params={"conninfo": dsn}, min_connections=1, max_connections=2, max_retries=1, health_check_interval=3600)
    await pool.initialize()
    admission = WriteAdmission(1)
    processor = PostgreSQLBatchProcessor(pool, BatchConfig(batch_size=1, min_batch_size=1), admission) if batch else None
    server = HealthServer(0, service.get_health_data)
    server.start_background()
    log = MagicMock()

    def read() -> tuple[int, dict[str, Any], float]:
        started = time.monotonic()
        with urllib.request.urlopen(f"http://127.0.0.1:{server.server_address[1]}/health", timeout=3) as response:
            return response.status, json.load(response), time.monotonic() - started

    message = AsyncMock(body=json.dumps({"id": "1", "name": "Held", "sha256": content_hash("held")}).encode(), headers={})
    with (
        patch.object(service, "connection_pool", pool),
        patch.object(service, "write_admission", admission),
        patch.object(service, "batch_processor", processor),
        patch.object(service, "BATCH_MODE", batch),
        patch.object(service, "consumer_tags", {"artists": "live"}),
        patch.object(write_watch, "WRITE_OVERDUE_S", OVERDUE_S),
        patch.object(write_watch, "CHECK_INTERVAL_S", 0.1),
        patch.object(write_watch, "logger", log),
    ):
        watch = asyncio.create_task(service.postgres_writes.run())
        try:
            assert (await asyncio.to_thread(read))[1]["postgres_oldest_write_seconds"] == 0.0
            async with frozen(how, dsn):
                writing = asyncio.create_task(service.on_data_message(message, "artists"))
                ages: list[float] = []
                for _ in range(5):
                    await asyncio.sleep(0.5)
                    code, health, took = await asyncio.to_thread(read)
                    # A slow write is no reason to restart the service.
                    assert (code, health["status"]) == (200, "healthy")
                    assert took < 1
                    ages.append(health["postgres_oldest_write_seconds"])
                print(f"\nFROZEN ({how}, batch={batch}): ages {ages}")
                assert ages == sorted(ages)
                assert ages[-1] >= 2 * OVERDUE_S
                assert log.warning.call_count == 1
                assert log.warning.call_args.kwargs["data_type"] == "artists"
                message.ack.assert_not_awaited()
            await asyncio.wait_for(writing, 20)
            message.ack.assert_awaited_once()
            assert (await asyncio.to_thread(read))[1]["postgres_oldest_write_seconds"] == 0.0
            assert log.info.call_args.kwargs["error_type"] is None
        finally:
            watch.cancel()
            server.stop()
            await pool.close()
