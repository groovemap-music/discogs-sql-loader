"""Ordering on the schema this repository pins, with no column added by hand (gm-discogs-sql-loader-p9mc).

`test_record_ordering.py` proves the guard on synthetic tables that gain `dump_version` from an
`ALTER TABLE`. That cannot tell a repository whose pinned `groovemap-database-schema` has no such
column from one that does: the loader's startup probe would find nothing, switch the guard off, and
every one of those tests would still pass. These tests start from the promoted schema's own tables
(`conftest.promoted_schema`), take the guard from the loader's own probe, and play a newer record and
then an older one through each write path. With a schema pin that lacks the column the probe answers
False, the older record wins, and every test here fails.
"""

import os
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock

import psycopg
import pytest
import pytest_asyncio
from common import WriteAdmission

from tableinator.batch_processor import BatchConfig, PostgreSQLBatchProcessor
from tableinator.graph_derivation import EDGE_COLUMNS, VERTEX_COLUMNS
from tableinator.media import media_for_release
from tableinator.record_persistence import PostgreSQLRecordPersistence
from tableinator.record_version import INVALID_DUMP_VERSION, SUPERSEDED, UNVERSIONED, probe_dump_version_columns, take_dump_version
from tests.hashes import content_hash


if TYPE_CHECKING:
    from collections.abc import AsyncIterator


pytestmark = pytest.mark.integration

OLD = "20261101"
NEW = "20261201"
ENTITY_TABLES = ("artists", "labels", "masters", "releases")
BATCH = BatchConfig(batch_size=1, flush_interval=0.01, max_pending=2, min_batch_size=1, backoff_initial=0.001, backoff_max=0.002)


class SingleConnectionPool:
    """One test connection through the production pool protocol, autocommit restored on return."""

    def __init__(self, connection: psycopg.AsyncConnection[Any]) -> None:
        self._connection = connection

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[psycopg.AsyncConnection[Any]]:
        try:
            yield self._connection
        finally:
            if not self._connection.autocommit:
                await self._connection.set_autocommit(True)


@pytest_asyncio.fixture
async def connection() -> AsyncIterator[psycopg.AsyncConnection[Any]]:
    """A connection on the promoted schema, with the entity and graph tables emptied."""
    database_url = os.environ.get("TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("TEST_DATABASE_URL is required for PostgreSQL integration tests")
    conn = await psycopg.AsyncConnection.connect(database_url)
    await conn.set_autocommit(True)

    async def truncate() -> None:
        relations = ", ".join(f"graph.{relation}" for relation in (*EDGE_COLUMNS, *VERTEX_COLUMNS))
        await conn.execute(f"TRUNCATE {relations}")
        await conn.execute(f"TRUNCATE {', '.join(ENTITY_TABLES)}")

    try:
        await truncate()
        yield conn
    finally:
        if not conn.autocommit:
            await conn.rollback()
            await conn.set_autocommit(True)
        await truncate()
        await conn.close()


def release(version: str) -> dict[str, Any]:
    """One release whose title and graph edges name its dump, so a reverted row and reverted edges both show."""
    return {
        "id": "ord-r1",
        "sha256": content_hash(version),
        "title": f"Release from {version}",
        "artists": [{"id": f"ord-a-{version}"}],
        "genres": [f"Genre {version}"],
        "dump_version": version,
    }


async def _state(conn: psycopg.AsyncConnection[Any]) -> tuple[Any, ...]:
    """The release row and the edges derived from it."""
    row = await (await conn.execute("SELECT hash, data->>'title', dump_version, updated_at FROM releases WHERE data_id = 'ord-r1'")).fetchone()
    artists = await (await conn.execute("SELECT artist_id FROM graph.by_artist WHERE release_id = 'ord-r1'")).fetchall()
    genres = await (await conn.execute("SELECT genre_name FROM graph.in_genre WHERE release_id = 'ord-r1'")).fetchall()
    return (row, artists, genres)


async def _guard(pool: SingleConnectionPool) -> bool:
    return await probe_dump_version_columns(pool, MagicMock())


async def _batch(pool: SingleConnectionPool, data: dict[str, Any], *, guard: bool) -> tuple[AsyncMock, AsyncMock, PostgreSQLBatchProcessor]:
    """Send one record through the batch processor, which flushes it at once."""
    processor = PostgreSQLBatchProcessor(pool, BATCH, WriteAdmission(1), version_guard=guard)
    ack, nack = AsyncMock(), AsyncMock()
    await processor.add_message("releases", dict(data), ack, nack)
    return ack, nack, processor


async def _single(persistence: PostgreSQLRecordPersistence, data: dict[str, Any]) -> str:
    """Send one record through the single-record path, taking the version off as the handler does."""
    record = dict(data)
    dump_version = take_dump_version(record)
    return await persistence.persist_record("releases", record["id"], record, dump_version=dump_version)


@pytest.mark.asyncio
async def test_the_pinned_schema_declares_the_column_the_guard_keys_on(connection: psycopg.AsyncConnection[Any]) -> None:
    """The loader's own startup probe, against the promoted schema untouched, turns the guard on."""
    assert await _guard(SingleConnectionPool(connection)) is True


@pytest.mark.asyncio
async def test_batch_mode_an_older_release_leaves_the_newer_row_and_its_edges(connection: psycopg.AsyncConnection[Any]) -> None:
    pool = SingleConnectionPool(connection)
    guard = await _guard(pool)

    await _batch(pool, release(NEW), guard=guard)
    newer = await _state(connection)
    assert newer[0][:3] == (content_hash(NEW), f"Release from {NEW}", NEW)
    assert newer[1:] == ([(f"ord-a-{NEW}",)], [(f"Genre {NEW}",)])

    ack, nack, _ = await _batch(pool, release(OLD), guard=guard)

    assert (ack.await_count, nack.await_count) == (1, 0)
    # The same row, the same `updated_at` (the purge does not read it as fresh), the same edges.
    assert await _state(connection) == newer


@pytest.mark.asyncio
async def test_single_mode_an_older_release_leaves_the_newer_row_and_its_edges(connection: psycopg.AsyncConnection[Any]) -> None:
    pool = SingleConnectionPool(connection)
    persistence = PostgreSQLRecordPersistence(pool, MagicMock(), 0.9, media_for_release, version_guard=await _guard(pool))

    assert await _single(persistence, release(NEW)) == "processed"
    newer = await _state(connection)
    assert newer[0][:3] == (content_hash(NEW), f"Release from {NEW}", NEW)
    assert newer[1:] == ([(f"ord-a-{NEW}",)], [(f"Genre {NEW}",)])

    assert await _single(persistence, release(OLD)) == SUPERSEDED
    assert await _state(connection) == newer


@pytest.mark.asyncio
async def test_the_next_dump_still_replaces_the_row_and_its_edges(connection: psycopg.AsyncConnection[Any]) -> None:
    pool = SingleConnectionPool(connection)
    guard = await _guard(pool)
    await _batch(pool, release(OLD), guard=guard)
    await _batch(pool, release(NEW), guard=guard)

    row, artists, genres = await _state(connection)
    assert row[:3] == (content_hash(NEW), f"Release from {NEW}", NEW)
    assert (artists, genres) == ([(f"ord-a-{NEW}",)], [(f"Genre {NEW}",)])


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [20261201, "2026-12-01", "bench", "20261301", "", None, ["20261201"]])
async def test_batch_mode_a_malformed_dump_version_is_dead_lettered_and_written_nowhere(
    connection: psycopg.AsyncConnection[Any], bad: object
) -> None:
    pool = SingleConnectionPool(connection)
    guard = await _guard(pool)
    await _batch(pool, release(OLD), guard=guard)
    before = await _state(connection)

    ack, nack, processor = await _batch(pool, {**release(NEW), "dump_version": bad}, guard=guard)

    assert (ack.await_count, nack.await_count) == (0, 1)
    assert processor.had_dlq_nacks("releases")
    assert await _state(connection) == before


@pytest.mark.asyncio
async def test_batch_mode_an_unversioned_record_for_a_versioned_row_has_its_own_outcome_and_vetoes_the_purge(
    connection: psycopg.AsyncConnection[Any],
) -> None:
    pool = SingleConnectionPool(connection)
    guard = await _guard(pool)
    await _batch(pool, release(OLD), guard=guard)
    before = await _state(connection)
    unversioned = {k: v for k, v in release(NEW).items() if k != "dump_version"}

    ack, nack, processor = await _batch(pool, unversioned, guard=guard)

    # Dead-lettered, not acknowledged: the dead letter is the veto that survives a restart.
    assert (ack.await_count, nack.await_count) == (0, 1)
    assert processor.had_dlq_nacks("releases")
    assert await _state(connection) == before


@pytest.mark.asyncio
async def test_single_mode_an_unversioned_record_for_a_versioned_row_has_its_own_outcome(connection: psycopg.AsyncConnection[Any]) -> None:
    pool = SingleConnectionPool(connection)
    persistence = PostgreSQLRecordPersistence(pool, MagicMock(), 0.9, media_for_release, version_guard=await _guard(pool))
    await _single(persistence, release(OLD))
    before = await _state(connection)

    assert await _single(persistence, {k: v for k, v in release(NEW).items() if k != "dump_version"}) == UNVERSIONED
    assert await _state(connection) == before


def test_the_outcome_names_are_distinct() -> None:
    assert len({SUPERSEDED, UNVERSIONED, INVALID_DUMP_VERSION}) == 3
