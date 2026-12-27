"""Real-PostgreSQL: a late older record no longer overwrites a newer row (gm-discogs-sql-loader-xiyf).

The judge's evidence, replayed on both write paths: artist 2001 is stored from dump N+1 with name
"NEW name (dump N+1)" and hash bbb..., then the same id arrives from dump N with name
"OLD name (dump N)" and hash aaa..., the route a dead letter shovelled back after the next dump
takes. Before the fix the older payload won. `dump_version` belongs to database-schema
(gm-database-schema-af5t), so these tests add it to the synthetic tables the way that revision will.
"""

from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock

import pytest
from common import WriteAdmission

from tableinator.batch_writer import PostgreSQLBatchWriter
from tableinator.record_persistence import PostgreSQLRecordPersistence
from tableinator.record_version import ENTITY_TABLES, SUPERSEDED, UNVERSIONED, probe_dump_version_columns


if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    import psycopg


pytestmark = pytest.mark.integration

OLD = "20261101"
NEW = "20261201"
OLD_HASH = "a" * 64
NEW_HASH = "b" * 64
NEW_DOC = {"id": "2001", "name": "NEW name (dump N+1)", "sha256": NEW_HASH}
OLD_DOC = {"id": "2001", "name": "OLD name (dump N)", "sha256": OLD_HASH}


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


@dataclass(frozen=True)
class Record:
    data_id: str
    data: dict[str, Any]
    sha256: str
    dump_version: str | None


async def _declare_column(connection: psycopg.AsyncConnection[Any]) -> None:
    for table in ENTITY_TABLES:
        await connection.execute(f"ALTER TABLE {table} ADD COLUMN dump_version text")


async def _row(connection: psycopg.AsyncConnection[Any]) -> tuple[Any, ...] | None:
    return await (await connection.execute("SELECT hash, data->>'name', dump_version, updated_at FROM artists WHERE data_id = '2001'")).fetchone()


@pytest.mark.asyncio
async def test_the_probe_reads_the_declared_column(postgres_connection: psycopg.AsyncConnection[Any]) -> None:
    pool = SingleConnectionPool(postgres_connection)
    assert await probe_dump_version_columns(pool, MagicMock()) is False
    await _declare_column(postgres_connection)
    assert await probe_dump_version_columns(pool, MagicMock()) is True


@pytest.mark.asyncio
async def test_batch_path_a_late_older_event_leaves_the_newer_row(postgres_connection: psycopg.AsyncConnection[Any]) -> None:
    await _declare_column(postgres_connection)
    pool = SingleConnectionPool(postgres_connection)
    writer = PostgreSQLBatchWriter(pool, MagicMock(), lambda _data: {}, WriteAdmission(1), version_guard=True)

    await writer.process_batch("artists", [Record("2001", dict(NEW_DOC), NEW_HASH, NEW)])
    written = await _row(postgres_connection)
    assert written is not None
    assert written[:3] == (NEW_HASH, "NEW name (dump N+1)", NEW)

    result = await writer.process_batch("artists", [Record("2001", dict(OLD_DOC), OLD_HASH, OLD)])

    assert result.superseded_ids == {"2001"}
    # Same payload, same version, and the same updated_at: the purge does not read it as fresh.
    assert await _row(postgres_connection) == written


@pytest.mark.asyncio
async def test_batch_path_a_batch_holding_both_keeps_the_newer(postgres_connection: psycopg.AsyncConnection[Any]) -> None:
    await _declare_column(postgres_connection)
    writer = PostgreSQLBatchWriter(SingleConnectionPool(postgres_connection), MagicMock(), lambda _data: {}, WriteAdmission(1), version_guard=True)

    await writer.process_batch("artists", [Record("2001", dict(NEW_DOC), NEW_HASH, NEW), Record("2001", dict(OLD_DOC), OLD_HASH, OLD)])

    row = await _row(postgres_connection)
    assert row is not None
    assert row[:3] == (NEW_HASH, "NEW name (dump N+1)", NEW)


@pytest.mark.asyncio
async def test_single_record_path_a_late_older_event_leaves_the_newer_row(postgres_connection: psycopg.AsyncConnection[Any]) -> None:
    await _declare_column(postgres_connection)
    persistence = PostgreSQLRecordPersistence(SingleConnectionPool(postgres_connection), MagicMock(), 0.9, lambda _data: {}, version_guard=True)

    assert await persistence.persist_record("artists", "2001", dict(NEW_DOC), dump_version=NEW) == "processed"
    written = await _row(postgres_connection)
    assert written is not None
    assert written[:3] == (NEW_HASH, "NEW name (dump N+1)", NEW)

    assert await persistence.persist_record("artists", "2001", dict(OLD_DOC), dump_version=OLD) == SUPERSEDED
    assert await _row(postgres_connection) == written

    # An unversioned record is refused too, but it is not a late replay, so it has its own outcome.
    assert await persistence.persist_record("artists", "2001", dict(OLD_DOC)) == UNVERSIONED
    assert await _row(postgres_connection) == written


@pytest.mark.asyncio
async def test_the_next_dump_still_replaces_the_row(postgres_connection: psycopg.AsyncConnection[Any]) -> None:
    await _declare_column(postgres_connection)
    pool = SingleConnectionPool(postgres_connection)
    persistence = PostgreSQLRecordPersistence(pool, MagicMock(), 0.9, lambda _data: {}, version_guard=True)
    writer = PostgreSQLBatchWriter(pool, MagicMock(), lambda _data: {}, WriteAdmission(1), version_guard=True)

    await persistence.persist_record("artists", "2001", dict(OLD_DOC), dump_version=OLD)
    await writer.process_batch("artists", [Record("2001", dict(NEW_DOC), NEW_HASH, NEW)])

    row = await _row(postgres_connection)
    assert row is not None
    assert row[:3] == (NEW_HASH, "NEW name (dump N+1)", NEW)


@pytest.mark.asyncio
async def test_a_versionless_row_takes_a_record_and_keeps_its_version(postgres_connection: psycopg.AsyncConnection[Any]) -> None:
    """A row written before the column existed takes any record, and an unchanged one versions it once."""
    await _declare_column(postgres_connection)
    pool = SingleConnectionPool(postgres_connection)
    writer = PostgreSQLBatchWriter(pool, MagicMock(), lambda _data: {}, WriteAdmission(1), version_guard=True)
    persistence = PostgreSQLRecordPersistence(pool, MagicMock(), 0.9, lambda _data: {}, version_guard=True)
    await postgres_connection.execute("INSERT INTO artists (hash, data_id, data) VALUES (%s, '2001', %s::jsonb)", (OLD_HASH, '{"name": "legacy"}'))

    result = await writer.process_batch("artists", [Record("2001", dict(OLD_DOC), OLD_HASH, OLD)])
    assert result.unchanged_ids == {"2001"}
    row = await _row(postgres_connection)
    assert row is not None
    assert row[:3] == (OLD_HASH, "legacy", OLD)

    # An unchanged record from a later dump keeps the version of the dump that last changed it.
    assert await persistence.persist_record("artists", "2001", {**OLD_DOC, "name": "ignored"}, dump_version=NEW) == "processed"
    row = await _row(postgres_connection)
    assert row is not None
    assert row[:3] == (OLD_HASH, "legacy", OLD)

    # Which is still enough to refuse anything older.
    assert await persistence.persist_record("artists", "2001", {**OLD_DOC, "sha256": "c" * 64}, dump_version="20261001") == SUPERSEDED


@pytest.mark.asyncio
async def test_without_the_column_the_guard_is_off_and_nothing_names_it(postgres_connection: psycopg.AsyncConnection[Any]) -> None:
    """Until database-schema ships the column, both paths write exactly as before."""
    pool = SingleConnectionPool(postgres_connection)
    writer = PostgreSQLBatchWriter(pool, MagicMock(), lambda _data: {}, WriteAdmission(1))
    persistence = PostgreSQLRecordPersistence(pool, MagicMock(), 0.9, lambda _data: {})

    await writer.process_batch("artists", [Record("2001", dict(NEW_DOC), NEW_HASH, NEW)])
    assert await persistence.persist_record("artists", "2001", dict(OLD_DOC), dump_version=OLD) == "processed"

    row = await (await postgres_connection.execute("SELECT hash FROM artists WHERE data_id = '2001'")).fetchone()
    assert row == (OLD_HASH,)
