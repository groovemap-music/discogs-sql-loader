"""Real-PostgreSQL regressions for the loader's persistence boundary."""

import json
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from common import WriteAdmission
from common.delivery import Settlement
from meteorjson import dumps
from psycopg.errors import OperationalError, UndefinedFunction
from psycopg.types.json import Jsonb

from tableinator.batch_processor import BatchConfig, PendingMessage, PostgreSQLBatchProcessor
from tableinator.batch_writer import BatchWriteResult, PostgreSQLBatchWriter
from tableinator.identity import AliasSummary, AliasTally
from tableinator.record_persistence import PostgreSQLRecordPersistence
from tableinator.tableinator import on_data_message
from tests.hashes import content_hash


if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    import psycopg


pytestmark = pytest.mark.integration


class SingleConnectionPool:
    """Expose one test connection through the production pool protocol.

    `common.AsyncPostgreSQLPool` hands out an AUTOCOMMIT connection and restores autocommit
    when the caller gives it back, precisely so a caller that opened its own transaction
    cannot poison the next borrower. Both write paths and the stale-row purge rely on that,
    so the double has to do it too or a test would see a connection production never hands
    out.
    """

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
class BatchRecord:
    data_id: str
    data: dict[str, Any]
    sha256: str
    dump_version: str | None = None


@pytest.mark.asyncio
async def test_single_record_upsert_round_trips_jsonb_and_preserves_hash_gate(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    """Changed hashes update JSONB; unchanged hashes do not rewrite payloads."""
    pool = SingleConnectionPool(postgres_connection)
    persistence = PostgreSQLRecordPersistence(pool, MagicMock(), 0.9, lambda data: {"source": data["id"]})
    original = {"id": "42", "name": "First", "sha256": content_hash("hash-1"), "nested": {"year": 1977}}

    await persistence.persist_record("artists", "42", original)
    row = await (await postgres_connection.execute("SELECT hash, data FROM artists WHERE data_id = '42'")).fetchone()
    assert row == (original["sha256"], original)

    changed = {**original, "name": "Changed", "sha256": content_hash("hash-2")}
    await persistence.persist_record("artists", "42", changed)
    row = await (await postgres_connection.execute("SELECT hash, data FROM artists WHERE data_id = '42'")).fetchone()
    assert row == (changed["sha256"], changed)

    same_hash_new_payload = {**changed, "name": "Must not replace stored data"}
    await persistence.persist_record("artists", "42", same_hash_new_payload)
    row = await (await postgres_connection.execute("SELECT hash, data FROM artists WHERE data_id = '42'")).fetchone()
    assert row == (changed["sha256"], changed)


@pytest.mark.asyncio
async def test_release_upsert_backfills_media_on_an_unchanged_hash(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    """The real CTE reports and fills legacy NULL media without rewriting data."""
    pool = SingleConnectionPool(postgres_connection)
    canonical_media = {"kind": "vinyl", "format": "LP"}
    persistence = PostgreSQLRecordPersistence(pool, MagicMock(), 0.9, lambda _data: canonical_media)
    stored = {"id": "7", "title": "Legacy", "sha256": content_hash("same-hash")}
    await postgres_connection.execute(
        "INSERT INTO releases (hash, data_id, data, media) VALUES (%s, %s, %s, NULL)",
        (stored["sha256"], "7", Jsonb(stored)),
    )

    outcome = await persistence.persist_record("releases", "7", {**stored, "title": "Ignored because hash is unchanged"})
    row = await (await postgres_connection.execute("SELECT hash, data, media FROM releases WHERE data_id = '7'")).fetchone()

    assert outcome == "media_backfilled"
    assert row == (stored["sha256"], stored, canonical_media)


@pytest.mark.asyncio
async def test_batch_writer_updates_conflicts_and_round_trips_jsonb(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    """The batch path performs its advertised atomic conflict update."""
    pool = SingleConnectionPool(postgres_connection)
    writer = PostgreSQLBatchWriter(pool, MagicMock(), lambda data: {"source": data["id"]}, WriteAdmission(1))
    first = BatchRecord("99", {"id": "99", "name": "First"}, "batch-hash-1")
    changed = BatchRecord("99", {"id": "99", "name": "Changed", "tags": ["a", "b"]}, "batch-hash-2")

    assert await writer.process_batch("artists", [first]) == (set(), set(), set(), frozenset(), frozenset())
    assert await writer.process_batch("artists", [changed]) == (set(), set(), set(), frozenset(), frozenset())
    await postgres_connection.commit()
    row = await (await postgres_connection.execute("SELECT hash, data, gm_item_id FROM artists WHERE data_id = '99'")).fetchone()

    assert row is not None
    assert (row[0], row[1]) == ("batch-hash-2", changed.data)
    # The same Discogs id resolves to the same native item across both writes (ADR 0009).
    alias = await (
        await postgres_connection.execute(
            "SELECT native_id FROM provider_aliases WHERE provider = 'discogs' AND entity_kind = 'artist' AND external_id = '99'"
        )
    ).fetchone()
    assert alias is not None
    assert row[2] == alias[0]
    kind = await (await postgres_connection.execute("SELECT kind FROM catalog_items WHERE id = %s", (row[2],))).fetchone()
    assert kind == ("artist",)


@pytest.mark.asyncio
async def test_batch_writer_backfills_a_row_written_before_minting_existed(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    """A hash-unchanged row with a NULL `gm_item_id` is minted in place, payload untouched."""
    pool = SingleConnectionPool(postgres_connection)
    writer = PostgreSQLBatchWriter(pool, MagicMock(), lambda data: {"source": data["id"]}, WriteAdmission(1))
    legacy = {"id": "77", "name": "Written before ADR 0009"}
    await postgres_connection.execute(
        "INSERT INTO artists (hash, data_id, data, gm_item_id) VALUES (%s, %s, %s, NULL)",
        ("legacy-hash", "77", Jsonb(legacy)),
    )

    result = await writer.process_batch("artists", [BatchRecord("77", legacy, "legacy-hash")])
    await postgres_connection.commit()

    assert result == ({"77"}, set(), {"77"}, frozenset(), frozenset())
    row = await (await postgres_connection.execute("SELECT hash, data, gm_item_id FROM artists WHERE data_id = '77'")).fetchone()
    assert row is not None
    assert (row[0], row[1]) == ("legacy-hash", legacy)
    assert row[2] is not None


@pytest.mark.asyncio
async def test_persist_record_writes_the_native_id_on_the_non_batch_path(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    """The single-record path mints and writes `gm_item_id` in its own transaction."""
    pool = SingleConnectionPool(postgres_connection)
    persistence = PostgreSQLRecordPersistence(pool, MagicMock(), 0.9, lambda data: {"source": data["id"]})

    await persistence.persist_record("labels", "5", {"id": "5", "name": "Label", "sha256": content_hash("hash-1")})

    row = await (await postgres_connection.execute("SELECT gm_item_id FROM labels WHERE data_id = '5'")).fetchone()
    assert row is not None
    assert row[0] is not None
    kind = await (await postgres_connection.execute("SELECT kind FROM catalog_items WHERE id = %s", (row[0],))).fetchone()
    assert kind == ("label",)


def engine_config(**overrides: Any) -> BatchConfig:
    values: dict[str, Any] = {
        "batch_size": 10,
        "flush_interval": 0.01,
        "max_pending": 20,
        "max_concurrent_flushes": 2,
        "min_batch_size": 1,
        "backoff_initial": 0.001,
        "backoff_max": 0.002,
        "backoff_multiplier": 2.0,
        "max_flush_retries": 3,
        "max_poison_retries": 2,
    }
    values.update(overrides)
    return BatchConfig(**values)


@pytest.mark.asyncio
async def test_shared_batch_engine_writes_real_postgres_and_settles_each_delivery_once(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    pool = SingleConnectionPool(postgres_connection)
    processor = PostgreSQLBatchProcessor(pool, engine_config(batch_size=2), WriteAdmission(1))
    acks = [AsyncMock(), AsyncMock()]
    nacks = [AsyncMock(), AsyncMock()]

    await processor.add_message("artists", {"id": "201", "name": "First", "sha256": content_hash("h-201")}, acks[0], nacks[0])
    await processor.add_message("artists", {"id": "202", "name": "Second", "sha256": content_hash("h-202")}, acks[1], nacks[1])

    rows = await (await postgres_connection.execute("SELECT data_id, data->>'name' FROM artists ORDER BY data_id")).fetchall()
    assert rows == [("201", "First"), ("202", "Second")]
    assert all(callback.await_count == 1 for callback in acks)
    assert all(callback.await_count == 0 for callback in nacks)
    assert processor.get_stats()["processed"]["artists"] == 2


@pytest.mark.asyncio
async def test_shared_batch_engine_preserves_real_unchanged_media_and_identity_results(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    pool = SingleConnectionPool(postgres_connection)
    admission = WriteAdmission(1)
    processor = PostgreSQLBatchProcessor(pool, engine_config(batch_size=3), admission)
    writer = PostgreSQLBatchWriter(pool, MagicMock(), lambda data: {"source": data["id"]}, admission)

    await writer.process_batch("artists", [BatchRecord("301", {"id": "301", "name": "Stable"}, content_hash("same"))])
    await postgres_connection.execute(
        "INSERT INTO artists (hash, data_id, data, gm_item_id) VALUES (%s, %s, %s, NULL)",
        (content_hash("legacy"), "302", Jsonb({"id": "302", "name": "Legacy"})),
    )
    await postgres_connection.execute(
        "INSERT INTO releases (hash, data_id, data, media, gm_item_id) VALUES (%s, %s, %s, NULL, NULL)",
        (content_hash("release"), "303", Jsonb({"id": "303", "title": "Legacy release"})),
    )
    await postgres_connection.commit()

    artist_acks = [AsyncMock(), AsyncMock()]
    await processor.add_message("artists", {"id": "301", "name": "Ignored", "sha256": content_hash("same")}, artist_acks[0], AsyncMock())
    await processor.add_message("artists", {"id": "302", "name": "Legacy", "sha256": content_hash("legacy")}, artist_acks[1], AsyncMock())
    await processor.flush_queue("artists")
    release_ack = AsyncMock()
    await processor.add_message(
        "releases",
        {"id": "303", "title": "Legacy release", "sha256": content_hash("release"), "formats": [{"name": "Vinyl", "qty": "1"}]},
        release_ack,
        AsyncMock(),
    )
    await processor.flush_queue("releases")

    assert all(callback.await_count == 1 for callback in artist_acks)
    release_ack.assert_awaited_once()
    stats = processor.get_stats()
    assert stats["identity_backfilled"]["artists"] == 1
    assert stats["media_backfilled"]["releases"] == 1
    rows = await (
        await postgres_connection.execute(
            "SELECT (SELECT gm_item_id IS NOT NULL FROM artists WHERE data_id = '302'), "
            "(SELECT media IS NOT NULL FROM releases WHERE data_id = '303')"
        )
    ).fetchone()
    assert rows == (True, True)


@pytest.mark.asyncio
async def test_shared_engine_retries_a_transient_before_real_postgres_commit(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    processor = PostgreSQLBatchProcessor(SingleConnectionPool(postgres_connection), engine_config(batch_size=1), WriteAdmission(1))
    real_write = processor._process_batch
    attempts = 0

    async def fail_once(data_type: str, messages: list[PendingMessage]) -> BatchWriteResult:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OperationalError("temporary outage")
        return await real_write(data_type, messages)

    processor._process_batch = fail_once  # type: ignore[method-assign]
    ack = AsyncMock()
    nack = AsyncMock()
    await processor.add_message("labels", {"id": "401", "name": "Recovered", "sha256": content_hash("h")}, ack, nack)
    assert await processor.flush_queue("labels")

    assert attempts == 2
    ack.assert_awaited_once()
    nack.assert_not_awaited()
    row = await (await postgres_connection.execute("SELECT data->>'name' FROM labels WHERE data_id = '401'")).fetchone()
    assert row == ("Recovered",)


@pytest.mark.asyncio
async def test_shared_engine_isolates_poison_vetoes_purge_and_commits_healthy_tail(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    processor = PostgreSQLBatchProcessor(
        SingleConnectionPool(postgres_connection),
        engine_config(batch_size=2, max_poison_retries=2),
        WriteAdmission(1),
    )
    real_write = processor._process_batch

    async def reject_poison(data_type: str, messages: list[PendingMessage]) -> BatchWriteResult:
        if any(message.data_id == "poison" for message in messages):
            raise ValueError("deterministic poison")
        return await real_write(data_type, messages)

    processor._process_batch = reject_poison  # type: ignore[method-assign]
    poison_ack = AsyncMock()
    poison_nack = AsyncMock()
    healthy_ack = AsyncMock()
    healthy_nack = AsyncMock()
    await processor.add_message("masters", {"id": "poison", "title": "Bad", "sha256": content_hash("bad")}, poison_ack, poison_nack)
    await processor.add_message("masters", {"id": "healthy", "title": "Good", "sha256": content_hash("good")}, healthy_ack, healthy_nack)

    poison_ack.assert_not_awaited()
    poison_nack.assert_awaited_once()
    healthy_ack.assert_awaited_once()
    healthy_nack.assert_not_awaited()
    assert processor.had_dlq_nacks("masters")
    row = await (await postgres_connection.execute("SELECT data->>'title' FROM masters WHERE data_id = 'healthy'")).fetchone()
    assert row == ("Good",)


@pytest.mark.asyncio
async def test_a_numeric_id_is_dead_lettered_and_the_master_behind_it_written(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    """The live run: `{"id": 4242}`, then a healthy master "6002". The number used to reach SQL as
    `varchar = smallint`, be retried as an outage for about 25 hours, and hold "6002" behind it."""
    processor = PostgreSQLBatchProcessor(SingleConnectionPool(postgres_connection), engine_config(batch_size=2), WriteAdmission(1))
    bad_ack, bad_nack = AsyncMock(), AsyncMock()
    good_ack, good_nack = AsyncMock(), AsyncMock()

    assert not await processor.add_message("masters", {"id": 4242, "title": "Numeric", "sha256": content_hash("n")}, bad_ack, bad_nack)
    assert await processor.add_message("masters", {"id": "6002", "title": "Healthy", "sha256": content_hash("h")}, good_ack, good_nack)
    assert await processor.flush_queue("masters")

    bad_nack.assert_awaited_once()
    bad_ack.assert_not_awaited()
    good_ack.assert_awaited_once()
    good_nack.assert_not_awaited()
    assert processor.had_dlq_nacks("masters")
    assert processor.get_stats()["transient_failures"]["masters"] == 0
    rows = await (await postgres_connection.execute("SELECT data_id, data->>'title' FROM masters ORDER BY data_id")).fetchall()
    assert rows == [("6002", "Healthy")]


@pytest.mark.asyncio
async def test_a_record_real_postgres_cannot_compare_is_isolated_not_retried_as_an_outage(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    """The backstop, on a record that got past validation: the real writer raises UndefinedFunction
    for it, which the shared classifier calls transient. Its neighbour writes, so it is its own."""
    processor = PostgreSQLBatchProcessor(SingleConnectionPool(postgres_connection), engine_config(), WriteAdmission(1))

    def pending(data_id: Any, title: str) -> PendingMessage:
        return PendingMessage("masters", data_id, {"id": data_id, "title": title}, f"h-{title}", AsyncMock(), AsyncMock())

    with pytest.raises(UndefinedFunction):
        await processor._process_batch("masters", [pending(4242, "Numeric")])
    # Inside the flush observation, as the shared engine calls the sink.
    with processor._observer.flush("masters", 2, []):
        results = await processor._sink.write("masters", [pending(4242, "Numeric"), pending("6002", "Healthy")])

    assert [result.settlement for result in results] == [Settlement.REJECT, Settlement.ACK]
    rows = await (await postgres_connection.execute("SELECT data_id FROM masters")).fetchall()
    assert rows == [("6002",)]


@pytest.mark.asyncio
async def test_shutdown_drain_commits_pending_shared_engine_work(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    processor = PostgreSQLBatchProcessor(SingleConnectionPool(postgres_connection), engine_config(batch_size=10), WriteAdmission(1))
    acks = [AsyncMock(), AsyncMock()]
    await processor.add_message("labels", {"id": "501", "name": "One", "sha256": content_hash("one")}, acks[0], AsyncMock())
    await processor.add_message("labels", {"id": "502", "name": "Two", "sha256": content_hash("two")}, acks[1], AsyncMock())
    processor.shutdown()

    assert await processor.flush_all()
    assert all(callback.await_count == 1 for callback in acks)
    count = await (await postgres_connection.execute("SELECT count(*) FROM labels WHERE data_id IN ('501', '502')")).fetchone()
    assert count == (2,)


@pytest.mark.asyncio
async def test_non_batch_handler_uses_shared_delivery_runner_against_real_postgres(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    incoming = AsyncMock()
    incoming.body = dumps({"id": "601", "name": "Direct", "sha256": content_hash("direct")})
    incoming.headers = None

    with (
        patch("tableinator.tableinator.BATCH_MODE", False),
        patch("tableinator.tableinator.shutdown_requested", False),
        patch("tableinator.tableinator.connection_pool", SingleConnectionPool(postgres_connection)),
    ):
        await on_data_message(incoming, "artists")

    incoming.ack.assert_awaited_once()
    incoming.nack.assert_not_awaited()
    row = await (await postgres_connection.execute("SELECT data->>'name' FROM artists WHERE data_id = '601'")).fetchone()
    assert row == ("Direct",)


@pytest.mark.asyncio
async def test_the_first_release_committed_with_a_barcode_keeps_it(
    postgres_connection: psycopg.AsyncConnection[Any],
) -> None:
    """A shared barcode stays with its first release, on both write paths and on a reload."""
    pool = SingleConnectionPool(postgres_connection)
    tally = AliasTally()
    writer = PostgreSQLBatchWriter(pool, MagicMock(), lambda data: {"source": data["id"]}, WriteAdmission(1), alias_tally=tally)
    persistence = PostgreSQLRecordPersistence(pool, MagicMock(), 0.9, lambda data: {"source": data["id"]}, alias_tally=tally)
    contract = json.loads(Path("contracts/catalog-events/v1/contract.json").read_text())
    block = contract["fixture_payloads"]["discogs"]["releases"]["identifiers"]

    def release(data_id: str) -> BatchRecord:
        return BatchRecord(data_id, {"id": data_id, "sha256": f"hash-{data_id}", "identifiers": block}, f"hash-{data_id}", "20270101")

    async def owner() -> tuple[Any, ...] | None:
        cursor = await postgres_connection.execute(
            "SELECT releases.data_id FROM provider_aliases JOIN releases ON releases.gm_item_id = native_id "
            "WHERE provider = 'barcode' AND entity_kind = 'release' AND external_id = '5012394144777' AND valid_to IS NULL"
        )
        return await cursor.fetchone()

    # "2" arrives first, so it owns the value although "1" is the lower release id.
    await writer.process_batch("releases", [release("2"), release("1")])
    assert await owner() == ("2",)
    await writer.process_batch("releases", [release("3")])
    await persistence.persist_record("releases", "4", release("4").data, dump_version="20270101")
    assert await owner() == ("2",)
    assert tally.finish("releases", "20270101") == AliasSummary(records=4, aliases=12, conflicts=9)

    # The next import, with the releases in another order, moves nothing.
    await writer.process_batch("releases", [release("1"), release("2")])
    assert await owner() == ("2",)
    assert tally.finish("releases", "20270101") == AliasSummary(records=2, aliases=6, conflicts=3)
