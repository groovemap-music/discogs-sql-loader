"""The ordering guard: a record older than the stored row writes nothing (gm-discogs-sql-loader-xiyf).

Before it, a dead letter replayed after the next dump had loaded wrote last month's payload over
this month's row and refreshed its `updated_at`. These tests drive both write paths with the
column present and absent; the real-PostgreSQL scenario is tests/integration/test_record_ordering.py.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, ClassVar
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from common import WriteAdmission
from common.batch import BatchItemResult
from common.delivery import DeliveryResult, Settlement

import tableinator.tableinator as service
from tableinator.batch_processor import BatchConfig, PendingMessage, PostgreSQLBatchProcessor, PostgreSQLBatchSink
from tableinator.batch_writer import BatchWriteResult, PostgreSQLBatchWriter, _newest
from tableinator.extraction_latch import LatchRelation
from tableinator.record_persistence import PostgreSQLRecordPersistence
from tableinator.record_version import (
    SUPERSEDED,
    UNVERSIONED,
    accepts,
    has_invalid_dump_version,
    is_superseded,
    probe_dump_version_columns,
    take_dump_version,
)
from tests.hashes import content_hash


OLD = "20261101"
NEW = "20261201"


def _text(statement: Any) -> str:
    return statement.as_string() if hasattr(statement, "as_string") else str(statement)


def _calls(cursor: Any) -> list[tuple[str, Any]]:
    return [(_text(call.args[0]), call.args[1] if len(call.args) > 1 else None) for call in cursor.execute.await_args_list]


@dataclass
class Record:
    data_id: str
    sha256: str
    dump_version: str | None
    data: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.data = {"id": self.data_id, "sha256": self.sha256, "name": f"{self.data_id}@{self.dump_version}"}


class TestTakeDumpVersion:
    def test_a_real_yyyymmdd_is_returned_and_removed_from_the_document(self) -> None:
        data = {"id": "1", "dump_version": NEW, "name": "A"}
        assert take_dump_version(data) == NEW
        assert data == {"id": "1", "name": "A"}

    @pytest.mark.parametrize(
        "value",
        [
            "bench",
            "2026-12-01",
            "20261301",
            "20260230",
            "202612010",
            "",
            None,
            20261201,
            "\uff12\uff10\uff12\uff16\uff11\uff12\uff10\uff11",
            "\u0662\u0660\u0662\u0666\u0661\u0662\u0660\u0661",
        ],
    )
    def test_anything_else_orders_nothing_and_is_still_removed(self, value: Any) -> None:
        data = {"id": "1", "dump_version": value}
        assert take_dump_version(data) is None
        assert data == {"id": "1"}

    def test_an_absent_version_is_none(self) -> None:
        data = {"id": "1"}
        assert take_dump_version(data) is None
        assert data == {"id": "1"}


class TestInvalidDumpVersion:
    @pytest.mark.parametrize(
        "value",
        [
            "bench",
            "2026-12-01",
            "20261301",
            "20260230",
            "202612010",
            "",
            None,
            20261201,
            ["20261201"],
            "\uff12\uff10\uff12\uff16\uff11\uff12\uff10\uff11",
            "\u0662\u0660\u0662\u0666\u0661\u0662\u0660\u0661",
        ],
    )
    def test_a_present_version_that_cannot_order_a_record_is_invalid(self, value: Any) -> None:
        assert has_invalid_dump_version({"id": "1", "dump_version": value})

    @pytest.mark.parametrize("data", [{"id": "1"}, {"id": "1", "dump_version": "20261201"}])
    def test_an_absent_or_real_version_is_not(self, data: dict[str, Any]) -> None:
        assert not has_invalid_dump_version(data)


class TestOrdering:
    @pytest.mark.parametrize(
        ("record", "stored", "superseded"),
        [
            (OLD, NEW, True),  # the evidence: last month's record after this month's row
            (None, NEW, True),  # published before the producer stamped versions
            (NEW, NEW, False),  # a redelivery
            (NEW, OLD, False),  # the next dump
            (OLD, None, False),  # a row written before the column existed takes anything
            (None, None, False),
        ],
    )
    def test_only_a_newer_stored_row_supersedes(self, record: str | None, stored: str | None, superseded: bool) -> None:
        assert is_superseded(record, stored) is superseded

    def test_the_upsert_condition_is_the_complement_compared_as_bytes(self) -> None:
        from psycopg import sql

        assert _text(accepts(sql.Identifier("artists"))) == (
            '("artists"."dump_version" IS NULL OR (EXCLUDED."dump_version" IS NOT NULL '
            'AND EXCLUDED."dump_version" >= "artists"."dump_version" COLLATE "C"))'
        )

    @pytest.mark.parametrize(
        ("versions", "kept"),
        [
            ([NEW, OLD], 0),  # a replayed dead letter after the current record
            ([OLD, NEW], 1),
            ([None, NEW], 1),
            ([NEW, None], 0),
            ([NEW, NEW], 1),  # equals: the later arrival, as before
            ([None, None], 1),
        ],
    )
    def test_a_batch_keeps_the_newest_dumps_delivery_of_a_document(self, versions: list[str | None], kept: int) -> None:
        records = [Record("1", f"h{index}", version) for index, version in enumerate(versions)]
        assert _newest(records) == [records[kept]]


async def _write(
    mock_async_pool: Any,
    connection: Any,
    data_type: str,
    existing: list[tuple[Any, ...]],
    records: list[Record],
    *,
    guard: bool,
    returned: list[tuple[Any, ...]] | None = None,
) -> tuple[BatchWriteResult, list[tuple[str, Any]], AsyncMock, AsyncMock]:
    """Run one batch against a scripted cursor: `existing` answers the prior-state read, `returned` the upsert."""
    cursor = connection.cursor.return_value
    cursor.fetchall.side_effect = [existing, returned if returned is not None else [(record.data_id,) for record in records]]
    writer = PostgreSQLBatchWriter(mock_async_pool(connection), MagicMock(), lambda _data: {}, WriteAdmission(1), service.SeenMode.SHADOW, guard)
    graph = AsyncMock()
    aliases = AsyncMock()
    with (
        patch("tableinator.batch_writer.resolve_aliases", new=AsyncMock(side_effect=lambda _conn, refs: dict.fromkeys(refs, "native"))),
        patch("tableinator.batch_writer.attach_alias_targets", new=aliases),
        patch("tableinator.batch_writer.write_document_graph", new=graph),
    ):
        result = await writer.process_batch(data_type, records)
    return result, _calls(cursor), graph, aliases


def _upserts(calls: list[tuple[str, Any]]) -> list[tuple[str, Any]]:
    return [(text, params) for text, params in calls if text.startswith("INSERT INTO") and "ON CONFLICT (data_id)" in text]


def _appended(calls: list[tuple[str, Any]]) -> list[str]:
    return [key for text, params in calls if "loader_seen" in text for key in params[0]]


class TestGuardedBatch:
    @pytest.mark.asyncio
    async def test_a_record_older_than_its_row_writes_nothing(self, mock_async_pool: Any, mock_postgres_connection: Any) -> None:
        # The evidence: artist 2001 is stored from dump N+1; its dump-N record arrives late.
        existing = [("2001", "bbb", False, NEW)]
        result, calls, graph, aliases = await _write(
            mock_async_pool, mock_postgres_connection, "artists", existing, [Record("2001", "aaa", OLD)], guard=True
        )
        assert result.superseded_ids == {"2001"}
        assert not _upserts(calls)
        # Not refreshed either, so the purge does not read the row as fresh on its behalf.
        assert not any("updated_at = NOW()" in text for text, _params in calls)
        assert _appended(calls) == []
        assert graph.await_args.args[2] == []
        assert aliases.await_args.args[1] == []

    @pytest.mark.asyncio
    async def test_a_record_without_a_version_for_a_versioned_row_is_reported_on_its_own(
        self, mock_async_pool: Any, mock_postgres_connection: Any
    ) -> None:
        existing = [("2001", "bbb", False, NEW)]
        result, calls, _graph, _aliases = await _write(
            mock_async_pool, mock_postgres_connection, "artists", existing, [Record("2001", "aaa", None)], guard=True
        )
        assert result.superseded_ids == {"2001"}
        assert result.unversioned_ids == {"2001"}
        assert not _upserts(calls)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("order", [(OLD, None), (None, OLD)])
    async def test_an_unversioned_copy_beside_an_older_versioned_one_still_vetoes(
        self, mock_async_pool: Any, mock_postgres_connection: Any, order: tuple[str | None, ...]
    ) -> None:
        """The stored row is newer than both: the versioned copy wins the batch and is a late replay, but the
        unversioned one may be the current dump's record, and its refusal must not be lost to the dedupe."""
        existing = [("2001", "bbb", False, NEW)]
        records = [Record("2001", "aaa", v) for v in order]
        result, _calls_made, _graph, _aliases = await _write(mock_async_pool, mock_postgres_connection, "artists", existing, records, guard=True)
        assert result.superseded_ids == {"2001"}
        assert result.unversioned_ids == {"2001"}
        messages = [PendingMessage("artists", "2001", {}, "h", AsyncMock(), AsyncMock(), dump_version=v) for v in order]
        items = {m.dump_version: PostgreSQLBatchSink._item(m, result) for m in messages}
        assert (items[None].settlement, items[None].outcome) == (Settlement.REJECT, UNVERSIONED)
        assert (items[OLD].settlement, items[OLD].outcome) == (Settlement.ACK, SUPERSEDED)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("order", [(NEW, None), (None, NEW)])
    async def test_a_written_versioned_sibling_refreshes_the_row_and_vetoes_nothing(
        self, mock_async_pool: Any, mock_postgres_connection: Any, order: tuple[str | None, ...]
    ) -> None:
        existing = [("2001", "bbb", False, OLD)]
        records = [Record("2001", "aaa", v) for v in order]
        result, calls_made, _graph, _aliases = await _write(mock_async_pool, mock_postgres_connection, "artists", existing, records, guard=True)
        assert _upserts(calls_made)
        assert result.superseded_ids == frozenset()
        assert result.unversioned_ids == frozenset()
        messages = [PendingMessage("artists", "2001", {}, "h", AsyncMock(), AsyncMock(), dump_version=v) for v in order]
        assert {PostgreSQLBatchSink._item(m, result).settlement for m in messages} == {Settlement.ACK}

    @pytest.mark.asyncio
    async def test_the_rest_of_the_batch_is_written_with_its_versions(self, mock_async_pool: Any, mock_postgres_connection: Any) -> None:
        existing = [
            ("1", "h1", False, NEW),  # stale: older and changed
            ("2", "old", False, OLD),  # the next dump changed it
            ("3", "h3", False, None),  # unchanged, versionless: gets one
            ("4", "h4", False, OLD),  # unchanged, versioned: keeps it
            ("5", "h5", False, NEW),  # an unversioned record against a versioned row
        ]
        records = [
            Record("1", "x1", OLD),
            Record("2", "h2", NEW),
            Record("3", "h3", NEW),
            Record("4", "h4", NEW),
            Record("5", "x5", None),
            Record("6", "h6", NEW),
        ]
        result, calls, graph, _aliases = await _write(mock_async_pool, mock_postgres_connection, "labels", existing, records, guard=True)

        assert calls[0][0] == 'SELECT data_id, hash, gm_item_id IS NULL, dump_version FROM "labels" WHERE data_id = ANY(%s)'
        assert result.superseded_ids == {"1", "5"}
        assert result.unchanged_ids == {"3", "4"}
        ((upsert, params),) = _upserts(calls)
        assert '"dump_version" = EXCLUDED."dump_version"' in upsert
        assert 'WHERE ("labels"."dump_version" IS NULL OR' in upsert
        assert upsert.endswith('RETURNING "labels".data_id')
        hashes, ids, _data, _native, versions = params
        assert (ids, hashes, versions) == (["2", "6"], ["h2", "h6"], [NEW, NEW])
        backfill = [params for text, params in calls if 'SET "dump_version" = COALESCE' in text]
        assert backfill == [[[NEW], ["3"]]]
        refresh = [params for text, params in calls if text.startswith('UPDATE "labels" SET updated_at = NOW()')]
        assert refresh == [(["4"],)]
        assert [data_id for data_id, _data in graph.await_args.args[2]] == ["2", "6"]
        assert sorted(_appended(calls)) == ["2", "3", "4", "6"]

    @pytest.mark.asyncio
    async def test_a_record_the_upsert_refuses_writes_nothing_else(self, mock_async_pool: Any, mock_postgres_connection: Any) -> None:
        # The prior-state read saw no newer row, but a concurrent batch wrote one before the
        # upsert, whose own condition refused this record: it is absent from RETURNING.
        result, calls, graph, _aliases = await _write(
            mock_async_pool,
            mock_postgres_connection,
            "masters",
            [("7", "old", False, OLD)],
            [Record("7", "new", OLD), Record("8", "h8", OLD)],
            guard=True,
            returned=[("8",)],
        )
        assert result.superseded_ids == {"7"}
        assert [data_id for data_id, _data in graph.await_args.args[2]] == ["8"]
        assert _appended(calls) == ["8"]

    @pytest.mark.asyncio
    async def test_releases_read_media_and_store_the_version_last(self, mock_async_pool: Any, mock_postgres_connection: Any) -> None:
        result, calls, _graph, _aliases = await _write(
            mock_async_pool, mock_postgres_connection, "releases", [("9", "old", True, False, OLD)], [Record("9", "new", NEW)], guard=True
        )
        assert calls[0][0] == 'SELECT data_id, hash, media IS NULL, gm_item_id IS NULL, dump_version FROM "releases" WHERE data_id = ANY(%s)'
        assert result.superseded_ids == frozenset()
        ((_upsert, params),) = _upserts(calls)
        assert params[-1] == [NEW]
        assert len(params) == 6


class TestUnguardedBatch:
    @pytest.mark.asyncio
    async def test_without_the_column_nothing_names_it_and_writes_are_as_before(self, mock_async_pool: Any, mock_postgres_connection: Any) -> None:
        cursor = mock_postgres_connection.cursor.return_value
        result, calls, _graph, _aliases = await _write(
            mock_async_pool, mock_postgres_connection, "artists", [("2001", "bbb", False)], [Record("2001", "aaa", OLD)], guard=False
        )
        assert not any("dump_version" in text for text, _params in calls)
        assert result.superseded_ids == frozenset()
        ((upsert, params),) = _upserts(calls)
        assert "RETURNING" not in upsert
        assert params[1] == ["2001"]
        # Only the prior-state read is fetched.
        assert cursor.fetchall.await_count == 1


class TestGuardedRecord:
    async def _persist(
        self, mock_async_pool: Any, connection: Any, data_type: str, prior: tuple[Any, ...] | None, *, guard: bool
    ) -> tuple[str, list[tuple[str, Any]], AsyncMock, AsyncMock]:
        cursor = connection.cursor.return_value
        cursor.fetchone.return_value = prior
        persistence = PostgreSQLRecordPersistence(
            mock_async_pool(connection), MagicMock(), 0.9, lambda _data: {}, service.SeenMode.SHADOW, version_guard=guard
        )
        graph = AsyncMock()
        aliases = AsyncMock()
        with (
            patch("tableinator.record_persistence.resolve_aliases", new=AsyncMock(side_effect=lambda _conn, refs: dict.fromkeys(refs, "native"))),
            patch("tableinator.record_persistence.attach_alias_targets", new=aliases),
            patch("tableinator.record_persistence.write_document_graph", new=graph),
        ):
            outcome = await persistence.persist_record(data_type, "2001", {"id": "2001", "sha256": "aaa"}, dump_version=OLD)
        return outcome, _calls(cursor), graph, aliases

    @pytest.mark.asyncio
    async def test_a_refused_record_is_superseded_and_writes_nothing_else(self, mock_async_pool: Any, mock_postgres_connection: Any) -> None:
        outcome, calls, graph, aliases = await self._persist(mock_async_pool, mock_postgres_connection, "artists", (True, True), guard=True)
        assert outcome == SUPERSEDED
        ((statement, params),) = calls
        assert 'WHERE ("artists"."dump_version" IS NULL OR' in statement
        assert statement.endswith("NOT EXISTS (SELECT 1 FROM upserted) FROM prior;")
        assert params == ("2001", "aaa", "2001", params[3], "native", OLD, "aaa")
        graph.assert_not_awaited()
        aliases.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_refused_record_without_a_version_is_unversioned_not_superseded(
        self, mock_async_pool: Any, mock_postgres_connection: Any
    ) -> None:
        cursor = mock_postgres_connection.cursor.return_value
        cursor.fetchone.return_value = (True, True)
        persistence = PostgreSQLRecordPersistence(
            mock_async_pool(mock_postgres_connection), MagicMock(), 0.9, lambda _data: {}, service.SeenMode.SHADOW, version_guard=True
        )
        with (
            patch("tableinator.record_persistence.resolve_aliases", new=AsyncMock(side_effect=lambda _conn, refs: dict.fromkeys(refs, "native"))),
            patch("tableinator.record_persistence.attach_alias_targets", new=AsyncMock()),
            patch("tableinator.record_persistence.write_document_graph", new=AsyncMock()),
        ):
            outcome = await persistence.persist_record("artists", "2001", {"id": "2001", "sha256": "aaa"})
        assert outcome == UNVERSIONED

    @pytest.mark.asyncio
    async def test_a_release_reads_its_flags_in_order(self, mock_async_pool: Any, mock_postgres_connection: Any) -> None:
        outcome, calls, _graph, _aliases = await self._persist(mock_async_pool, mock_postgres_connection, "releases", (False, True, True), guard=True)
        assert outcome == SUPERSEDED
        ((_statement, params),) = calls
        assert params[5:] == ("native", OLD, "aaa", "aaa")

    @pytest.mark.asyncio
    async def test_an_accepted_record_writes_as_before(self, mock_async_pool: Any, mock_postgres_connection: Any) -> None:
        outcome, calls, graph, aliases = await self._persist(mock_async_pool, mock_postgres_connection, "artists", (True, False), guard=True)
        assert outcome == "processed"
        graph.assert_awaited_once()
        aliases.assert_awaited_once()
        assert any("loader_seen" in text for text, _params in calls)

    @pytest.mark.asyncio
    async def test_without_the_column_the_statement_does_not_name_it(self, mock_async_pool: Any, mock_postgres_connection: Any) -> None:
        outcome, calls, graph, _aliases = await self._persist(mock_async_pool, mock_postgres_connection, "artists", (True,), guard=False)
        assert outcome == "processed"
        assert "dump_version" not in calls[0][0]
        assert len(calls[0][1]) == 6
        graph.assert_awaited_once()


class _ProbePool:
    def __init__(self, rows: list[tuple[str, str | None]] | Exception) -> None:
        self.cursor = AsyncMock()
        if isinstance(rows, Exception):
            self.cursor.execute.side_effect = rows
        else:
            self.cursor.fetchall.return_value = rows
        self.conn = MagicMock()
        self.conn.cursor.return_value.__aenter__ = AsyncMock(return_value=self.cursor)
        self.conn.cursor.return_value.__aexit__ = AsyncMock(return_value=None)

    def connection(self) -> Any:
        conn = self.conn

        class _Context:
            async def __aenter__(self) -> Any:
                return conn

            async def __aexit__(self, *_exc: object) -> None:
                return None

        return _Context()


class TestProbe:
    ALL_TEXT: ClassVar[list[tuple[str, str | None]]] = [("artists", "text"), ("labels", "text"), ("masters", "text"), ("releases", "text")]

    @pytest.mark.asyncio
    async def test_text_on_every_table_turns_the_guard_on(self) -> None:
        assert await probe_dump_version_columns(_ProbePool(self.ALL_TEXT), MagicMock()) is True

    @pytest.mark.asyncio
    async def test_a_missing_column_keeps_it_off_with_a_warning(self) -> None:
        logger = MagicMock()
        rows = [*self.ALL_TEXT[:3], ("releases", None)]
        assert await probe_dump_version_columns(_ProbePool(rows), logger) is False
        assert logger.warning.call_args.kwargs["missing"] == ["releases"]

    @pytest.mark.asyncio
    async def test_another_type_keeps_it_off(self) -> None:
        logger = MagicMock()
        rows = [*self.ALL_TEXT[:3], ("releases", "integer")]
        assert await probe_dump_version_columns(_ProbePool(rows), logger) is False
        assert logger.error.call_args.kwargs["declared"] == {"releases": "integer"}

    @pytest.mark.asyncio
    async def test_a_failed_probe_keeps_it_off(self) -> None:
        assert await probe_dump_version_columns(_ProbePool(RuntimeError("down")), MagicMock()) is False


class TestEnvelope:
    @pytest.mark.asyncio
    async def test_the_batch_path_carries_the_version_beside_the_document(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), BatchConfig(batch_size=1), version_guard=True)
        seen: list[PendingMessage] = []

        async def capture(_data_type: str, messages: list[PendingMessage]) -> BatchWriteResult:
            seen.extend(messages)
            return BatchWriteResult(set(), set(), set(), frozenset({"1"}))

        processor._process_batch = capture  # type: ignore[method-assign]
        assert await processor.add_message("artists", {"id": "1", "sha256": content_hash("h"), "dump_version": OLD}, AsyncMock(), AsyncMock())
        assert seen[0].dump_version == OLD
        assert "dump_version" not in seen[0].data

    def test_an_unversioned_delivery_has_its_own_outcome(self) -> None:
        message = PendingMessage("artists", "1", {}, "h", AsyncMock(), AsyncMock(), dump_version=None)
        result = BatchWriteResult(set(), set(), set(), frozenset({"1"}), frozenset({"1"}))
        assert PostgreSQLBatchSink._outcome(message, result) == UNVERSIONED

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", [20261201, "\uff12\uff10\uff12\uff16\uff11\uff12\uff10\uff11"])
    async def test_a_malformed_version_is_dead_lettered_before_it_is_submitted(self, value: Any) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), BatchConfig(batch_size=1), version_guard=True)
        processor._process_batch = AsyncMock()  # type: ignore[method-assign]
        ack, nack = AsyncMock(), AsyncMock()
        assert not await processor.add_message("artists", {"id": "1", "sha256": content_hash("h"), "dump_version": value}, ack, nack)
        nack.assert_awaited_once()
        ack.assert_not_awaited()
        processor._process_batch.assert_not_awaited()
        assert processor.had_dlq_nacks("artists")

    def test_an_unversioned_delivery_is_dead_lettered_and_a_superseded_one_is_acknowledged(self) -> None:
        """Only a record refused for lacking a usable version is dead-lettered: a late replay must not block the purge."""
        unversioned = PendingMessage("artists", "1", {}, "h", AsyncMock(), AsyncMock())
        late = PendingMessage("artists", "2", {}, "h", AsyncMock(), AsyncMock(), dump_version=OLD)
        result = BatchWriteResult(set(), set(), set(), frozenset({"1", "2"}), frozenset({"1"}))
        assert PostgreSQLBatchSink._item(unversioned, result) == BatchItemResult(Settlement.REJECT, UNVERSIONED)
        assert PostgreSQLBatchSink._item(late, result) == BatchItemResult(Settlement.ACK, SUPERSEDED)

    def test_a_dead_lettered_unversioned_delivery_vetoes_through_the_dlq_nack_flag(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), BatchConfig(batch_size=1), version_guard=True)
        assert not processor.had_dlq_nacks("artists")
        processor._observer.settled(entity="artists", result=DeliveryResult(Settlement.REJECT, UNVERSIONED), duration_s=0.0, span=MagicMock())
        assert processor.had_dlq_nacks("artists")

    def test_a_superseded_delivery_has_its_own_outcome(self) -> None:
        message = PendingMessage("artists", "1", {}, "h", AsyncMock(), AsyncMock(), dump_version=OLD)
        assert PostgreSQLBatchSink._outcome(message, BatchWriteResult({"1"}, set(), set(), frozenset({"1"}))) == SUPERSEDED

    @pytest.mark.asyncio
    async def test_the_direct_path_passes_the_version_and_stores_no_envelope(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(service, "BATCH_MODE", False)
        monkeypatch.setattr(service, "shutdown_requested", False)
        monkeypatch.setattr(service, "connection_pool", MagicMock())
        monkeypatch.setattr(service, "write_admission", WriteAdmission(1))
        persisted: list[tuple[Any, ...]] = []

        async def persist(_self: Any, data_type: str, data_id: str, data: dict[str, Any], dump_version: str | None = None) -> str:
            persisted.append((data_type, data_id, data, dump_version))
            return SUPERSEDED

        monkeypatch.setattr(service.PostgreSQLRecordPersistence, "persist_record", persist)
        message = MagicMock()
        message.body = json.dumps({"id": "2001", "sha256": content_hash("aaa"), "name": "OLD", "dump_version": OLD}).encode()
        message.headers = {}
        message.ack = AsyncMock()
        message.nack = AsyncMock()
        await service.on_data_message(message, "artists")
        ((data_type, data_id, data, dump_version),) = persisted
        assert (data_type, data_id, dump_version) == ("artists", "2001", OLD)
        assert "dump_version" not in data
        message.ack.assert_awaited_once()


class TestCompletedExtraction:
    """A record older than the type's newest completed extraction writes nothing, row or no row."""

    LATCH = LatchRelation("public", "loader_extraction_latch")

    async def _batch(
        self, pool: Any, connection: Any, records: list[Record], completed: str | None
    ) -> tuple[BatchWriteResult, list[tuple[str, Any]]]:
        cursor = connection.cursor.return_value
        cursor.fetchall.side_effect = [[(completed,)] if completed else [], [], [(record.data_id,) for record in records]]
        writer = PostgreSQLBatchWriter(
            pool(connection), MagicMock(), lambda _data: {}, WriteAdmission(1), service.SeenMode.SHADOW, True, completion_latch=self.LATCH
        )
        with (
            patch("tableinator.batch_writer.attach_alias_targets", new=AsyncMock()),
            patch("tableinator.batch_writer.write_document_graph", new=AsyncMock()),
        ):
            return await writer.process_batch("artists", records), _calls(cursor)

    @pytest.mark.asyncio
    async def test_batch_an_old_record_without_a_row_is_superseded(self, mock_async_pool: Any, mock_postgres_connection: Any) -> None:
        records = [Record("1", "a", OLD), Record("2", "b", NEW), Record("3", "c", None)]
        result, calls = await self._batch(mock_async_pool, mock_postgres_connection, records, NEW)
        assert result.superseded_ids == {"1"}
        assert result.unversioned_ids == frozenset()
        assert sorted(_upserts(calls)[0][1][1]) == ["2", "3"]
        assert sorted(_appended(calls)) == ["2", "3"]

    @pytest.mark.asyncio
    async def test_batch_an_old_copy_beside_a_current_or_unversioned_one_leaves_that_one_to_be_written(
        self, mock_async_pool: Any, mock_postgres_connection: Any
    ) -> None:
        for sibling in (NEW, None):
            result, calls = await self._batch(mock_async_pool, mock_postgres_connection, [Record("1", "a", OLD), Record("1", "b", sibling)], NEW)
            assert result.superseded_ids == frozenset()
            assert _upserts(calls)[-1][1][0] == ["b"]

    @pytest.mark.asyncio
    async def test_batch_a_first_import_has_nothing_to_be_older_than(self, mock_async_pool: Any, mock_postgres_connection: Any) -> None:
        result, calls = await self._batch(mock_async_pool, mock_postgres_connection, [Record("1", "a", OLD)], None)
        assert result.superseded_ids == frozenset()
        assert _upserts(calls)

    @pytest.mark.asyncio
    async def test_single_an_old_record_writes_nothing(self, mock_async_pool: Any, mock_postgres_connection: Any) -> None:
        cursor = mock_postgres_connection.cursor.return_value
        # The inline refresh path records a marker's version unchecked; one that is no date orders nothing.
        cursor.fetchall.return_value = [("20269999",), (NEW,), ("20200101",)]
        persistence = PostgreSQLRecordPersistence(
            mock_async_pool(mock_postgres_connection), MagicMock(), 0.9, lambda _data: {}, version_guard=True, completion_latch=self.LATCH
        )
        assert await persistence.persist_record("artists", "1", {"id": "1", "sha256": "a"}, dump_version=OLD) == SUPERSEDED
        ((statement, params),) = _calls(cursor)
        assert "loader_extraction_latch" in statement
        assert params["data_type"] == "artists"
