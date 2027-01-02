from __future__ import annotations

from operator import itemgetter
from typing import TYPE_CHECKING, Any, NamedTuple, Protocol

from common import DatabaseUnavailableError
from common.identity import resolve_aliases
from psycopg import sql
from psycopg.types.json import Jsonb

from tableinator.extraction_latch import newest_completed_version
from tableinator.graph_writer import write_document_graph
from tableinator.identity import AliasTally, alias_claims, alias_ref, attach_alias_targets
from tableinator.record_version import DUMP_VERSION_COLUMN, accepts, is_superseded, predates
from tableinator.seen_list import SeenMode, append_seen
from tableinator.write_watch import postgres_writes


if TYPE_CHECKING:
    import uuid
    from collections.abc import Callable, Sequence

    from common import WriteAdmission

    from tableinator.extraction_latch import LatchRelation


def _upsert(data_type: str, *, versioned: bool = False) -> sql.Composed:
    """Return the set-based entity upsert, whose arrays are `_process_batch`'s record columns.

    The versioned spelling also stores each record's `dump_version`, refuses to replace a row a
    newer dump wrote (`tableinator.record_version`), and returns the id of every row it wrote, so a
    refused record is exactly an id it does not return.
    """
    columns = ["hash", "data_id", "data", *(["media"] if data_type == "releases" else []), "gm_item_id"]
    types = ["text", "text", "jsonb", *(["jsonb"] if data_type == "releases" else []), "uuid"]
    if versioned:
        columns.append(DUMP_VERSION_COLUMN)
        types.append("text")
    table = sql.Identifier(data_type)
    assigned = [column for column in columns if column != "data_id"]
    return sql.SQL(
        "INSERT INTO {table} ({columns}, updated_at) "
        "SELECT {incoming}, NOW() "
        "FROM unnest({arrays}) "
        "AS incoming({columns}) "
        "ON CONFLICT (data_id) DO UPDATE "
        "SET {assignments}, updated_at = NOW() "
        "{condition}"
    ).format(
        table=table,
        columns=sql.SQL(", ").join(sql.Identifier(column) for column in columns),
        incoming=sql.SQL(", ").join(sql.Identifier("incoming", column) for column in columns),
        arrays=sql.SQL(", ").join(sql.SQL("%b::{}[]").format(sql.SQL(type_)) for type_ in types),
        assignments=sql.SQL(", ").join(sql.SQL("{column} = EXCLUDED.{column}").format(column=sql.Identifier(column)) for column in assigned),
        condition=sql.SQL("WHERE {} RETURNING {}.data_id").format(accepts(table), table) if versioned else sql.SQL(""),
    )


def _backfill(column: str, column_type: str, data_type: str) -> sql.Composed:
    """Return the set-based UPDATE filling one column on hash-unchanged rows."""
    return sql.SQL(
        "UPDATE {table} SET {column} = incoming.value, updated_at = NOW() "
        "FROM unnest(%b::{type}[], %b::text[]) AS incoming(value, data_id) "
        "WHERE {table}.data_id = incoming.data_id"
    ).format(table=sql.Identifier(data_type), column=sql.Identifier(column), type=sql.SQL(column_type))


def _version_backfill(data_type: str) -> sql.Composed:
    """Return the set-based UPDATE giving hash-unchanged, versionless rows the record's version.

    It refreshes `updated_at` whatever it finds, as the other backfills do, because the rows it
    names are left out of the plain refresh. It fills only a version that is still NULL, so a
    concurrent write of a newer dump keeps its own.
    """
    return sql.SQL(
        "UPDATE {table} SET {column} = COALESCE({table}.{column}, incoming.value), updated_at = NOW() "
        "FROM unnest(%b::text[], %b::text[]) AS incoming(value, data_id) "
        "WHERE {table}.data_id = incoming.data_id"
    ).format(table=sql.Identifier(data_type), column=sql.Identifier(DUMP_VERSION_COLUMN))


def _newest(messages: Sequence[BatchRecord]) -> list[BatchRecord]:
    """Return one delivery per document: the newest dump's, and the later arrival between equals.

    A set-based upsert may not touch a row twice, and a superseded payload has nothing left to
    assert. A batch can hold a replayed dead letter beside the current dump's record for the same
    id, in either order, so arrival order alone would let the older one win.
    """
    newest: dict[str, BatchRecord] = {}
    for msg in messages:
        held = newest.get(msg.data_id)
        if held is None or not is_superseded(msg.dump_version, held.dump_version):
            newest[msg.data_id] = msg
    return list(newest.values())


def _unzipped(rows: Sequence[tuple[Any, ...]]) -> list[list[Any]]:
    """Return statement parameters as the one array per column `unnest` reads.

    Bound in binary, which spares the quotes in every JSON payload the array text escaping.
    """
    return [list(column) for column in zip(*rows, strict=True)]


class BatchRecord(Protocol):
    data_id: str
    data: dict[str, Any]
    sha256: str
    # The producer's `dump_version`, already taken out of `data` (`record_version.take_dump_version`).
    dump_version: str | None


class BatchWriteResult(NamedTuple):
    """Records skipped by hash, the subsets receiving a backfill, and records a newer dump superseded."""

    unchanged_ids: set[str]
    media_backfilled_ids: set[str]
    identity_backfilled_ids: set[str]
    # Older than the stored row or than the type's newest completed extraction, so nothing was written for them (`tableinator.record_version`).
    superseded_ids: frozenset[str] = frozenset()
    # The subset of `superseded_ids` for which a delivery with no `dump_version` at all was refused: not a
    # late replay, so it is dead-lettered (the dead letter vetoes the type's purge). Only that delivery:
    # a versioned sibling of the same id is superseded and acknowledged.
    unversioned_ids: frozenset[str] = frozenset()


class PostgreSQLBatchWriter:
    """Own entity-specific statements and parameters for one atomic batch write."""

    def __init__(
        self,
        connection_pool: Any,
        logger: Any,
        media_resolver: Callable[[dict[str, Any]], dict[str, Any]],
        admission: WriteAdmission | None = None,
        seen_mode: SeenMode = SeenMode.TOUCH,
        version_guard: bool = False,
        alias_tally: AliasTally | None = None,
        completion_latch: LatchRelation | None = None,
    ) -> None:
        self.connection_pool = connection_pool
        self.logger = logger
        self.media_resolver = media_resolver
        self.admission = admission
        self.seen_mode = seen_mode
        # On only once `probe_dump_version_columns` has found the column on every entity table.
        self.version_guard = version_guard
        self.alias_tally = alias_tally if alias_tally is not None else AliasTally()
        # Where the guard reads the type's newest completed extraction; None when it is not declared.
        self.completion_latch = completion_latch

    async def process_batch(
        self,
        data_type: str,
        messages: Sequence[BatchRecord],
    ) -> BatchWriteResult:
        """Write a batch in one transaction and report unchanged records."""
        if self.admission is None:
            raise DatabaseUnavailableError("Write admission not initialized")
        async with self.admission.slot():
            with postgres_writes.track(data_type):
                return await self._process_batch(data_type, messages)

    async def _process_batch(
        self,
        data_type: str,
        messages: Sequence[BatchRecord],
    ) -> BatchWriteResult:
        """Run SQL while the caller holds the shared pool admission slot."""
        guarded = self.version_guard
        async with self.connection_pool.connection() as conn:
            await conn.set_autocommit(False)
            async with conn.transaction(), conn.cursor() as cursor:
                # A record older than the type's newest completed extraction writes nothing, even
                # with no row to compare it with: the purge may have deleted that row
                # (tableinator.record_version). Dropped before the newest delivery per id is
                # chosen, so a current sibling is judged on its own.
                completed: str | None = None
                if guarded and self.completion_latch is not None:
                    completed = await newest_completed_version(cursor, self.completion_latch, data_type)
                latest = _newest([msg for msg in messages if not predates(msg.dump_version, completed)])
                data_ids = [msg.data_id for msg in latest]
                outdated_ids = {msg.data_id for msg in messages} - set(data_ids)
                # The prior state of every row the batch names: its hash for the gate, whether its
                # media and native identity still need a backfill, and, once the schema carries
                # it, the dump that last changed it for the ordering guard.
                selected = ["data_id", "hash", *(["media IS NULL"] if data_type == "releases" else []), "gm_item_id IS NULL"]
                if guarded:
                    selected.append(DUMP_VERSION_COLUMN)
                await cursor.execute(  # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
                    sql.SQL("SELECT {selected} FROM {table} WHERE data_id = ANY(%s)").format(
                        selected=sql.SQL(", ").join(sql.SQL(column) for column in selected), table=sql.Identifier(data_type)
                    ),
                    (data_ids,),
                )
                existing_rows = [dict(zip(selected, row, strict=True)) for row in await cursor.fetchall()]
                existing_hashes = {row["data_id"]: row["hash"] for row in existing_rows}
                media_is_null_ids = {row["data_id"] for row in existing_rows if row.get("media IS NULL")}
                identity_is_null_ids = {row["data_id"] for row in existing_rows if row["gm_item_id IS NULL"]}
                stored_versions: dict[str, str | None] = {row["data_id"]: row.get(DUMP_VERSION_COLUMN) for row in existing_rows}

                # The ordering guard (tableinator.record_version): a record older than its stored
                # row writes nothing in this batch, not even the refresh or seen entry that would
                # keep a row the newer dump dropped. The upsert below repeats the test, for a row
                # a concurrent batch wrote after this read.
                superseded_ids: set[str] = set(outdated_ids)
                if guarded:
                    superseded_ids |= {msg.data_id for msg in latest if is_superseded(msg.dump_version, stored_versions.get(msg.data_id))}
                current = [msg for msg in latest if msg.data_id not in superseded_ids]

                # Native identity (ADR 0009): one resolve for the whole batch, on this
                # transaction's own connection and before any write, so the batch is either
                # fully identified or rolled back whole. `resolve_aliases` mints the misses
                # and opens no SAVEPOINT, so a failure surfaces to this transaction.
                refs = {msg.data_id: alias_ref(data_type, msg.data_id) for msg in current}
                native_ids = await resolve_aliases(conn, list(refs.values()))
                unresolved = sorted(data_id for data_id, ref in refs.items() if ref not in native_ids)
                if unresolved:
                    # Every Discogs entity kind is a catalog kind, so a miss here is a broken
                    # assumption rather than a retryable outage: fail the batch as poison.
                    raise RuntimeError(f"resolve_aliases returned no native id for {data_type}: {unresolved}")

                records_to_upsert: list[tuple[Any, ...]] = []
                # The documents the hash gate let through, so the graph rows derived below
                # are exactly the rows of the entity rows written above.
                changed_documents: list[tuple[str, dict[str, Any]]] = []
                unchanged_ids: list[str] = []
                media_backfills: list[tuple[Jsonb, str]] = []
                identity_backfills: list[tuple[uuid.UUID, str]] = []
                version_backfills: list[tuple[str, str]] = []
                for msg in current:
                    native_id = native_ids[refs[msg.data_id]]
                    existing_hash = existing_hashes.get(msg.data_id)
                    if existing_hash == msg.sha256:
                        unchanged_ids.append(msg.data_id)
                        if msg.data_id in media_is_null_ids:
                            media_backfills.append((Jsonb(self.media_resolver(msg.data)), msg.data_id))
                        if msg.data_id in identity_is_null_ids:
                            identity_backfills.append((native_id, msg.data_id))
                        # The version is not part of the gate, so an unchanged row keeps the
                        # version of its last change; only a row with none yet is given one.
                        if guarded and msg.dump_version is not None and stored_versions.get(msg.data_id) is None:
                            version_backfills.append((msg.dump_version, msg.data_id))
                        continue
                    changed_documents.append((msg.data_id, msg.data))
                    record: tuple[Any, ...] = (msg.sha256, msg.data_id, Jsonb(msg.data))
                    if data_type == "releases":
                        record = (*record, Jsonb(self.media_resolver(msg.data)))
                    record = (*record, native_id)
                    if guarded:
                        record = (*record, msg.dump_version)
                    records_to_upsert.append(record)

                media_backfilled_ids = {data_id for _media, data_id in media_backfills}
                identity_backfilled_ids = {data_id for _native_id, data_id in identity_backfills}
                version_backfilled_ids = {data_id for _version, data_id in version_backfills}

                if unchanged_ids:
                    self.logger.debug(
                        "🔄 Skipped unchanged records",
                        data_type=data_type,
                        skipped=len(unchanged_ids) - len(media_backfills),
                        media_backfilled=len(media_backfills),
                        identity_backfilled=len(identity_backfills),
                        version_backfilled=len(version_backfills),
                    )
                    # A backfill UPDATE carries its own NOW(), so the rows it touches are
                    # excluded from the plain updated_at refresh rather than written twice. In
                    # seen mode there is no refresh at all: the seen list below records that
                    # the extraction saw these rows, and the purge reads it instead.
                    backfilled_ids = media_backfilled_ids | identity_backfilled_ids | version_backfilled_ids
                    refresh_ids = [data_id for data_id in unchanged_ids if data_id not in backfilled_ids]
                    if refresh_ids and self.seen_mode.touches:
                        await cursor.execute(  # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
                            sql.SQL("UPDATE {table} SET updated_at = NOW() WHERE data_id = ANY(%s)").format(table=sql.Identifier(data_type)),
                            (refresh_ids,),
                        )

                if media_backfills:
                    self.logger.info(
                        "🎚️ Backfilled media on hash-unchanged rows",
                        data_type=data_type,
                        media_backfilled=len(media_backfills),
                    )
                    await cursor.execute(_backfill("media", "jsonb", data_type), _unzipped(media_backfills))

                if identity_backfills:
                    self.logger.info(
                        "🪪 Backfilled gm_item_id on hash-unchanged rows",
                        data_type=data_type,
                        identity_backfilled=len(identity_backfills),
                    )
                    await cursor.execute(_backfill("gm_item_id", "uuid", data_type), _unzipped(identity_backfills))

                if version_backfills:
                    self.logger.info(
                        "🧭 Backfilled dump_version on hash-unchanged rows",
                        data_type=data_type,
                        version_backfilled=len(version_backfills),
                    )
                    await cursor.execute(_version_backfill(data_type), _unzipped(version_backfills))

                if records_to_upsert:
                    # Sorted so writers redelivered the same documents lock them in one order.
                    records_to_upsert.sort(key=itemgetter(1))
                    await cursor.execute(_upsert(data_type, versioned=guarded), _unzipped(records_to_upsert))
                    # Refused by the upsert's own ordering test: a concurrent batch wrote a newer
                    # dump's row after the read above. Nothing else is written for them either.
                    refused = {record[1] for record in records_to_upsert} - {str(row[0]) for row in await cursor.fetchall()} if guarded else set()
                    if refused:
                        superseded_ids |= refused
                        changed_documents = [(data_id, data) for data_id, data in changed_documents if data_id not in refused]

                    self.logger.debug(
                        "🐘 Batch upserted records",
                        data_type=data_type,
                        upserted=len(records_to_upsert) - len(refused),
                        skipped=len(unchanged_ids) - len(media_backfills),
                        media_backfilled=len(media_backfills),
                        identity_backfilled=len(identity_backfills),
                        version_backfilled=len(version_backfills),
                    )

                # Every delivery reports its own outcome, so look at all of them, not only the newest per id: an
                # unversioned copy beside an older versioned one is refused with the row when the stored row is
                # newer than both. When a sibling was written the row was refreshed and nothing is refused.
                unversioned_ids = {msg.data_id for msg in messages if msg.dump_version is None and msg.data_id in superseded_ids}
                if unversioned_ids:
                    self.logger.warning(
                        "⚠️ Refused records with no dump_version for rows that have one: their rows were not refreshed, so they are dead-lettered to keep the purge vetoed. A replay is refused again; once a versioned dump has loaded this type, discard these dead letters (docs/operations.md, Unversioned dead letters)",
                        data_type=data_type,
                        unversioned=len(unversioned_ids),
                        sample=sorted(unversioned_ids)[:5],
                    )
                if outdated_ids:
                    self.logger.info(
                        "⏭️ Skipped records older than the newest completed extraction",
                        data_type=data_type,
                        completed_version=completed,
                        superseded=len(outdated_ids),
                        sample=sorted(outdated_ids)[:5],
                    )
                older_than_row = superseded_ids - unversioned_ids - outdated_ids
                if older_than_row:
                    self.logger.info(
                        "⏭️ Skipped records older than the stored row",
                        data_type=data_type,
                        superseded=len(older_than_row),
                        sample=sorted(older_than_row)[:5],
                    )
                current = [msg for msg in current if msg.data_id not in superseded_ids]

                # Identifier aliases (ADR 0011): every release in the batch contributes, not
                # only the ones whose hash changed. The existing-rows SELECT reads the entity
                # table and cannot see whether a row's aliases were ever attached, so a row
                # skipped by hash is exactly the row whose aliases are most likely missing.
                # Attaching is idempotent, so re-attaching a present alias costs one conflicted
                # INSERT row and nothing else. One attach per batch, after the upsert and on this
                # transaction's own connection, so the aliases and the rows they point at commit
                # or roll back together. A superseded record attaches nothing: its aliases could
                # be ones the newer dump dropped.
                claims = alias_claims(data_type, [(msg.data, native_ids[refs[msg.data_id]], msg.dump_version) for msg in current])
                conflicts = await attach_alias_targets(conn, claims, self.logger, data_type)

                # The graph vertices and edges each changed document asserts, on this same
                # transaction, so a document and the edges derived from it commit or roll
                # back together. A document the hash gate skipped is skipped here too.
                await write_document_graph(cursor, data_type, changed_documents)

                # Every id this batch processed — unchanged, changed, new, and backfilled — on
                # this same transaction, so a batch that rolls back appends nothing and a
                # committed one has always appended. Appending changed and new rows too, which
                # the purge's age test would keep anyway, is what makes the seen count
                # comparable to the extractor's record_counts. A superseded record is not
                # evidence that this extraction saw the document, so it is not appended.
                if self.seen_mode.appends:
                    await append_seen(cursor, data_type, [msg.data_id for msg in current])

                result = BatchWriteResult(
                    set(unchanged_ids), media_backfilled_ids, identity_backfilled_ids, frozenset(superseded_ids), frozenset(unversioned_ids)
                )

        # Only after the commit: a batch that rolls back is written again and would count twice.
        self.alias_tally.add(data_type, [msg.dump_version for msg in current], claims, conflicts)
        return result
