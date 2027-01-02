from datetime import UTC, datetime
from typing import Any

from common.identity import resolve_aliases
from psycopg import sql
from psycopg.types.json import Jsonb

from tableinator.extraction_latch import LatchRelation, newest_completed_version
from tableinator.graph_writer import purge_document_graph, write_document_graph
from tableinator.identity import AliasTally, alias_claims, alias_ref, attach_alias_targets
from tableinator.record_version import DUMP_VERSION_COLUMN, SUPERSEDED, UNVERSIONED, accepts, predates
from tableinator.seen_list import (
    DEFAULT_MIN_FRACTION,
    STALE_TABLE,
    SeenMode,
    append_seen,
    create_stale_table,
    guard_reason,
    read_shadow,
    read_status,
    reopened_here,
    restarted_since,
    set_purge_work_mem,
    start_list,
)
from tableinator.write_watch import postgres_writes


def _record_upsert(data_type: str, *, versioned: bool) -> sql.Composed:
    """Return the single-record upsert, which reports the row's prior state in one round trip.

    Its `prior` CTE reads the row's hash on the pre-statement snapshot, so it sees the hash the
    upsert is about to overwrite. The result has one row when the document was already stored:
    for `releases`, whether only its NULL media was filled, then for every table whether the
    content changed and, in the versioned spelling, whether the ordering guard refused the record
    (`tableinator.record_version`). The versioned spelling stores the record's `dump_version` with
    a content change, gives a versionless row the record's version once, and repeats the guard
    in the `ON CONFLICT` condition, so a row a newer dump wrote is left untouched.
    """
    releases = data_type == "releases"
    columns = ["hash", "data_id", "data", *(["media"] if releases else []), "gm_item_id"]
    changed = "{table}.hash != EXCLUDED.hash"
    assignments = [
        f"hash = CASE WHEN {changed} THEN EXCLUDED.hash ELSE {{table}}.hash END",
        f"data = CASE WHEN {changed} THEN EXCLUDED.data ELSE {{table}}.data END",
        *([f"media = CASE WHEN {changed} OR {{table}}.media IS NULL THEN EXCLUDED.media ELSE {{table}}.media END"] if releases else []),
        "gm_item_id = EXCLUDED.gm_item_id",
    ]
    reported = [
        *(["COALESCE(prior.prior_hash = %s, false) AND prior.prior_media_is_null"] if releases else []),
        "prior.prior_hash IS DISTINCT FROM %s",
    ]
    condition: sql.Composable = sql.SQL("")
    if versioned:
        columns.append(DUMP_VERSION_COLUMN)
        assignments.append(
            f"{DUMP_VERSION_COLUMN} = CASE WHEN {changed} THEN EXCLUDED.{DUMP_VERSION_COLUMN} "
            f"ELSE COALESCE({{table}}.{DUMP_VERSION_COLUMN}, EXCLUDED.{DUMP_VERSION_COLUMN}) END"
        )
        reported.append("NOT EXISTS (SELECT 1 FROM upserted)")
        condition = sql.SQL("WHERE {} ").format(accepts(sql.Identifier(data_type)))
    prior = "hash AS prior_hash, media IS NULL AS prior_media_is_null" if releases else "hash AS prior_hash"
    return sql.SQL(
        "WITH prior AS (SELECT " + prior + " FROM {table} WHERE data_id = %s), "  # noqa: S608 -- module constants only
        "upserted AS ("
        "INSERT INTO {table} (" + ", ".join(columns) + ", updated_at) "
        "VALUES (" + ", ".join("%s" for _column in columns) + ", NOW()) "
        "ON CONFLICT (data_id) DO UPDATE SET " + ", ".join(assignments) + ", updated_at = NOW() "
        "{condition}RETURNING 1"
        ") "
        "SELECT " + ", ".join(reported) + " FROM prior;"
    ).format(table=sql.Identifier(data_type), condition=condition)


def parse_started_at(started_at: str) -> datetime:
    """Return the extraction's start as an aware datetime; a naive stamp is UTC."""
    started_at_dt = datetime.fromisoformat(started_at)
    if started_at_dt.tzinfo is None:
        started_at_dt = started_at_dt.replace(tzinfo=UTC)
    return started_at_dt


def purge_input_defect(data: dict[str, Any], data_type: str) -> str | None:
    """Return why an `extraction_complete` cannot feed this type's purge, or None if it can.

    Each reason is a property of the message itself, so no redelivery can cure it: the caller
    refuses the marker to the dead-letter queue rather than requeueing it. A missing
    `started_at` is not a defect; the purge already skips itself for that (`purge_stale_rows`).
    """
    started_at = data.get("started_at")
    if started_at not in (None, ""):
        if not isinstance(started_at, str):
            return "extraction_complete started_at is not a string"
        try:
            parse_started_at(started_at)
        except ValueError:
            return "extraction_complete started_at is not an ISO 8601 timestamp"
    record_counts = data.get("record_counts", {})
    if not isinstance(record_counts, dict):
        return "extraction_complete record_counts is not an object"
    record_count = record_counts.get(data_type)
    if record_count is not None and (isinstance(record_count, bool) or not isinstance(record_count, int) or record_count < 0):
        return f"extraction_complete record_counts.{data_type} is not a non-negative integer"
    return None


class PostgreSQLRecordPersistence:
    """Own record-specific PostgreSQL statements for the non-batch consumer."""

    def __init__(
        self,
        connection_pool: Any,
        logger: Any,
        purge_max_delete_fraction: float,
        media_resolver: Any,
        seen_mode: SeenMode = SeenMode.TOUCH,
        seen_min_fraction: float = DEFAULT_MIN_FRACTION,
        version_guard: bool = False,
        alias_tally: AliasTally | None = None,
        completion_latch: LatchRelation | None = None,
    ) -> None:
        self.connection_pool = connection_pool
        self.logger = logger
        self.purge_max_delete_fraction = purge_max_delete_fraction
        self.media_resolver = media_resolver
        self.seen_mode = seen_mode
        self.seen_min_fraction = seen_min_fraction
        # On only once `probe_dump_version_columns` has found the column on every entity table.
        self.version_guard = version_guard
        self.alias_tally = alias_tally if alias_tally is not None else AliasTally()
        # Where the guard reads the type's newest completed extraction; None when it is not declared.
        self.completion_latch = completion_latch

    async def purge_stale_rows(
        self,
        data_type: str,
        started_at: str,
        record_count: int | None = None,
    ) -> str | None:
        """Delete rows not refreshed by the current extraction when safe.

        Returns why a seen-mode guard skipped the purge, or None. The caller records a returned
        reason exactly as it records a dead-letter veto (`purge_vetoed` on the latch, so the
        consecutive-veto alert counts it), and then restarts the list with `start_seen_list`.
        """
        if not started_at:
            self.logger.warning(
                "⚠️ No started_at in extraction_complete, skipping stale row purge",
                data_type=data_type,
            )
            return None

        started_at_dt = parse_started_at(started_at)

        if record_count == 0:
            self.logger.warning(
                "⚠️ Skipping stale row purge — extractor reported 0 records this session (resumed extraction?)",
                data_type=data_type,
            )
            await self.start_seen_list(data_type, started_at)
            return None

        try:
            async with self.connection_pool.connection() as conn:
                await conn.set_autocommit(False)
                async with conn.transaction(), conn.cursor() as cursor:
                    if self.seen_mode is SeenMode.SEEN:
                        return await self._seen_purge(cursor, data_type, started_at_dt, record_count)
                    if self.seen_mode is SeenMode.SHADOW:
                        await set_purge_work_mem(cursor)
                        await self._log_shadow(conn, cursor, data_type, started_at_dt, record_count)
                    await self._touch_purge(cursor, data_type, started_at_dt)
                    if self.seen_mode is SeenMode.SHADOW:
                        # The shadow reload proves the list; it must never hold up the purge
                        # that is still the real one, so a failed restart is only logged. The
                        # list then stays intact for the next extraction, only larger.
                        try:
                            async with conn.transaction():
                                await start_list(cursor, data_type, started_at_dt, self.logger)
                        except Exception as error:
                            self.logger.error("❌ Could not restart the seen list", data_type=data_type, error_type=type(error).__name__)
        except Exception as exc:
            self.logger.error(
                f"❌ Failed to purge stale {data_type} rows",
                data_type=data_type,
                error=str(exc),
            )
            raise
        return None

    async def _touch_purge(self, cursor: Any, data_type: str, started_at_dt: datetime) -> None:
        """Delete the rows whose `updated_at` predates the extraction, under the delete cap."""
        await cursor.execute(  # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
            sql.SQL("SELECT count(*) FROM {table}").format(table=sql.Identifier(data_type))
        )
        total_row = await cursor.fetchone()
        total_count = total_row[0] if total_row else 0

        if total_count == 0:
            self.logger.info(
                f"✅ No {data_type} rows to purge (table empty)",
                data_type=data_type,
            )
            return

        await cursor.execute(  # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
            sql.SQL("SELECT count(*) FROM {table} WHERE updated_at < %s").format(table=sql.Identifier(data_type)),
            (started_at_dt,),
        )
        stale_row = await cursor.fetchone()
        stale_count = stale_row[0] if stale_row else 0

        if stale_count == 0:
            self.logger.info(
                f"✅ No stale {data_type} rows to purge",
                data_type=data_type,
            )
            return

        if self._refuse(data_type, stale_count, total_count):
            return

        # The edges of the documents this DELETE is about to remove, swept
        # first so the join that names them still has rows to join against.
        # Set-based and server-side: no deleted id is streamed back, which is
        # what keeps a large purge O(1) in the client.
        await purge_document_graph(cursor, data_type, started_at_dt)

        await cursor.execute(  # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
            sql.SQL("DELETE FROM {table} WHERE updated_at < %s").format(table=sql.Identifier(data_type)),
            (started_at_dt,),
        )
        deleted_count = cursor.rowcount

        self.logger.info(
            f"🧹 Purged {deleted_count} stale {data_type} rows (not updated since extraction started)",
            data_type=data_type,
            deleted=deleted_count,
        )

    def _refuse(self, data_type: str, stale_count: int, total_count: int) -> bool:
        """Return whether PURGE_MAX_DELETE_FRACTION refuses this purge, logging the refusal."""
        delete_fraction = stale_count / total_count
        if delete_fraction < self.purge_max_delete_fraction:
            return False
        self.logger.error(
            f"🛡️ Refusing to purge {stale_count}/{total_count} "
            f"{data_type} rows ({delete_fraction:.1%} of table) — exceeds "
            f"safety cap, likely a resumed extraction not a dump shrink",
            data_type=data_type,
            stale=stale_count,
            total=total_count,
            fraction=round(delete_fraction, 4),
        )
        return True

    async def _log_shadow(self, conn: Any, cursor: Any, data_type: str, started_at_dt: datetime, record_count: int | None) -> None:
        """Log how the seen purge would differ from the touch purge about to run. Never deletes.

        In a savepoint, so a failure is logged and the touch purge still runs.
        """
        try:
            async with conn.transaction():
                status = await read_status(cursor, data_type, started_at_dt)
                shadow = await read_shadow(cursor, data_type, started_at_dt)
        except Exception as error:
            self.logger.error("❌ Could not compare the seen purge with the touch purge", data_type=data_type, error_type=type(error).__name__)
            return
        fields = {
            "data_type": data_type,
            "started_at": started_at_dt.isoformat(),
            # When the list was last started, or None when its registry row is gone. `intact` needs
            # it at least the clock margin before `started_at`.
            "opened_at": status.opened_at.isoformat() if status.opened_at else None,
            "matches": shadow.matches,
            "intact": shadow.intact,
            "total_rows": shadow.total_rows,
            "touch_purge": shadow.touch_purge,
            "seen_purge": shadow.seen_purge,
            "refreshed_not_seen": shadow.refreshed_not_seen,
            "seen_not_refreshed": shadow.seen_not_refreshed,
            "refreshed_not_seen_sample": shadow.refreshed_not_seen_sample,
            "seen_not_refreshed_sample": shadow.seen_not_refreshed_sample,
            "seen_keys": status.seen_keys,
            "record_count": record_count,
            # What SEEN_MIN_FRACTION is calibrated from.
            "seen_ratio": round(status.seen_keys / record_count, 6) if record_count else None,
            "guard": guard_reason(status, record_count, self.seen_min_fraction),
        }
        if shadow.matches:
            self.logger.info(f"👁️ discogs_{data_type}_shadow: the seen purge matches the touch purge", **fields)
        else:
            self.logger.warning(f"⚠️ discogs_{data_type}_shadow: the seen purge differs from the touch purge", **fields)

    async def _seen_purge(self, cursor: Any, data_type: str, started_at_dt: datetime, record_count: int | None) -> str | None:
        """Purge the rows older than the extraction and absent from its seen list, then restart it.

        One transaction: the guards, the stale set, the graph and entity deletes by id, and
        `loader_seen.start`, so a failure anywhere leaves the rows, the list and its start time
        as they were.
        """
        await set_purge_work_mem(cursor)
        status = await read_status(cursor, data_type, started_at_dt)
        reason = guard_reason(status, record_count, self.seen_min_fraction)
        if reason is not None:
            settled = restarted_since(status.opened_at, started_at_dt) and not reopened_here(data_type, status.opened_at)
            if not status.intact and settled and status.seen_keys == 0:
                # An earlier delivery of this signal purged and restarted the list. Not a list this
                # process re-opened after a reset while the extraction ran: that one is a veto.
                self.logger.info(
                    f"✅ The {data_type} seen list was already settled for this extraction — nothing to purge",
                    data_type=data_type,
                )
                return None
            self.logger.warning(
                "⚠️ Skipping stale row purge — the seen list cannot be trusted",
                data_type=data_type,
                reason=reason,
                intact=status.intact,
                opened_at=status.opened_at.isoformat() if status.opened_at else None,
                seen_keys=status.seen_keys,
                record_count=record_count,
            )
            return reason

        await create_stale_table(cursor, data_type, started_at_dt)
        await cursor.execute(  # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
            sql.SQL("SELECT (SELECT count(*) FROM {table}), (SELECT count(*) FROM {stale})").format(
                table=sql.Identifier(data_type), stale=sql.Identifier(STALE_TABLE)
            )
        )
        counts = await cursor.fetchone()
        total_count, stale_count = (int(counts[0]), int(counts[1])) if counts else (0, 0)

        if stale_count == 0:
            self.logger.info(f"✅ No stale {data_type} rows to purge", data_type=data_type, seen_keys=status.seen_keys)
        elif not self._refuse(data_type, stale_count, total_count):
            await purge_document_graph(cursor, data_type, started_at_dt, stale_table=STALE_TABLE)
            await cursor.execute(  # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
                sql.SQL("DELETE FROM {table} AS entity USING {stale} AS stale WHERE entity.data_id = stale.data_id").format(
                    table=sql.Identifier(data_type), stale=sql.Identifier(STALE_TABLE)
                )
            )
            deleted_count = cursor.rowcount
            self.logger.info(
                f"🧹 Purged {deleted_count} stale {data_type} rows (not seen by this extraction)",
                data_type=data_type,
                deleted=deleted_count,
                seen_keys=status.seen_keys,
            )
        await start_list(cursor, data_type, started_at_dt, self.logger)
        return None

    async def start_seen_list(self, data_type: str, started_at: str) -> None:
        """Restart the type's seen list after the extraction settled without purging.

        Its own transaction. A failure is only logged: the list then stays intact for the next
        extraction, only larger, because the purge counts only keys appended since `started_at`.
        """
        if not self.seen_mode.appends or not started_at:
            return
        try:
            async with self.connection_pool.connection() as conn:
                await conn.set_autocommit(False)
                async with conn.transaction(), conn.cursor() as cursor:
                    await start_list(cursor, data_type, parse_started_at(started_at), self.logger)
        except Exception as error:
            self.logger.error("❌ Could not restart the seen list", data_type=data_type, error_type=type(error).__name__)

    async def persist_record(
        self,
        data_type: str,
        data_id: str,
        data: dict[str, Any],
        dump_version: str | None = None,
    ) -> str:
        """Persist one normalized record and return its telemetry outcome.

        `dump_version` is the producer's, already taken out of `data`; the ordering guard keys on
        it once the schema carries the column (`tableinator.record_version`).
        """
        with postgres_writes.track(data_type):
            return await self._persist_record(data_type, data_id, data, dump_version)

    async def _persist_record(self, data_type: str, data_id: str, data: dict[str, Any], dump_version: str | None) -> str:
        """Write the record in one transaction, its age visible to `tableinator.write_watch`."""
        terminal_outcome = "processed"
        # The content-hash gate, answered by the upsert itself. Both statements below read
        # the row's prior hash in a `prior` CTE — evaluated on the pre-statement snapshot,
        # so it sees the hash the upsert is about to overwrite — and return whether this
        # event's payload differs from it. A separate SELECT would be a second round trip
        # for an answer the one statement already has, and an absent `prior` row is a first
        # sight of the document, which changes everything there is to change.
        content_changed = True
        # One transaction for the document, its aliases, and its graph rows, exactly as
        # `purge_stale_rows` above and `PostgreSQLBatchWriter.process_batch` open one. The
        # pool hands out an AUTOCOMMIT connection and resets it on return, so without this
        # every statement below would commit on its own — and the document-scoped DELETE
        # would land ahead of the edge INSERTs. A failure in between would leave the entity
        # row and its NEW content hash durable with the edges gone, and the next delivery
        # of the same event would read that hash, find it unchanged, and skip the
        # re-derivation that is the only thing that would have put them back.
        async with self.connection_pool.connection() as conn:
            await conn.set_autocommit(False)
            async with conn.transaction(), conn.cursor() as cursor:
                # A record older than the type's newest completed extraction writes nothing, even
                # with no row to compare it with: the purge may have deleted that row.
                if self.version_guard and self.completion_latch is not None and dump_version is not None:
                    completed = await newest_completed_version(cursor, self.completion_latch, data_type)
                    if predates(dump_version, completed):
                        self.logger.info(
                            "⏭️ Skipped a record older than the newest completed extraction",
                            data_type=data_type,
                            data_id=data_id,
                            dump_version=dump_version,
                            completed_version=completed,
                        )
                        return SUPERSEDED

                # Native identity (ADR 0009): resolve before the upsert, on the same
                # connection and therefore inside this transaction, so the row is written
                # with the native item it maps to or not written at all.
                ref = alias_ref(data_type, data_id)
                native_ids = await resolve_aliases(conn, [ref])
                if ref not in native_ids:
                    # Every Discogs entity kind is a catalog kind, so a miss is a broken
                    # assumption rather than a retryable outage.
                    raise RuntimeError(f"resolve_aliases returned no native id for {data_type}: {data_id}")
                gm_item_id = native_ids[ref]

                sha256: str = data["sha256"]
                guarded = self.version_guard
                params: tuple[Any, ...] = (data_id, sha256, data_id, Jsonb(data))
                if data_type == "releases":
                    params = (*params, Jsonb(self.media_resolver(data)))
                params = (*params, gm_item_id, *((dump_version,) if guarded else ()))
                params = (*params, *((sha256,) if data_type == "releases" else ()), sha256)
                await cursor.execute(  # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
                    _record_upsert(data_type, versioned=guarded), params
                )
                prior_state = await cursor.fetchone()
                if prior_state is not None:
                    changed_at = 0
                    if data_type == "releases":
                        if prior_state[0] is True:
                            terminal_outcome = "media_backfilled"
                        changed_at = 1
                    content_changed = bool(prior_state[changed_at])
                    if guarded and prior_state[changed_at + 1] is True:
                        # The ordering guard refused it: a newer dump wrote this row. Nothing
                        # else is written either — not its aliases, graph rows or seen entry,
                        # which would bring back what the newer dump dropped.
                        if dump_version is None:
                            # Not a late replay: it may be the current dump's record, from a
                            # producer that stopped stamping versions. Its row was not refreshed.
                            self.logger.warning(
                                "⚠️ Refused a record with no dump_version for a row that has one: its row was not refreshed, so it is dead-lettered to keep the purge vetoed. A replay is refused again; once a versioned dump has loaded this type, discard these dead letters (docs/operations.md, Unversioned dead letters)",
                                data_type=data_type,
                                data_id=data_id,
                            )
                            return UNVERSIONED
                        self.logger.info(
                            "⏭️ Skipped a record older than the stored row",
                            data_type=data_type,
                            data_id=data_id,
                            dump_version=dump_version,
                        )
                        return SUPERSEDED

                # Identifier aliases (ADR 0011): the same attach the batch path makes, one
                # record at a time, after the upsert and on this connection, so the aliases and
                # the row they point at commit together. A record whose hash did not change is
                # attached too, because the upsert above cannot report whether its aliases exist.
                claims = alias_claims(data_type, [(data, gm_item_id, dump_version)])
                conflicts = await attach_alias_targets(conn, claims, self.logger, data_type)

                # The graph vertices and edges this document asserts, on this same connection
                # and therefore this same transaction. A document whose hash did not change
                # asserts nothing new, exactly as the enricher's own hash gate returns early
                # from `process_artist` and its three siblings.
                if content_changed:
                    await write_document_graph(cursor, data_type, [(data_id, data)])

                # The reload seen list, in this same transaction: the purge reads it to know
                # this document is still upstream (tableinator.seen_list).
                if self.seen_mode.appends:
                    await append_seen(cursor, data_type, [data_id])

                self.logger.debug(
                    "🐘 Updated record in PostgreSQL",
                    data_type=data_type[:-1],
                    data_id=data_id,
                )

        # Only after the commit: a record that rolls back is written again and would count twice.
        self.alias_tally.add(data_type, [dump_version], claims, conflicts)
        return terminal_outcome
