"""The ordering guard: a record older than the stored row must not replace it.

A record can reach the loader after a newer record for the same id: a dead letter replayed once
the next dump has loaded (docs/operations.md recommends the replay, and a dead letter can wait
across dumps), or a redelivery that lost a race. The content hash cannot tell older from newer, so
on its own the upsert writes the older payload over the newer row and stamps `updated_at = NOW()`
on it, which also makes the stale-row purge treat it as fresh.

Each entity row therefore stores the `dump_version` of the dump that last changed it, and a write
replaces the row only when the record's version is at least the stored one. A record older than
the stored row writes nothing at all: not the row, its graph edges, its aliases, its `updated_at`
or its seen-list entry, because each of those would bring back what the newer dump said or keep a
row the newer dump dropped.

- The version is the producer's `dump_version`, the dump's `YYYYMMDD` version stamped on every data
  record (groovemap.catalog-events v1, optional and additive). It is an envelope field: it changes
  every dump for a record whose content did not, so it is kept out of the record's `sha256` and out
  of the stored `data` document.
- It is never part of the hash gate. An unchanged reload writes no version, so a row keeps the
  version of the dump that last changed it. Every dump since then carried the same content, so a
  late record from any of them is a hash-unchanged no-op, and one from before it is refused. The
  one exception is a row with no version yet (written before the column or the producer field
  existed): an unchanged record with a version fills it in, once, like the media and identity
  backfills.
- Only an eight-digit `YYYYMMDD` that is a real date orders a record. It is compared as bytes
  (`COLLATE "C"`), which for that shape is dump order. A `dump_version` that is present but is not
  one (a number, `2026-12-01`, `null`, `bench`) is dead-lettered as `invalid_dump_version` before
  any write: it cannot be ordered, and guessing would either pin a row or lose a record.
- A record with no `dump_version` at all never replaces a row that has one: it was published
  before the producer stamped versions, so it cannot be told from a late replay. It is not a late
  replay though, so it gets its own outcome (`unversioned`, not `superseded`) and a warning, and it is
  dead-lettered, not acknowledged: the dead letter is what vetoes the type's purge, durably, because its
  row was not refreshed. Only this case is dead-lettered; a record merely older than the stored row is a
  normal late replay and is acknowledged. A row with no
  version takes any record, as every row did before.

- A record older than the newest extraction that completed for its type is refused as well, whether
  or not it has a row. The stored version alone cannot refuse one whose row the newer dump
  dropped: the purge deleted the row and its version with it, so the record would come back as a
  ghost until the next purge. The completed extraction is read from `loader_extraction_latch`
  (`tableinator.extraction_latch.newest_completed_version`) in the write's own transaction, so it
  survives a restart. Such a record is `superseded` like any other late replay. With no completed
  extraction (a first import) or no latch relation, only the stored row decides. A record with no
  `dump_version` cannot be placed before or after an extraction, so this rule never refuses one.

`groovemap-database-schema` owns the column (declared on the Discogs tables since v0.18.0; this
repository pins v0.19.0); this loader issues no DDL. Until the startup probe finds a `text` `dump_version` on all four entity tables, the guard is off, the
statements name no such column, and a record older than the stored row still replaces it.
"""

from __future__ import annotations

import re
from datetime import date
from typing import Any, Final

from psycopg import sql


DUMP_VERSION_KEY: Final = "dump_version"
DUMP_VERSION_COLUMN: Final = "dump_version"
DUMP_VERSION_COLUMN_TYPE: Final = "text"
ENTITY_TABLES: Final[tuple[str, ...]] = ("artists", "labels", "masters", "releases")
# The outcome a record older than the stored row is acknowledged with.
SUPERSEDED: Final = "superseded"
# The outcome a record with no `dump_version` is acknowledged with when its row has one. It wrote
# nothing, like a superseded record, but it may be a current record, so it is not a late replay.
UNVERSIONED: Final = "unversioned"
# The terminal error type of a record whose `dump_version` is present but cannot order it.
INVALID_DUMP_VERSION: Final = "invalid_dump_version"

# ASCII digits only: `\d` matches every Unicode decimal digit and `int()` accepts them, so a full-width
# year (U+FF12 U+FF10 ...) would pass as a date and, compared as bytes, sort after every real dump.
_SHAPE = re.compile(r"[0-9]{8}")


def is_dump_version(value: object) -> bool:
    """Return whether `value` is a real `YYYYMMDD` date string."""
    if not isinstance(value, str) or not _SHAPE.fullmatch(value):
        return False
    try:
        date(int(value[:4]), int(value[4:6]), int(value[6:]))
    except ValueError:
        return False
    return True


def has_invalid_dump_version(data: dict[str, Any]) -> bool:
    """Return whether `data` carries a `dump_version` that is not a real `YYYYMMDD` date string.

    An absent field is not invalid: it is an unversioned record. A present one that cannot order
    the record is a producer defect, and storing it, or refusing the record silently, would lose a
    changed record without anyone being told.
    """
    return DUMP_VERSION_KEY in data and not is_dump_version(data[DUMP_VERSION_KEY])


def take_dump_version(data: dict[str, Any]) -> str | None:
    """Remove the envelope's `dump_version` from `data` and return it when it orders a record.

    Always removed, usable or not, so the stored document never carries it. `None` when it is
    absent or not a real `YYYYMMDD` date. A present, unusable value never gets here: the handlers
    dead-letter it first (`has_invalid_dump_version`).
    """
    value = data.pop(DUMP_VERSION_KEY, None)
    return value if is_dump_version(value) else None


def is_superseded(record_version: str | None, stored_version: str | None) -> bool:
    """Return whether the stored row comes from a newer dump than the record.

    The exact complement of `accepts`, in Python, for the batch writer's pre-write read.
    """
    if stored_version is None:
        return False
    return record_version is None or record_version.encode() < stored_version.encode()


def predates(record_version: str | None, completed_version: str | None) -> bool:
    """Return whether the record comes from an older dump than the type's newest completed extraction.

    Unlike `is_superseded`, a record with no version is not refused: nothing says it is old.
    """
    if record_version is None or completed_version is None:
        return False
    return record_version.encode() < completed_version.encode()


def accepts(table: sql.Composable, incoming: str = "EXCLUDED") -> sql.Composed:
    """Return the `ON CONFLICT ... DO UPDATE` condition that lets only a same-or-newer record through."""
    stored = sql.SQL("{table}.{column}").format(table=table, column=sql.Identifier(DUMP_VERSION_COLUMN))
    record = sql.SQL("{incoming}.{column}").format(incoming=sql.SQL(incoming), column=sql.Identifier(DUMP_VERSION_COLUMN))
    return sql.SQL('({stored} IS NULL OR ({record} IS NOT NULL AND {record} >= {stored} COLLATE "C"))').format(stored=stored, record=record)


# Each entity table's declared `dump_version` type, or NULL when it has none. `to_regclass`
# resolves the unqualified name through `search_path`, exactly as the loader's own statements do.
_PROBE = sql.SQL(
    "SELECT name, pg_catalog.format_type(attribute.atttypid, attribute.atttypmod) "
    "FROM unnest(%s::text[]) AS name "
    "LEFT JOIN pg_catalog.pg_attribute AS attribute ON attribute.attrelid = pg_catalog.to_regclass(name) "
    "AND attribute.attname = %s AND attribute.attnum > 0 AND NOT attribute.attisdropped"
)


async def probe_dump_version_columns(connection_pool: Any, logger: Any) -> bool:
    """Return whether every entity table carries the `text` `dump_version` the guard keys on. Read-only.

    A miss is the expected state until database-schema declares the column, so it is a warning and
    the guard stays off. Only `text` is accepted: the guard compares versions as text, and another
    type would compare differently or reject the parameter.
    """
    try:
        async with connection_pool.connection() as conn, conn.cursor() as cursor:
            await cursor.execute(_PROBE, (list(ENTITY_TABLES), DUMP_VERSION_COLUMN))
            declared = {str(row[0]): row[1] for row in await cursor.fetchall()}
    except Exception as error:
        logger.warning("⚠️ Could not probe dump_version — out-of-order guard disabled", error_type=type(error).__name__)
        return False
    missing = sorted(table for table in ENTITY_TABLES if not declared.get(table))
    if missing:
        logger.warning(
            "⚠️ Out-of-order guard disabled — dump_version is not declared on every entity table, so a record "
            "older than the stored row still replaces it: purge rather than replay a dead letter once a newer "
            "dump has loaded. Apply database-schema v0.18.0 or later, which has the column; this service never creates it.",
            missing=missing,
        )
        return False
    wrong = {table: str(declared[table]) for table in ENTITY_TABLES if declared[table] != DUMP_VERSION_COLUMN_TYPE}
    if wrong:
        logger.error("🛑 Out-of-order guard disabled — dump_version is not text", declared=wrong)
        return False
    logger.info("🧭 Out-of-order guard enabled — a record older than the stored row writes nothing")
    return True
