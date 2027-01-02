# PostgreSQL persistence boundary

`discogs-sql-loader` writes normalized Discogs catalog records to PostgreSQL. It
does not create or migrate database objects. The
[`database-schema`](https://github.com/groovemap-music/database-schema) repository
owns the executable PostgreSQL and Neo4j definitions, their compatibility contract,
and the initializer image. Deployment must apply that contract before starting this
consumer.

```mermaid
flowchart LR
    producer[discogs-ingestion] -->|groovemap.catalog-events v1| broker[(RabbitMQ)]
    broker --> loader[discogs-sql-loader]
    schema[database-schema] -->|creates and migrates| postgres[(PostgreSQL)]
    loader -->|upserts Discogs documents| postgres
    loader -.->|does not write| neo4j[(Neo4j)]
    graph_owner[discogs-graph-enricher] -->|owns Discogs graph projection| neo4j
```

## Tables this service writes

The loader accepts only the four entity names in its promoted Discogs event contract.
Each name maps directly to one public PostgreSQL table:

| Table | Key supplied by the event | Columns maintained by this service |
| --- | --- | --- |
| `artists` | Discogs artist ID | `hash`, `data_id`, `data`, `gm_item_id`, `updated_at` |
| `labels` | Discogs label ID | `hash`, `data_id`, `data`, `gm_item_id`, `updated_at` |
| `masters` | Discogs master ID | `hash`, `data_id`, `data`, `gm_item_id`, `updated_at` |
| `releases` | Discogs release ID | `hash`, `data_id`, `data`, `media`, `gm_item_id`, `updated_at` |

Each table also carries `dump_version`, declared by `database-schema` since v0.18.0 (see
[Record ordering](#record-ordering)).

`data` preserves the complete normalized event payload as JSONB, except the envelope's
`dump_version`, which is never stored in it. `hash` is the
producer-supplied SHA-256 value used to avoid rewriting an unchanged document.
`updated_at` is refreshed for every inserted or changed record. In `touch` and `shadow` mode it
is also refreshed on hash-unchanged records so terminal cleanup can distinguish rows observed
during the current extraction. In `seen` mode the batch path records those rows in a seen list
instead (see [Reload seen lists](#reload-seen-lists)). The single-record path
(`POSTGRES_BATCH_MODE=false`) still rewrites every row it receives, and appends it too.

For `releases`, `media` is the separately queryable canonical media block. The loader
uses an event's canonical block when present and derives a compatibility value from
legacy Discogs `formats` otherwise. A hash-unchanged row created before the column was
introduced receives a media-only backfill; its `hash` and `data` remain unchanged.
The media shape is owned by
[ADR 0007](https://github.com/groovemap-music/design/blob/main/docs/adr/0007-canonical-media-taxonomy.md),
while the column and index remain owned by `database-schema`.

## Graph relations and refresh coordination

On the same transaction as each entity upsert, the loader writes the vertex and edge rows
the document asserts into the schema-owned `graph` schema (`tableinator/graph_writer.py`).
Relations shared with `musicbrainz-sql-loader`, such as `graph.issued_on` and
`graph.credited_to`, carry a `source` column, and every delete this loader issues against
them is scoped to `source = 'discogs'`. After a complete extraction it also refreshes the
derived counter and path relations (`tableinator/graph_counters.py`).

Extraction signals and the derived-refresh obligation are recorded in
`public.loader_extraction_latch`, `public.loader_derived_refresh_cursor`, and
`public.loader_derived_refresh_job`. See
[the derived-refresh acknowledgement budget](derived-refresh-ack-budget.md) for the durable
handoff, and [Cross-store parity](store-parity.md) for how the graph rows are held to the
Neo4j projection. All of these relations are created and migrated by `database-schema`.

## Reload seen lists

database-schema's `reload_seen_lists` declares the `loader_seen`
schema: one unlogged, index-free list per Discogs table (`loader_seen.discogs_artists`,
`_labels`, `_masters`, `_releases`, keyed by `data_id`), the unlogged registry
`loader_seen.lists`, and the functions `start`, `intact`, `status`, `discogs_<type>_stale` and
`discogs_<type>_shadow`. The loader uses them as that contract entry specifies
(`tableinator/seen_list.py`):

- At startup it reads the catalog for every one of those objects (`to_regclass`,
  `to_regprocedure`) and runs in `touch` mode if any is missing. It never creates them.
- In `shadow` and `seen` mode, `PostgreSQLBatchWriter._process_batch` appends every id the batch
  processed (unchanged, changed, new, and backfilled), and
  `PostgreSQLRecordPersistence.persist_record` appends its one id, each in the write's own
  transaction: `INSERT INTO loader_seen.discogs_<type> (seen_key) SELECT unnest(%s::text[])`.
- The purge reads `status` and `discogs_<type>_shadow` or materializes `discogs_<type>_stale`
  into a temporary table, deletes by those ids, and empties a list only through
  `loader_seen.start`, in the purge's transaction. It reads `loader_seen.lists.opened_at` to
  leave a list alone that was already restarted after the extraction began.

The persistence contract pinned in `contracts/persistence/` predates `reload_seen_lists`. The
probe is what lets this loader run against both; pin the contract to the database-schema release
that carries it once that release exists. See [Operations](operations.md#reload-seen-lists) for
the modes and the switch.

## Native identity

`gm_item_id` is the GrooveMap catalog item the row's Discogs identifier maps to. The
Discogs `data_id` remains the primary key and the conflict target; `gm_item_id` is an
additive nullable column beside it, so a provider identifier is evidence rather than
identity ([ADR 0009](https://github.com/groovemap-music/design/blob/main/docs/adr/0009-native-identity-and-provider-aliases.md)).

The minting rule:

- The loader resolves `(discogs, <entity kind>, data_id)` through
  `common.identity.resolve_aliases`, which looks the alias up and mints a `catalog_items`
  row and a `provider_aliases` row for a miss. The entity kind is the singular table
  name: `artist`, `label`, `master`, `release`.
- Batch mode resolves the whole batch in one call, on the batch's own connection and
  inside the batch's transaction, before any write. A batch is therefore either fully
  identified or rolled back whole, and a Discogs identifier the resolve does not answer
  fails the batch rather than writing an unidentified row.
- Every upsert, batch and non-batch, writes `gm_item_id` on insert and on conflict.
- A hash-unchanged row whose `gm_item_id` is still NULL predates minting. It receives an
  identity-only backfill in the same transaction, the way a NULL `media` column is
  backfilled; its `hash` and `data` remain unchanged. An unchanged row that already
  carries a `gm_item_id` is left alone.

The table, the column, and its index remain owned by `database-schema`; the alias tables
`catalog_items` and `provider_aliases` are owned there too and read through the shared
`groovemap-runtime` implementation rather than any SQL in this repository.

## Record ordering

A record can arrive after a newer record for the same id: a dead letter replayed once the
next dump has loaded, or a redelivery. The hash gate compares content, not age, so on its own
the upsert would write the older payload over the newer row and refresh its `updated_at`.

The producer stamps each data record with `dump_version`, the dump's `YYYYMMDD` version
(optional and additive in catalog-events v1). Each entity row stores the version of the dump
that last changed it, and:

- A record older than the stored row writes nothing: not the row, its `updated_at`, its graph
  rows, its aliases or its seen-list entry. Its delivery is acknowledged with the outcome
  `superseded` and the log line `Skipped records older than the stored row` (batch) or
  `Skipped a record older than the stored row` (single record).
- A record older than the newest extraction that completed for its type writes nothing either, whether
  or not it has a row. Without this, an old dead letter for a record the newer dump dropped would come
  back as a ghost: the purge deleted the row, and its version with it. The write reads the completed
  version from `loader_extraction_latch` (the newest real `YYYYMMDD` date, not
  later than tomorrow, with the type in `signals`) in its own
  transaction, so the rule survives a restart. Its outcome is `superseded` too, with the log line
  `Skipped records older than the newest completed extraction` (batch) or `Skipped a record older
  than the newest completed extraction` (single record). A first import is never refused, because the
  type has no completed extraction yet. A record with no `dump_version` cannot be placed before or
  after an extraction, so this rule does not apply to it: with no stored row it is written.
- Both paths repeat the test in the upsert's `ON CONFLICT ... DO UPDATE ... WHERE`, so a row a
  concurrent write gave a newer version is never replaced, and the batch path writes nothing
  else for a record the upsert refused.
- Within one batch, two deliveries of one id keep the newer dump's, and between equal versions
  the later arrival, as before.
- The version is not part of the hash gate. An unchanged record writes no version, so a row
  keeps the version of its last change, and every dump since then carried the same content. A
  versionless row (written before the column or the producer field existed) is given the
  record's version once, the way a NULL `media` or `gm_item_id` is backfilled.
- Only a real `YYYYMMDD` date orders a record, compared as bytes (`COLLATE "C"`). A versionless
  row takes any record.
- A `dump_version` that is present but is not a real `YYYYMMDD` string (a number, `2026-12-01`,
  `null`, `bench`) is dead-lettered with reason `invalid_dump_version` on both paths, before
  anything is written. It cannot be ordered, so neither storing it nor refusing it quietly would be
  right, and the dead letter vetoes the type's purge like any other.
- A record with no `dump_version` at all, for a row that has one, is refused too, because it
  cannot be told from a late replay. It is not a late replay: it can be the current dump's record
  from a producer that stopped stamping versions. So its outcome is `unversioned`, not
  `superseded`, it is logged as a warning (`Refused records with no dump_version for rows that have
  one`, or `Refused a record with no dump_version ...`), and it is **dead-lettered**, not
  acknowledged: the dead letter vetoes that type's purge and, held by the broker, survives a restart.
  Replaying it is refused again, so it returns to the DLQ. Only this case is dead-lettered; a
  record merely older than the stored row is acknowledged. See
  [Unversioned dead letters](operations.md#unversioned-dead-letters) for how to tell these from real
  failures and when to discard them.
- Only ASCII digits order a record: a `dump_version` written in other Unicode digits (full-width,
  Arabic-Indic) is not a `YYYYMMDD` date and is dead-lettered as `invalid_dump_version`.

The column belongs to `database-schema`, and this service issues no DDL. This repository pins
`groovemap-database-schema` v0.19.0 and the `discogs-ingestion` v0.6.1 catalog-events contract,
which declare it, and its integration tests run against that schema with no column added by
hand. At startup the loader reads the catalog for a `text` `dump_version` on all four tables.
With the column it logs `Out-of-order guard enabled`. Against an older schema it logs `Out-of-order
guard disabled`, names no such column in any statement, and a record older than the stored row
still replaces it: apply the schema first.

## Identifier aliases

A release event carries a canonical `identifiers` block beside its `data`
([ADR 0011](https://github.com/groovemap-music/design/blob/main/docs/adr/0011-catalog-identifiers-and-manufacturing-credits.md)).
The block is persisted verbatim inside `data`, and its alias-bearing identifiers also
become `provider_aliases` rows on a release's `gm_item_id`, so a lookup by a printed
barcode or catalogue number resolves to a catalog item. When several releases print one
value, it resolves to only one of them: see [Shared identifiers](#shared-identifiers).

The minting rule:

- `common.identifiers.alias_refs_for_release` reads the block and returns one alias per
  alias-bearing identifier: `barcode` normalized to its digits, `catalog_number`
  upper-cased with whitespace collapsed, and `matrix` with its case preserved, because
  the characters stamped into the disc are the evidence. Every other identifier type is
  carried on the block and mints nothing.
- The loader calls `common.identity.attach_aliases` once per batch, on the batch's own
  connection and inside the batch's transaction after the upsert, so the aliases and the
  rows they point at commit or roll back together. Non-batch mode makes the same call per
  record on the connection that performed its upsert.
- Hash-unchanged rows attach too. The existing-rows SELECT reads the entity table and
  cannot see whether a row's aliases were ever written, and attaching is idempotent, so a
  row skipped by hash is attached rather than assumed complete.
- The block is additive within catalog-events v1. A release produced before it existed,
  or one whose block carries no alias-bearing identifier, attaches nothing and still
  loads.
- `attach_aliases` never overwrites an alias that is already present: it returns the
  native id the existing alias points at. When that id differs from the release's own, two
  items print one value; the batch counts the conflict, logs it at debug, and commits. It is
  never raised, because failing the batch would strand every other row over a duplicate
  barcode. The import's totals are logged once, when it finishes
  ([Identifier alias summary](operations.md#identifier-alias-summary)).
- A block that does not match the promoted contract is rejected by the shared validator.
  That is a producer defect, and the `ValueError` it raises is classified as a
  deterministic failure, so the batch is dead-lettered rather than retried as an outage.

### Shared identifiers

Many releases print the same barcode, catalogue number or matrix. In the January 2027 import
one batch had 316 conflicts among 931 aliases, and that is normal.

An alias holds one native id. `database-schema` declares a unique index on
`(provider, entity_kind, external_id)` for the rows that are still valid, and `attach_aliases`
inserts with `ON CONFLICT DO NOTHING`. So **the first release committed with a value keeps it**:

- Within a batch, the release that arrived first is the one offered. Between concurrent
  batches, the first to commit wins. "First" is the order of writing, not the oldest pressing or
  the best match, and a fresh database loaded from the same dump can end up with another owner.
- Later imports change nothing. The owner keeps the value, and every other release that prints
  it is counted as a conflict again in each import.
- This loader never closes or moves an alias. A release that stops printing a value, or whose row
  the stale-row purge deletes, still owns it.

For a lookup by barcode this means:

- It returns at most one catalog item: a release that printed the barcode, not necessarily the
  one the user holds. Treat it as a candidate, not as proof that no other release matches.
- The other releases are still loaded, and still resolve by their Discogs release id. Only the
  alias is missing.
- Every release keeps its whole `identifiers` block in `releases.data`, including the values
  it does not own. A reader that needs all the releases with one barcode has to search there,
  not in `provider_aliases`.

## Write and cleanup invariants

- `data_id` is the conflict key for idempotent upserts.
- Batch mode writes each entity batch in one PostgreSQL transaction and acknowledges
  its deliveries only after commit.
- Non-batch mode preserves the same hash-gated update, media-backfill, native-identity,
  and identifier-alias behavior, resolving and attaching its aliases on the connection
  that performs the upsert.
- With `dump_version` declared, neither path lets a record replace a row from a newer dump
  (see [Record ordering](#record-ordering)).
- `file_complete` drains the pending batch for its entity before acknowledgement.
- `extraction_complete` can delete rows whose `updated_at` predates the extraction,
  but only when no record for that entity was dead-lettered and the configured
  large-delete guard permits the cleanup.
- Identifiers are rendered through Psycopg's SQL identifier API and are limited to
  `artists`, `labels`, `masters`, and `releases` by the promoted contract.

See [Operations](operations.md) for runtime configuration and completion handling and
[Database resilience](database-resilience.md) for retry and delivery-settlement rules.

## Authoritative definitions

Use the owning repositories instead of copying their schemas here:

- [PostgreSQL definitions and indexes](https://github.com/groovemap-music/database-schema/blob/main/src/groovemap_schema/postgres.py)
- [Persistence compatibility contract](https://github.com/groovemap-music/database-schema/tree/main/contracts/persistence)
- [Discogs graph model and projection](https://github.com/groovemap-music/discogs-graph-enricher)
- [Deployment ordering and database operations](https://github.com/groovemap-music/deployment)

Changes to a table, column, constraint, or index begin in `database-schema`. Changes
to Neo4j nodes, relationships, or Cypher projection begin in
`discogs-graph-enricher`. This repository changes only the Discogs-to-PostgreSQL write
behavior against a promoted persistence contract.
