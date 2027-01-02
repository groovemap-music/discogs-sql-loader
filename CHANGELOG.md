# Changelog

All notable changes to this repository will be recorded here by Commitizen from
Conventional Commits.

## Unreleased

### Release notes

A normal import no longer fills the log with `Identifier aliases already pointed at a different native id`. Many releases share a barcode, catalogue number or matrix, and the first one committed keeps the identifier, so this is expected; the January 2027 import logged it 18,520 times in about 100 minutes. The per-batch line is now at debug. Each import writes one info line instead when the releases' `extraction_complete` settles, `Identifier aliases for this import`, with the totals. An alert or search on the old warning text has to change. Which release owns an identifier is unchanged, and no setting or schema change is needed.

`alias_conflicts` in the new line is not comparable with the old per-batch figure: it also counts two releases of one batch that print the same value, which the old figure left out. The counts are kept in memory, so after a restart in the middle of an import the line covers only what was written since. `records_counted` is then lower than `records_extracted`. See [Identifier alias summary](docs/operations.md#identifier-alias-summary).

Four behaviours around old, malformed and stuck records change. There is no new setting and no schema change.

An old record can no longer bring back a row that a newer import purged. A record whose `dump_version` is older than the newest import that completed for its type is acknowledged as `superseded` and writes nothing, even when its row is gone. Before this, replaying such a dead letter created a ghost row that stayed until the next purge. The loader reads the completed import from `loader_extraction_latch`, so the rule also holds after a restart, and a first import into an empty database is not affected. One thing to know: loading an older dump on purpose into a database that has completed a newer one writes nothing, even after emptying the tables. Use a fresh database for that.

A refused `extraction_complete` or `file_complete` marker in a dead-letter queue no longer stops that type's stale-row purge. A dead-lettered record still does. The loader reads the waiting messages and puts them back, so the broker then flags them as redelivered. After upgrading, a type whose queue holds only markers purges at its next import.

A PostgreSQL write in flight for 30 s now logs `A PostgreSQL write is still in flight` at warning, once, and another line when it ends. `/health` has the new field `postgres_oldest_write_seconds`. The health status does not change because of it. See [A write that does not finish](docs/operations.md#a-write-that-does-not-finish).

A record whose `artists`, `labels`, `genres` or `styles` is present but is not a list, `null` included, or whose `sha256` is not 64 hex characters, is now dead-lettered as `invalid_shape`. Before this it was stored. A missing list is still valid. `discogs-ingestion` leaves an empty list out and never writes `null`, so none of its records are affected. A dead letter of this kind holds up its type's purge like any other, so look at the producer if one appears. Rows already stored with a wrong shape are not touched.

### Fix

- **ordering**: refuse a record older than the newest completed extraction, so a replay cannot recreate a purged row
- **purge**: leave refused terminal markers out of the dead-letter veto
- **health**: warn about a PostgreSQL write that does not finish and show its age
- **validation**: dead-letter records whose lists or content hash have the wrong shape
- **identity**: log expected identifier alias conflicts at debug and summarise them once per import

## v0.8.2 (2027-01-01)

### Release notes

Coming from before v0.8.1, follow the upgrade order in the v0.8.1 section below: upgrade `discogs-ingestion` to v0.6.0 or later first and do not roll it back afterwards, then apply `groovemap-database-schema` v0.18.0 or later (this release still pins v0.19.0) before deploying this loader. A wrong order dead-letters records that have no `dump_version`. Coming from v0.8.1, nothing more is needed.

A long outage no longer loses deliveries. `groovemap-runtime` moves from `a813144` (0.1.0) to v0.3.3 (`a7d41d0`). Before this, the retry delay overflowed at the 1025th transient failure in a row: about 17 hours of outage with one delivery in flight at the 60 s cap, and about 10 minutes with 100 in flight. The message was then left unsettled and the batch engine dropped the batch it had taken, so messages sat unacknowledged until the channel closed. Now the delay stays at the cap however long the outage lasts, and a failing pacing callback requeues the message without pacing while the engine keeps the batch and holds the key off for `backoff_max`. Cancellation still propagates.

Check the environment before deploying. `POSTGRES_HOST` and `POSTGRES_PORT` are now validated by the runtime. A port that is not an integer from 1 to 65535 fails at start-up (exit 1), where `abc` used to become 5432 silently and `99999` was passed through. A blank port still uses 5432, and surrounding spaces in the host are ignored. No schema change is needed.

### Fix

- **deps**: update urllib3 to 2.8.1, which fixes four security problems; the service's only HTTP peer is the telemetry collector set in `OTEL_EXPORTER_OTLP_ENDPOINT`
- **runtime**: require the runtime version the image installs
- **runtime**: pin groovemap-runtime v0.3.3 so a long outage no longer loses deliveries

## v0.8.1 (2026-12-27)

### Release notes

Upgrade order matters. First upgrade `discogs-ingestion` to v0.6.0 or later, and do not roll it back afterwards. From v0.6.0 it stamps every record with a `dump_version`. This loader refuses a record with no `dump_version` for a row that has one, so an older producer's records are dead-lettered (see below) and block that type's purge until they are discarded. Then apply `groovemap-database-schema` v0.18.0 or later before deploying this loader. The column first appears in v0.18.0, and this release pins v0.19.0 (`149f5d4`). The schema adds a nullable `text` `dump_version` column to `artists`, `labels`, `masters` and `releases`, with no backfill. That takes a brief `ACCESS EXCLUSIVE` lock on each table, with no rewrite.

The out-of-order guard is on once the schema has the column. A record older than the stored row no longer replaces it, on both write paths, and a release's graph edges stay with the newer row. At startup the loader checks all four tables for a `text` `dump_version`. With it the log says `Out-of-order guard enabled`. Without it the log says `Out-of-order guard disabled`, and a late older record still overwrites a newer row until the schema is applied and the loader restarted. On the first load after the upgrade, existing rows have no version. The first record of any version writes such a row. An unchanged record that carries a version fills its row's version in once, and refreshes its `updated_at`, without changing its data. The integration suite runs against the pinned schema with no column added by hand.

`dump_version` must be a string of eight ASCII digits that is a real `YYYYMMDD` date. A value that is present but is not one, such as a number, `2026-12-01`, `null` or digits from another script, is dead-lettered as `invalid_dump_version` before any write, because it cannot order the record. Before this, a full-width year could pass as a date.

A record with no `dump_version` at all, for a row that has one, writes nothing. It is now dead-lettered with the outcome `unversioned`, not acknowledged as `superseded`, and it logs a warning. Its dead letter vetoes that type's purge until someone discards it, because the record may be current and its row was not refreshed. Before this, such a record was acknowledged at info level, and the purge could then delete its row. A record that is merely older than the stored row is still acknowledged as `superseded` and blocks nothing. With the guard on, replaying a dead letter after a newer dump has loaded is safe, because an older record is acknowledged without writing. With the guard off, do not replay after the next dump's records arrive. To tell an unversioned dead letter from a real failure, and to see when discarding rather than replaying is right, read [Unversioned dead letters](docs/operations.md#unversioned-dead-letters).

### Fix

- **ordering**: dead-letter refused unversioned records, report every delivery, accept only ASCII digits
- **ordering**: repin schema v0.19.0 and producer contract v0.6.1, refuse unorderable versions

## v0.8.0 (2026-12-25)

### Release notes

A record with no `sha256`, or an empty or non-string one, is now dead-lettered with reason `missing_hash` on both the batch and the non-batch path. Before this, the empty value was stored, and the next hashless version matched it and was acked as unchanged, which froze the row. A record whose `id` is not a string is dead-lettered with reason `invalid_id`. Before this, it was held and requeued for about 25 hours, and every record of its type waited behind it. The batch sink also bisects a failed flush, so a record that fails on its own is dead-lettered only when a neighbour in the same flush wrote. Missing schema objects and privileges stay transient.

The out-of-order guard is still off in this release. A record older than the stored row still replaces it, so a dead letter replayed after a newer dump has loaded still overwrites that row, and the replay is safe only before the next dump's records arrive. The guard turns on when `groovemap-database-schema` declares a `text` `dump_version` column on all four entity tables (`artists`, `labels`, `masters`, `releases`). The startup probe checks for it and logs `Out-of-order guard enabled` when it finds the column, or a warning naming the missing tables when it does not. This loader issues no DDL. The pinned `groovemap-database-schema` 0.13.0 does not declare the column, so the guard stays off until a schema release with it is pinned.

`/health` reports `unhealthy` when a data type is stuck in a retry loop: `POSTGRES_HEALTH_RETRY_THRESHOLD` (default `3`) consecutive terminal-marker nacks or batch retries. The body's `retry_loops` names the type and both counts. A failed terminal marker no longer hot-loops. Its purge or veto failure cancels only that type's consumer, which resubscribes after `TERMINAL_RETRY_BASE_S` (5 s), doubling per consecutive failure up to `TERMINAL_RETRY_MAX_S` (300 s), and `/health` reports the type under `terminal_retry`. A marker whose purge inputs cannot be parsed is refused to the DLQ and recorded in `derived_relation_refresh_last_refused`.

Startup validates every setting before the start-up delay (`STARTUP_DELAY`, default 5 s). A misconfigured container fails at once with the same message and exit code. The start-up line reports the real consumer count. When the schema gate leaves no consumer open, the loader logs one `Not consuming` line naming the missing tables, and `/health` returns 503 with `missing_tables` in the body.

Shutdown is bounded by the new `SHUTDOWN_GRACE_S` (default `8`, valid range 2 to 600). A write still running at the deadline is cancelled and rolled back, and its deliveries stay unacked for RabbitMQ to redeliver. Docker's default `stop_grace_period` of 10 s is enough at the default `SHUTDOWN_GRACE_S`, with about 1 s of margin. If you raise `SHUTDOWN_GRACE_S`, set `stop_grace_period` to at least `SHUTDOWN_GRACE_S` + 2 s.

Payload logging changed. A rejected message logs its Python type, sorted top-level keys (at most 20, plus a count), size in bytes and `sha256`, not its body. A parse failure logs only the error class and size. The PostgreSQL retry warning adds `error_type`, `sqlstate` and the first `record_ids`.

Packaging changed: `groovemap-runtime` is pinned to `a813144` (from `c440b6f`), and the JSON parser is `meteorjson` 3.13.0, which replaces `orjson`. The `meteorjson` version is admitted through a dated `exclude-newer-package` entry in `pyproject.toml`. The runtime pin adds buckets below 1 ms (0.1, 0.25 and 0.5 ms) to `groovemap.runtime.event_loop.lag`. The metric name, unit and 5 s upper bound are unchanged, so a query whose range spans the upgrade mixes the old and new buckets, and a query that hard-codes an old `le` value must be updated. No configuration change is needed, and no schema change is needed: `groovemap-database-schema` stays at 0.13.0 (`a225c3d`), so no schema has to be deployed before this loader.

### Fix

- **test**: drive partial-registration cleanup retry test by observed retries, not wall clock
- **tableinator**: log a payload's shape, not its body
- **startup**: validate configuration before the start-up delay
- **shutdown**: bound the SIGTERM teardown below Docker's stop grace
- **startup**: log consuming only when consumers started, and name the missing tables
- **just**: give every recipe a one-line description and check it
- **health**: report unhealthy when a type is stuck in a retry loop
- **batch**: name the cause in the PostgreSQL retry warning
- **tableinator**: dead-letter a hashless record on the non-batch path too
- **batch**: dead-letter a record without a sha256 instead of freezing its row
- **batch**: dead-letter a record with a wrong-typed id instead of holding its entity
- **completion**: stop a failed terminal marker from hot-looping
- **packaging**: pin patched runtime and install exact locked wheels
- **security**: install patched JSON codec from locked hashes
- **persistence**: refuse a record older than the stored row
- **refresh**: close extraction latches a newer refresh supersedes

### Refactor

- **tableinator**: split batch hand-off, record preparation and the single-row write out of the handler
- **tableinator**: move file_complete handling and record validation into functions
- **tableinator**: split extraction_complete into purge, refresh and settle steps
- **tableinator**: move the extraction_complete branch into its own function

## v0.7.1 (2026-12-06)

### Release notes

The loader now re-opens a seen list whose registry row is gone at startup and every `SEEN_LIST_CHECK_INTERVAL` seconds (default 300), instead of waiting for the type's next `extraction_complete`. `loader_seen` is unlogged, so a PostgreSQL crash recovery, immediate shutdown, restore or major upgrade empties the registry. Before this, the reload after such a reset could never be proven intact, and `seen` mode had to skip its purge. That is what happened on lux after the 2026-11-30 PostgreSQL 19 upgrade. The re-opened list is stamped with the database's `now()`, so an extraction already running still finds it not intact: the guard is unchanged. `SEEN_LIST_CHECK_INTERVAL` must be a positive number of seconds, and any other value fails startup. No schema change is needed.

### Fix

- **seen-list**: re-open a list whose registry row a PostgreSQL reset took

## v0.7.0 (2026-12-01)

### Release notes

The image now installs its Python packages from `uv.lock`, at the locked versions and hash-verified, instead of resolving the newest releases at build time. Earlier images could differ from the tested lock (for example `pamqp` 6.0.0 where the lock pins 4.0.1). No configuration or schema change is needed.

This release publishes the image as a multi-platform index for `linux/amd64` and `linux/arm64`, so arm64 hosts pull a native image. Operators should pin the index digest, not a per-platform digest, when they reference the image. No configuration change is needed.

`groovemap-runtime` is pinned to `c440b6f` (from `89811f4`). Operators will see one change: `db.client.operation.duration`, `db.client.connection.wait_time` and `messaging.client.operation.duration`, including the messaging series this loader records itself, now have seconds-scale histogram buckets (0.1 ms to 60 s). Metric names, units and attributes are unchanged. Their percentiles from earlier releases are not meaningful, and a query whose range spans the upgrade mixes the old and new buckets. A query that hard-codes an old `le` value must be updated. Delivery, batch, PostgreSQL pool and broker behaviour is unchanged, and no configuration or schema change is needed.

`groovemap.pipeline.message.duration`, `groovemap.pipeline.batch.flush.duration` and `groovemap.derived_refresh.duration` now have seconds-scale histogram buckets too: the same 0.1 ms to 60 s, extended to 1800 s, 180 s and 7200 s respectively. Metric names, units and attributes are unchanged. The same caution about earlier percentiles, ranges that span the upgrade and hard-coded `le` values applies.

### Fix

- **shutdown**: keep the signal handler free of I/O
- **build**: keep buildx plugin when build-image isolates the docker config
- **test**: remove admission containers' anonymous volumes on exit
- **telemetry**: give pipeline and derived_refresh durations seconds-scale buckets
- **telemetry**: give messaging.client.operation.duration seconds-scale buckets

## v0.6.0 (2026-11-09)

### Release notes

The loader starts in shadow mode when `loader_seen` exists. A startup probe checks for it and falls back to touch mode otherwise, so restart the loader after the schema is applied. Shadow keeps today's touch and purge and logs the seen-list comparison at each purge. Seen mode needs operator approval after a matching shadow run. Shadow and seen need database-schema 0.13.0; on older schemas the loader runs in touch mode.

### Feat

- **purge**: record reload sightings in loader_seen lists, shadow mode first

### Fix

- **release**: keep breaking changes below 1.0 with major_version_zero

## v0.5.0 (2026-11-06)

### Release notes

Needs the database-schema release that carries `purge_vetoed`: deploy the schema first. A parked extraction_complete is now delivered within about a second instead of up to QUEUE_CHECK_INTERVAL. Purge vetoes are durable and alert on consecutive extractions, and a stalled batch reports unhealthy.

### Feat

- **purge**: alert when purges are vetoed on consecutive extractions

### Fix

- **consumers**: deliver extraction_complete parked on a cancelled consumer
- **batch**: adopt the engine's marker and write bounds
- **health**: start a held wait only for a held_timeout requeue
- **health**: keep a held record's wait across requeues
- **health**: report unhealthy when batches stop settling, isolate channels per data type
- **purge**: keep the veto across restarts and broker dead-letters

## v0.4.5 (2026-11-05)

### Operator notes

- **Behaviour change: an outage past about 25.4 hours dead-letters held records.** While PostgreSQL is
  down the loader holds each delivery and returns it to RabbitMQ. A delivery now goes back at most
  `POSTGRES_BATCH_MAX_REQUEUES` times (default 60, so 61 holds, about 25.4 hours at the 1500 s hold),
  counted from the broker's `x-acquired-count`, and is then dead-lettered instead of requeued. Records
  held past that are in the DLQ, not lost, and a dead-lettered record vetoes that run's stale-row
  purge. Restarts and channel closes spend the same count. Before this, a held record could return
  forever. Raise `POSTGRES_BATCH_MAX_REQUEUES` (at least 1) to survive a longer outage.
- **Person names.** A credit name is stripped of surrounding whitespace, control and format characters
  (for example U+200C, U+200F, U+FEFF) before it keys a Person, and a name that is only padding is
  skipped and counted. Release together with discogs-graph-enricher v0.6.1: stripping in one store
  alone splits the Person keys. `groovemap-runtime` is pinned to `0687736`.

### Fix

- **person-names**: strip padding from a credit name before it keys a Person
- **redelivery**: clear the purge veto only after the ack succeeds
- **redelivery**: keep the purge veto until the terminal signal commits
- **redelivery**: dead-letter a record that keeps failing at a stated bound

## v0.4.4 (2026-11-05)

### Operator notes

- **Batch engine fix.** `groovemap-runtime` is pinned to `ecde48b`, which stops one busy queue starving
  every other queue's periodic flush and the memory growth that followed from it. The pin also carries
  the other runtime commits since the previous pin, including PostgreSQL pool and health-probe changes.
- **Pending counts.** The batch snapshot's `pending` now includes handlers still inside `submit`, not
  only queued records, so it can read higher than before for the same load.
- **Shutdown.** `flush_all` can take up to one `POSTGRES_BATCH_FLUSH_INTERVAL` longer, because a flush
  now waits for those handlers before it reports nothing pending.
- **Lux memory cap.** Lux's 30 GiB cap stays in place until memory is proven under a real backlog.
- **Set-based `first_year`.** `database-schema` is pinned to `0f02656`, which computes genre and style
  `first_year` in one pass over releases.

### Fix

- **perf**: refuse multi-host DSNs, pin the verified address, and refuse databases that are not the benchmark's own
- **perf**: use the connected-socket guard in the poison benchmark
- **perf**: never let --statements run against a non-loopback database
- **perf**: refuse --statements on a non-loopback database and scope the profile to inserts
- **perf**: check the socket the benchmark really opened, not the DSN text
- **perf**: refuse non-loopback hosts in the benchmark and stop it on SIGTERM

### Perf

- **counters**: compute genre and style first_year in one pass over releases

## v0.4.3 (2026-11-04)

### Perf

- **postgres**: write batches set-based and in sorted lock order

## v0.4.2 (2026-11-04)

### Fix

- **tableinator**: detect lost consumers from real frames and always reattach
- **postgres**: default batch hold to 1500 s and budget it under consumer_timeout
- **postgres**: adopt shared failure classifier and bound held batch deliveries

## v0.4.1 (2026-11-04)

### Fix

- **tableinator**: dead-letter permanent PostgreSQL errors and recover cancelled consumers

## v0.4.0 (2026-10-31)

### Operator notes

- **Extraction latch.** On `extraction_complete` the loader records a `discogs` row in
  `public.loader_extraction_latch` (keyed `(loader, version)`); the counter, MEMBER_OF and degree
  refreshes run once all four entity signals have arrived. The deployment's Discogs import gate reads
  this table. Requires `groovemap-database-schema` v0.5.0 or later, which declares the latch, the
  derived-refresh cursor and job tables, and `graph.refresh_artist_member_of()` /
  `graph.refresh_vertex_degree()`. The loader never creates these objects; with the latch relation
  absent it runs degraded and logs a warning.
- **Durable derived refresh (default).** `DERIVED_REFRESH_MODE=durable` schedules the refresh in
  `public.loader_derived_refresh_job` before acknowledging the terminal signal, and a worker completes
  it outside the acknowledgement window. If the durable schema is missing or incompatible the loader
  stays up, pauses consumers, requeues terminal deliveries and reports `degraded` on the health
  endpoint. Set `DERIVED_REFRESH_MODE=inline` to roll back to commit-before-ack refresh.
- **Database connections.** Durable mode reserves 3 pool connections (refresh transaction, lease
  heartbeat, health sampler) and needs `POSTGRES_POOL_MAX_SIZE` of at least 4 (default 12).
- **Health port.** The health endpoint stays on `8002` by default; `HEALTH_PORT` now overrides it and
  the image `HEALTHCHECK` follows. An invalid value fails startup instead of falling back.
- **Exit on startup failure.** A startup that gives up (configuration error, PostgreSQL pool or AMQP
  broker unreachable) now exits with status 1 so Docker's restart policy applies.

### Feat

- **consumers**: bound database work across per-consumer qos
- **health**: read tableinator health port from HEALTH_PORT
- **graph**: derive per-track credits and track performer relations
- **refresh**: schedule derived maintenance durably before ack
- **graph**: refresh pathfinder relations on extraction latch
- **health**: surface the last extraction_complete refused for naming no extraction
- **graph**: refresh the counter and degree relations on extraction_complete
- **graph**: derive and write the graph vertex and edge rows per document

### Fix

- **runtime**: pin groovemap-runtime with the log-file fallback
- **ingestion**: share pool admission and drain Discogs callbacks (#17)
- **consumers**: retain admission until callbacks drain
- **refresh**: reserve database headroom in durable mode
- **ingestion**: drain callbacks before releasing pool budget
- **ingestion**: share write admission across SQL sinks
- **build**: install the staged runtime wheel without source overrides
- **deps**: upgrade msgpack past CVE-2026-114613
- **ingestion**: bound Discogs writers with shared admission
- **tableinator**: exit 1 when startup gives up
- **tableinator**: exit 1 when startup gives up
- **tableinator**: exit 1 when startup gives up
- **deps**: upgrade filelock to 4.2.1 past CVE-2026-112940
- **deps**: update certifi to 2026.10.19 and opentelemetry-api to 1.45.1
- **deps**: update multidict to 6.9.1 and urllib3 to 2.8.0 (#10)
- **consumers**: retain transport state after failed recovery cleanup
- **consumers**: confirm bounded cancellations and reset run state
- **refresh**: reset broker on every uncertain cancel
- **refresh**: fence recovery on confirmed broker reset
- **refresh**: pause consumers before retrying durable terminals
- **counters**: sync graphinator parity bodies
- **graph**: refuse an extraction_complete that names no extraction
- **graph**: probe for the extraction latch relation instead of creating it
- **graph**: key the derived-relation latch on the extraction and persist it
- **graph**: commit a document and its graph rows in one transaction

### Refactor

- **latch**: one declared relation, a required discriminator, a checked key

## v0.3.0 (2026-09-15)

### Feat

- **loader**: attach identifier aliases per batch and per record
- **loader**: resolve native catalog ids per batch and write gm_item_id
- **telemetry**: join the extractor's trace and span every batch flush

### Fix

- **ci**: accept commitizen's no-eligible-commits bump-preview state
- **deps**: bump python to 3.14.7-slim and dockerfile frontend to 1.27 (#1)
- **upsert**: backfill media in the non-batch path too
- **batch**: backfill media on hash-unchanged releases rows
- **media**: require all formats entries be mappings before routing structured
- **media**: preserve format qty in legacy media fallback

### Refactor

- **delivery**: adopt shared SQL runtime contracts
- **sql**: isolate batch writes from coordination
- **sql**: separate consumer lifecycle from persistence

## v0.2.0 (2026-09-04)

### Feat

- **loader**: write the canonical media column on release upsert
- **telemetry**: adopt common.telemetry and record pipeline metrics

### Fix

- **contracts**: add a local dead-letter-name adapter for the split binding
- **image**: install the otel extra in the runtime image
- **ci**: use public python libraries

## v0.1.1 (2026-08-31)

### Fix

- **ci**: accept release-boundary bump states and use Commitizen's supported files-only option

## v0.1.0 (2026-08-31)

The v0.1.0 workflow failed before publishing artifacts or images. The tag is
retained as an immutable record of that release attempt.
