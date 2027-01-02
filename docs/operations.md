# Operations

`discogs-sql-loader` reads Discogs catalog records from RabbitMQ and keeps the matching
PostgreSQL tables up to date. This page is for operators and developers who run or debug the
service. It covers the data flow, configuration, completion and restart behavior, health,
validation, troubleshooting, and telemetry.

## Data flow

```mermaid
sequenceDiagram
    participant I as discogs-ingestion
    participant R as RabbitMQ
    participant L as discogs-sql-loader
    participant P as PostgreSQL

    I->>R: catalog record
    R->>L: artists, labels, masters, or releases
    L->>L: normalize and batch
    L->>P: transactional upsert
    P-->>L: commit
    L-->>R: acknowledge delivery
    I->>R: file_complete / extraction_complete
    R->>L: terminal delivery
    L->>P: flush and guarded cleanup
    P-->>L: commit
    L->>P: one transaction: terminal signal and pending refresh job
    P-->>L: commit
    L-->>R: acknowledge terminal delivery
    L->>P: worker scans, claims, refreshes, then completes (a newer extraction fences it off)
```

The input contract is `groovemap.catalog-events` version 1. The default Discogs
exchange prefix is `groovemap-discogs`, producing one durable fanout exchange for each
supported entity: `artists`, `labels`, `masters`, and `releases`.

Normal messages require a non-empty `id` and a `sha256` of 64 hex characters. `artists`, `labels`,
`genres` and `styles` must be lists when they are present. A missing list is how the producer says
"none" and is valid; a `null`, a string, a number or an object is not, because readers of the stored
document iterate these fields. A record that breaks the shape is dead-lettered as `invalid_shape`, with
the field names (never the values) in the log line `Message has fields of the wrong shape`. The
source hash and normalized payload are
upserted into the matching PostgreSQL table:

| Table | Primary key | Stored data |
| --- | --- | --- |
| `artists` | Discogs artist ID | source hash and normalized JSONB record |
| `labels` | Discogs label ID | source hash and normalized JSONB record |
| `masters` | Discogs master ID | source hash and normalized JSONB record |
| `releases` | Discogs release ID | source hash and normalized JSONB record |

## Configuration

Set these as environment variables. Credentials support either the named variable or its `_FILE` form. Secret files are
preferred for deployed containers.

### Postgres

| Variable | Required/default | Purpose |
| --- | --- | --- |
| `POSTGRES_HOST` | required; may include a port (`host:6432`) | PostgreSQL or PgBouncer address. Surrounding spaces are ignored. A port that is not an integer from 1 to 65535 stops the service at start-up |
| `POSTGRES_PORT` | `5432` | Port when `POSTGRES_HOST` does not include one. Accepts an integer from 1 to 65535; blank uses `5432`; anything else (`abc`, `0`, `99999`) stops the service at start-up instead of falling back to `5432` |
| `POSTGRES_USERNAME` / `_FILE` | required | PostgreSQL user |
| `POSTGRES_PASSWORD` / `_FILE` | required | PostgreSQL password |
| `POSTGRES_DATABASE` | required | PostgreSQL database |
| `POSTGRES_POOL_MIN_SIZE` | `2` | Minimum open PostgreSQL connections |
| `POSTGRES_POOL_MAX_SIZE` | `12` | Maximum open PostgreSQL connections; durable refresh reserves `3` for the refresh transaction, lease heartbeat, and health sampler, and requires at least `4` total |

### RabbitMQ

| Variable | Required/default | Purpose |
| --- | --- | --- |
| `RABBITMQ_HOST` | `rabbitmq` | RabbitMQ host |
| `RABBITMQ_PORT` | `5672` | RabbitMQ AMQP port |
| `RABBITMQ_USERNAME` / `_FILE` | deployment supplied | RabbitMQ user |
| `RABBITMQ_PASSWORD` / `_FILE` | deployment supplied | RabbitMQ password |
| `DISCOGS_EXCHANGE_PREFIX` | `groovemap-discogs` | Producer-owned exchange prefix |

### Batching

| Variable | Required/default | Purpose |
| --- | --- | --- |
| `POSTGRES_BATCH_MODE` | `true` | Enable transactional batch writes |
| `POSTGRES_BATCH_SIZE` | `100` | Records that trigger a batch flush |
| `POSTGRES_BATCH_FLUSH_INTERVAL` | `5.0` seconds | Time that triggers a batch flush |
| `POSTGRES_BATCH_MAX_HOLD_S` | `1500` seconds | Longest a delivery waits in the loader, counted from when it arrived, whether queued or waiting for capacity, before it is returned to RabbitMQ with `requeue=True`. Startup rejects values where hold + 2 × (`POSTGRES_BATCH_MAX_WRITE_S` + 5 s) + flush interval + `backoff_max` (30 s) reach the 1800 s reference-deployment `consumer_timeout`, which at the defaults means a hold below 1515 s. Together with `POSTGRES_BATCH_MAX_REQUEUES` this sets the outage the loader survives: 61 holds, about 25.4 hours at 1500 s. See `docs/shared-delivery-runtime.md`. |
| `POSTGRES_BATCH_MAX_WRITE_S` | `120` seconds | Longest one batch write may run before it is cancelled and counted as a transient failure, so a frozen PostgreSQL cannot outlast the hold. Keep it above the longest legitimate write. A write that runs past it is retried at half the batch size. |
| `POSTGRES_BATCH_STALL_S` | `300` seconds | Must be positive and below `POSTGRES_BATCH_MAX_HOLD_S`; startup fails otherwise. `/health` reports `unhealthy` (the type appears under `stalled_batches`) when a data type's oldest unwritten record has waited longer than this **and** nothing of that type has been acked or rejected for as long. Only an ack or reject is progress: a record held through a PostgreSQL outage and returned to RabbitMQ keeps its wait across every requeue, so health stays `unhealthy` until a row is written. A deep queue behind slow flushes that keep settling does not trip it. Each data type consumes on its own AMQP channel, so a channel the broker closes restarts that one consumer and leaves the other three attached. Metrics: `groovemap.pipeline.batch.stalled` (1 or 0) and `groovemap.pipeline.batch.oldest_unsettled_age` (seconds) per `entity`, every 15 s, and the counter `groovemap.pipeline.batch.requeued` by `entity` and `reason` (`held_timeout`, `delivery_lost`). |
| `POSTGRES_HEALTH_RETRY_THRESHOLD` | `3` | Consecutive failures after which `/health` reports `unhealthy` for a data type: terminal-marker (`extraction_complete`) nacks, or in-process batch retries, counted per type and reset when the marker settles or a record of that type is acked or rejected. Unlike `POSTGRES_BATCH_STALL_S` it catches a loop that keeps settling, such as a marker nacked again and again. The body's `retry_loops` names each such type with its `terminal_marker_nacks` and `batch_retries`; `terminal_retry` shows the backed-off pause. Values below 1 are treated as 1. |
| `POSTGRES_BATCH_MAX_REQUEUES` | `60` | Times a held delivery goes back to RabbitMQ before it is dead-lettered instead, counted from the broker's `x-acquired-count`. Restarts and channel closes spend the same count. Must be at least 1. See `docs/shared-delivery-runtime.md`. |

### Lifecycle and health

| Variable | Required/default | Purpose |
| --- | --- | --- |
| `CONSUMER_CANCEL_DELAY` | `300` seconds | Grace period after `file_complete`; `0` disables cancellation |
| `SHUTDOWN_GRACE_S` | `8` seconds | Total time the teardown after SIGTERM may take, from 2 to 600. Other values fail at start. See [Stopping the loader](#stopping-the-loader). |
| `QUEUE_CHECK_INTERVAL` | `3600` seconds | Poll interval after all queues become idle |
| `STUCK_CHECK_INTERVAL` | `30` seconds | Consumer recovery check interval. A consumer must be missing on two consecutive checks before the connection is rebuilt |
| `STARTUP_IDLE_TIMEOUT` | `30` seconds | Delay before entering quiet idle mode |
| `IDLE_LOG_INTERVAL` | `300` seconds | Idle progress-log interval |
| `HEALTH_PORT` | `8002` | Health server port; `8002` is the role port, the one fixed health port shared by every SQL loader. An invalid value (non-numeric or outside `1`-`65535`) fails startup with a configuration error instead of falling back |
| `STARTUP_DELAY` | `5` seconds | Delay before dependency initialization |
| `PURGE_MAX_DELETE_FRACTION` | `0.90` | Refuse cleanup at or above this fraction |
| `TERMINAL_RETRY_BASE_S` | `5` seconds | First wait before a type whose `extraction_complete` failed to purge or refresh is resubscribed; it doubles per consecutive failure |
| `TERMINAL_RETRY_MAX_S` | `300` seconds | Longest such wait |

### Reload seen lists

| Variable | Required/default | Purpose |
| --- | --- | --- |
| `SEEN_LIST_MODE` | `shadow` | `touch`, `shadow`, or `seen`; see [Reload seen lists](#reload-seen-lists). Without database-schema's `loader_seen` schema the loader runs `touch` whatever this says. An unknown value fails startup |
| `SEEN_MIN_FRACTION` | `0.95` | `seen` mode skips the purge when the list holds fewer distinct ids than this share of the extractor's `record_counts` for the type. Must lie in (0, 1]; calibrate it from the `seen_ratio` the shadow reload logs |
| `SEEN_LIST_CHECK_INTERVAL` | `300` | Seconds between the loader's checks for a list whose registry row is gone; see [Reload seen lists](#reload-seen-lists). Must be positive |

### Logging

| Variable | Required/default | Purpose |
| --- | --- | --- |
| `LOG_LEVEL` | `INFO` | Log verbosity; an unrecognized value falls back to `INFO` |
| `ENVIRONMENT` | `development` | Value of the `environment` field on every log entry; does not change verbosity |
| `LOG_FILE` | `/logs/discogs-sql-loader.log` | Overrides the log file path; an empty value disables the file sink. If the file cannot be opened (for example `/logs` is absent outside a container), the service logs one warning and continues on the console only |
| `LOG_FILE_MAX_BYTES` | `104857600` (100 MiB) | Size that rolls the `/logs/discogs-sql-loader.log` file sink over; a non-numeric or non-positive override falls back to the default |
| `LOG_FILE_BACKUP_COUNT` | `5` | Rotated backups of that file sink retained; a non-numeric or non-positive override falls back to the default |

### Derived refresh

| Variable | Required/default | Purpose |
| --- | --- | --- |
| `DERIVED_REFRESH_MODE` | `durable` | `inline` explicitly rolls back to commit-before-ack refresh; do not use for a full dump unless the [ack-budget report](derived-refresh-ack-budget.md) certifies it |

### Telemetry export

| Variable | Required/default | Purpose |
| --- | --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset (telemetry disabled) | Collector base URL, e.g. `http://otel-collector:4318`; shared by metrics and traces |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | falls back to the endpoint above | Metrics-only collector override |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | falls back to the endpoint above | Traces-only collector override |
| `OTEL_METRICS_EXPORTER` | `otlp` | `none` forces metrics export off |
| `OTEL_TRACES_EXPORTER` | `otlp` | `none` forces span export off, leaving metrics untouched |
| `OTEL_TRACES_SAMPLER` | `parentbased_traceidratio` | Sampler name |
| `OTEL_TRACES_SAMPLER_ARG` | `1.0` | Sampling ratio; production turns it down |
| `OTEL_METRIC_EXPORT_INTERVAL` | SDK default | Push interval, in milliseconds |
| `OTEL_SERVICE_NAME` | `tableinator` | Overrides the `service.name` resource attribute |
| `OTEL_RESOURCE_ATTRIBUTES` | empty | Extra resource attributes, e.g. `service.namespace=groovemap,deployment.environment.name=dev` |

## Completion and restart behavior

A `file_complete` delivery is not acknowledged until the batch for that entity has
flushed successfully. The service then marks the entity complete and, after
`CONSUMER_CANCEL_DELAY`, cancels that consumer. When all consumers are complete, the
RabbitMQ connection can close; `QUEUE_CHECK_INTERVAL` controls when the service checks
for new work and reconnects. Only that all-complete state may stay disconnected: a loader
with incomplete files keeps its consumers attached even when every queue is empty.

aio-pika re-subscribes consumers by itself after a broker cancel, an acknowledgement timeout
or a closed channel. Every `STUCK_CHECK_INTERVAL` the service also compares its consumer tags
with the delivery channel's own consumer table, and rebuilds the connection only if a tag
stays missing on two consecutive checks. Consumers cancelled on purpose are not watched. It
does not read `consumer_count` from `declare_queue(passive=True)` on that channel, because
aio-pika's `RobustChannel` answers from a cache for a queue it already knows.

An `extraction_complete` delivery flushes all pending data before guarded stale-row
cleanup. Cleanup is skipped when a record for that entity is in its dead-letter queue or
when the deletion would meet or exceed `PURGE_MAX_DELETE_FRACTION` of a non-empty table.

A marker whose purge inputs cannot be parsed (a `started_at` that is not an ISO 8601 string, a
`record_counts` that is not an object, or a count for the type that is not a non-negative
integer) is refused to the type's DLQ and recorded in `derived_relation_refresh_last_refused`,
because every redelivery would fail the same way. A missing `started_at` still only skips the
purge. Any other failure of the purge, of recording its veto, or of the inline derived-relation
refresh cancels that one type's consumer, waits for the broker's cancel-ok, and only then
requeues the marker. The type resubscribes after `TERMINAL_RETRY_BASE_S`, doubling per
consecutive failure up to `TERMINAL_RETRY_MAX_S`; the other types keep consuming. A nack does not
spend `x-delivery-limit`, so without the pause the marker would come straight back and fail again,
thousands of times a second, forever.

The veto reads three sources, so it survives a restart and covers dead letters the broker made
itself: this run's rejections in memory, the depth of the entity's `.dlq` on the broker, and
`loader_extraction_latch.purge_vetoed` for this extraction. If the broker cannot be read, the
purge is skipped. A refused terminal marker in the `.dlq` is not a record and left no row unrefreshed,
so it does not count. To tell, the loader fetches the waiting messages unacknowledged up to the first
record and puts them all back; the queue is unchanged, except that the messages are then flagged as
redelivered. When only markers wait, it logs `Only refused terminal markers are in the dead-letter
queue` and purges. A body it cannot parse, more than 200 waiting messages, or a message some other
client holds counts as a record. Every veto is written to `purge_vetoed`, one array per extraction.

**A dead letter keeps vetoing until someone deals with it.** Stale rows for that entity stay until
the DLQ is empty. Deal with it only after that run's `extraction_complete` has settled: the DLQ is
what holds the veto across a restart until the signal records it on the latch, so clearing it earlier,
with a restart in between, loses the veto. Look at what is there first, then do one of these:

- Replay the records once the cause is fixed, so their rows refresh. **Check the startup log first.**
  With `Out-of-order guard enabled` (the normal state, with `groovemap-database-schema` v0.18.0 or
  later applied), a record older than its stored row is acknowledged without writing anything
  (outcome `superseded`), so a late replay cannot overwrite a newer row. A record older than the
  type's newest completed extraction is acknowledged the same way even when its row is gone, so a late
  replay cannot bring back a row that extraction purged. While it says
  `Out-of-order guard disabled`, the schema has no `dump_version` column: apply it and restart
  before replaying, because a replay after the next dump's records arrive would write last month's
  record over this month's row and refresh its `updated_at`, so the purge keeps it too. See
  [Record ordering](database-schema.md#record-ordering). No GrooveMap tool does the replay. Use
  a shovel from the `.dlq` to the entity's live queue, or the RabbitMQ management UI's move-messages
  action on the `.dlq`. Both need the `rabbitmq_shovel` plugin, and the UI action also needs
  `rabbitmq_shovel_management`; the deployment does not enable them, so enable them first.
- Purge the DLQ from the operations console (`POST /admin/api/dlq/purge/{queue}`) if the records are
  not wanted. Their rows then stay stale until the next extraction, which refreshes every record
  still in the dump.

The next extraction then purges normally.

### Unversioned dead letters

A record with no `dump_version` at all, for a row that has one, is refused (outcome `unversioned`,
warning `Refused ... with no dump_version for rows that have one`) and **dead-lettered**. It may be
the current dump's record, so its row was not refreshed and the purge would delete it. It means the
producer stopped stamping versions (a rollback, or two producer builds running at once). The dead
letter is what holds the veto, because the broker keeps it across a restart, so there is no window
between the refusal and the extraction's `extraction_complete` in which the veto can be lost.

Only this case is dead-lettered. A record that is merely older than the stored row (outcome
`superseded`, a normal late replay) is acknowledged and never blocks a purge. A `dump_version` that is
present but is not an ASCII `YYYYMMDD` date (Unicode digits included) is dead-lettered as
`invalid_dump_version`, as before.

**Telling them apart from real failures.** The refusal logs the warning above for each record, and its
delivery outcome is `unversioned`, not `failed`, on `groovemap.pipeline.messages`. Check the `.dlq`
messages: an unversioned dead letter's body has no `dump_version` key. A dead letter from a real failure
is a record that PostgreSQL rejected (the log says `Record dead-lettered after a PostgreSQL failure of its
own`) or one with an invalid `dump_version` (`invalid_dump_version`). The broker marks all of them
`rejected`, so the body and the loader's log are what tell them apart.

**What to do with them.** Do not replay them: the stored row is still newer, so the loader refuses the
record again and it returns to the DLQ, which keeps the purge vetoed. This is the one case where
discarding is right. Fix the producer, run an extraction that stamps versions, wait for that run's
`extraction_complete` to settle, then purge the `.dlq` (operations console `POST
/admin/api/dlq/purge/{queue}`) once nothing in it is a real failure. Replay the real failures first
(see above). Everywhere else the advice stays replay, never purge. The next extraction then purges
normally.

**The DLQ is capped at 50,000 messages with drop-head.** A whole unversioned dump pushes the oldest
dead letters out, so real failures dead-lettered earlier in the same run can be discarded before anyone
reads them, and they cannot be replayed. The veto still holds, because the queue is never empty. Read
the `.dlq` for real failures before a long unversioned run fills it, and fix the producer first.

If the DLQ's depth cannot be read, the purge is skipped and vetoed.

**`Stale-row purge vetoed on consecutive extractions`.** The gauge
`groovemap.pipeline.purge.consecutive_vetoes` counts the extractions in a row that vetoed an
entity's purge, from `purge_vetoed`, so it survives restarts and is read again at startup. From 2 the
loader logs this line at error level on every signal. It means a dead letter has stayed for two dumps,
or a record is rejected in every dump, and stale rows for that entity are not clearing. The veto is
right to hold: it protects live rows. Read the entity's `.dlq` and find why the records fail. Fix the
cause and replay them, or clear the DLQ if they are not wanted, as above. The next extraction then
purges and the gauge returns to 0. A single veto followed by a clean purge does not reach the threshold.
Until the Grafana rule lands, this error line is the alert, and nothing pages:
watch for it after each extraction.

This loader requires the `purge_vetoed` column. Ship the `database-schema` release carrying it
first. In the wrong order nothing is lost: the startup probe declines the latch and the service
reports degraded until the schema arrives. The derived-relation refresh and the record on the latch
stop meanwhile, and the veto still reads this run's rejections and the DLQ.

### Reload seen lists

A reload used to prove that a hash-unchanged row was still upstream by rewriting it
(`UPDATE ... SET updated_at = NOW()`), only so the purge would not delete it: about 230 µs and
7.8 KB of WAL per release, and one dead tuple each. database-schema's `reload_seen_lists`
(the `loader_seen` schema) records the same fact in a narrow, unlogged list per Discogs table
instead. Every id a batch or a single-record write processes is appended to it in the write's
own transaction, and the purge deletes a row only when it is older than the extraction **and**
absent from the list. See [the persistence boundary](database-schema.md#reload-seen-lists) for
what the loader reads and writes.

| Mode | Unchanged rows | Appends | Purge |
| --- | --- | --- | --- |
| `touch` | rewritten | no | `updated_at < started_at`, as before |
| `shadow` | rewritten | yes | the same `updated_at` purge, after logging `loader_seen.discogs_<type>_shadow` |
| `seen` | not written | yes | `loader_seen.discogs_<type>_stale`, behind the guards below |

At startup the loader probes for every `loader_seen` object it uses. If any is missing it logs
`The reload seen lists are not declared — running in touch mode` and runs `touch`, so it can be
deployed before the schema. The probe runs once: after applying the schema, restart the loader.
`/health` reports the mode it is running in as `seen_list_mode`.

**Shadow reload.** With the schema deployed the default mode is `shadow`. At each type's purge
the loader logs `discogs_<type>_shadow: the seen purge matches the touch purge` at info, or
`... differs from the touch purge` at warning, with `intact`, `total_rows`, `touch_purge`,
`seen_purge`, `refreshed_not_seen`, `seen_not_refreshed`, samples of each difference,
`seen_keys`, `record_count`, `seen_ratio`, `opened_at` (when the list was last started, null when
its registry row is gone), and `guard` (why `seen` mode would skip this purge,
or null). The comparison never deletes anything, and a failure in it is logged and does not stop
the touch purge. The first extraction that began before the schema was applied reports
`intact: false`: it proves nothing, so the shadow reload is the next full one.

**Switching to `seen` needs operator approval** after one full shadow reload whose four types
each logged `intact: true`, `refreshed_not_seen: 0` and `touch_purge` equal to `seen_purge`, or
with every difference explained. Any `refreshed_not_seen` is a write path that does not append,
and after the switch it would delete live rows: it blocks the switch. Set `SEEN_LIST_MODE=seen`
between extractions and restart.

**What `seen` mode skips.** In one transaction, with `work_mem` raised to 256 MB, the purge
reads `loader_seen.status`. It skips the purge when the list is not intact (crash recovery
emptied it, or it was started after the extraction began), when the signal has no
`record_counts` for the type, or when the list holds fewer than `SEEN_MIN_FRACTION` of them. It
logs `Skipping stale row purge — the seen list cannot be trusted` with the reason, and records
the skip in `purge_vetoed` like a dead-letter veto, so the consecutive-veto alert counts it.
Otherwise it builds the stale set once, keeps `PURGE_MAX_DELETE_FRACTION`, and deletes the graph
rows and then the entity rows by those ids. A crash therefore leaves one month of stale rows in
place and never deletes a live one.

**Restarting the list.** When an extraction settles for a type (purged, refused by the cap,
vetoed, or skipped by a guard), the loader calls `loader_seen.start` for that type's list, in the
purge's own transaction when it purges. A list already restarted since the extraction began is
left alone, so a redelivered `extraction_complete` neither purges again nor empties the next
extraction's list.

**Re-opening a list PostgreSQL reset.** The lists and `loader_seen.lists` are unlogged, so crash
recovery, an immediate shutdown, a restore or a botched major upgrade empties them together, and
a list with no registry row is never intact. At startup and every `SEEN_LIST_CHECK_INTERVAL`
seconds the loader looks for a Discogs list with no registry row and calls `loader_seen.start`
for it, logging `Re-opened a seen list that had lost its registry row` at warning with its new
`opened_at`. That stamp is the database's `now()`, so an extraction already running still finds
the list not intact and still refuses, while every extraction that begins more than the
15-minute clock margin later finds it intact. Before this, only the type's next
`extraction_complete` re-opened the list. The reference deployment's December 2026 reload lost its proof that way: the
2026-11-30 PostgreSQL 19 upgrade incident reset the registry, the MusicBrainz loader re-opened
its lists at its next completion on 2026-12-01, and the Discogs lists stayed unregistered until
the 2026-12-02 extraction, which had begun at 04:30Z, had finished.

**Rolling back** is `SEEN_LIST_MODE=touch` (or `shadow`) and a restart. The first purge after
switching back must follow a reload that ran with the touch on. A purge right after a reload that
ran in `seen` mode would see every unchanged row as stale, and only `PURGE_MAX_DELETE_FRACTION`
would stand between it and the table.

Completion state is in memory. On process restart, the producer may resume and skip
files completed earlier. The delete guard is therefore part of the restart-safety
contract.

### Stopping the loader

On SIGTERM the loader cancels its consumers first, so RabbitMQ stops delivering messages it
cannot settle, then makes one flush attempt per data type, then closes RabbitMQ and the
PostgreSQL pool, then flushes telemetry. **One deadline, `SHUTDOWN_GRACE_S` (8 s by default),
bounds all of it, counted from the moment the signal arrives.** Each step gets only what is left
of it, and a step that does not finish is cancelled or abandoned and logged. The last 1.5 s are
kept for the telemetry flush, whose three calls share it, and the flush gets the budget minus 2 s
kept for the closes. A test with every step stuck pins the total at under `SHUTDOWN_GRACE_S` + 1 s.
Before this bound a failing write was retried with backoff (1 + 2 + 4 + 8 + 16 = 31 s), longer
than Docker's 10 s stop grace, so the container was SIGKILLed mid-flush.

Work that does not finish in time is never acked. A write still running at the deadline is
cancelled and its transaction rolls back, so a batch is written whole or not at all. Its messages
stay unacked and RabbitMQ redelivers them when the connection closes, or when the process exits
if the close was skipped. If the same batch was in fact committed just before the cancel landed,
the redelivery is harmless: every write is `INSERT ... ON CONFLICT (data_id) DO UPDATE`, guarded
by the record's hash and dump version, and the derived graph rows are `ON CONFLICT DO NOTHING`,
so a second write of a record changes nothing.

**Stop grace the loader needs:** `SHUTDOWN_GRACE_S` plus about 1 s for interpreter exit, so 9 s
at the default. Docker's default `stop_grace_period` of 10 s is enough for the default, with
about 1 s of margin. If you raise `SHUTDOWN_GRACE_S`, set `stop_grace_period` to at least
`SHUTDOWN_GRACE_S` + 2 s. A higher value gives a slow but healthy flush longer to finish; a
lower one leaves more messages to redeliver.

## Health and logs

The health server listens on port `8002`, the role port (the fixed health port shared by every
SQL loader), unless `HEALTH_PORT` overrides it. The image `HEALTHCHECK` follows the override.

The JSON at `/health`:

- identifies the service as `discogs-sql-loader`;
- reports `starting`, `healthy`, or `unhealthy`;
- lists the current task, per-entity counts, active consumers, and completed files;
- reports `postgres_oldest_write_seconds`, the age of the longest PostgreSQL write in flight, `0.0` when
  there is none (see [A write that does not finish](#a-write-that-does-not-finish));
- reports `seen_list_mode`, the [reload seen-list mode](#reload-seen-lists) the startup probe allowed.

Container logs go through the shared structured-logging runtime under the same service name,
to the console and to `/logs/discogs-sql-loader.log` (override with `LOG_FILE`; running locally without `/logs`
falls back to console-only logging). That file is a size-capped `RotatingFileHandler` bounded by
`LOG_FILE_MAX_BYTES` / `LOG_FILE_BACKUP_COUNT` (see [Logging](#logging)).

### A write that does not finish

A frozen PostgreSQL raises no error: the write only waits. Once a write has been in flight for 30 s the
loader logs `A PostgreSQL write is still in flight` at warning, once per write, with `data_type` and
`write_age_seconds`, and `The overdue PostgreSQL write has ended` when it finishes or fails.
`postgres_oldest_write_seconds` shows the same age at any time.

The age alone does not change the health status, because a write waiting for a lock on a healthy server
looks the same. In batch mode `POSTGRES_BATCH_MAX_WRITE_S` (120 s) cancels the write and it is retried, so
the age starts again from 0, and `/health` turns `unhealthy` at `POSTGRES_BATCH_STALL_S` (300 s) or at
`POSTGRES_HEALTH_RETRY_THRESHOLD` failures in a row. With `POSTGRES_BATCH_MODE=false` nothing ends the
write, and neither bound applies to it: the warning and the age are the only signs. Record writes and the terminal
marker's own bookkeeping are counted; the stale-row purge and the derived refresh are not, because they
run for minutes by design.

### Identifier alias summary

When the releases' `extraction_complete` settles, the loader writes one info line, `Identifier
aliases for this import`. The other types carry no identifiers and write none. Its fields:

| Field | Meaning |
|---|---|
| `version` | The dump version the marker names. Records are counted per `dump_version`; a record without one counts toward the import that finishes next. |
| `aliases` | Barcodes, catalogue numbers and matrix values the releases carried, counted once per release. |
| `alias_conflicts` | How many of those another release already owned. |
| `records_counted` | Release records this process committed for the import. |
| `records_extracted` | The producer's own count from the marker's `record_counts`, or null when it sends none. |

Conflicts are normal: many releases share a value and the first one keeps it
([Shared identifiers](database-schema.md#shared-identifiers)). A third of one batch was in
conflict in the January 2027 import. There is no warning for a high share, because no whole-import
totals exist yet to set a limit from. The per-batch counts are at debug (`Attached identifier
aliases`).

**After a restart in the middle of an import** the counts start again from zero, because they are
only in memory. The line then covers the records committed since the restart, and
`records_counted` is lower than `records_extracted`. Do not compare such a line with a whole import.
`records_counted` is also lower when records were dead-lettered or skipped as older than their
stored row, and it can be a little higher when RabbitMQ redelivers a record that was already
committed. The aliases themselves are in PostgreSQL and lose nothing.

The line is written after the marker is acknowledged, so a marker that is retried does not repeat
it, and a marker refused to the DLQ writes none.

### Durable derived refresh

With durable refresh enabled, the payload also has a `durable_derived_refresh` object with:

- current and latest completed versions;
- phase and duration;
- pending age and attempts;
- retry due time and lease expiry;
- the sanitized last failure and the superseded count.

The health status becomes `unhealthy` when any of these holds:

- the schema for the refresh jobs is missing;
- pending or `waiting_for_signals` work is stale (older than 24 hours, which allows the four
  queues to drain);
- a retry is scheduled;
- a worker lease has expired.

How the worker behaves:

- It scans on its own, independently of RabbitMQ deliveries.
- A run can be *fenced*: just before committing, it checks that its extraction is still the
  newest and that it still holds its lease. If either is false, the run rolls back instead of
  committing, so a stale refresh never overwrites newer data.
- Acknowledging a terminal signal means the refresh job is durable in the database. It does
  not mean the refresh has finished.
- A committed refresh also stamps `refreshed_at` on every older open latch of this loader, so a
  superseded or never-claimed extraction does not read as stuck open. Startup does the same
  behind the newest extraction if that one is already refreshed, and so does a late signal for
  an older dump. The newest extraction is never closed this way. Each close logs
  `Closed superseded extraction latches`, except a late signal's, which reports `closed` on its
  commit log line. In `DERIVED_REFRESH_MODE=inline` only the refresh itself closes them.

## Validation

Install the dependencies first, then run the checks:

```bash
just setup
just check
```

The check is local and credential-free after dependencies are installed. It covers the
restored shutdown-delivery, terminal file-completion, batch-performance, drain, and
transient-failure regressions without contacting PostgreSQL or RabbitMQ.

For container validation, run `just image`; this builds `discogs-sql-loader:local`,
checks the installed module, and verifies the non-root runtime identity. The full stack
belongs to the separate `deployment` repository.

## Troubleshooting

- `starting` persists: verify all required PostgreSQL variables and reachability.
- `unhealthy` with no consumers: inspect RabbitMQ connectivity and stuck-state logs.
- `Consumers are gone from the delivery channel`: a consumer did not come back after a broker
  cancel or channel close, so the service is rebuilding its connection. Its unacknowledged
  deliveries return to the queue. Repeated lines mean the recovery is failing; read the
  RabbitMQ log for the cause.
- Terminal delivery is requeued: the pending batch did not commit; inspect PostgreSQL
  availability before retrying.
- `terminal_retry` lists a type, and `/health` is `unhealthy`: that type's `extraction_complete`
  failed at `stage` (`purge` or `refresh`) with `error_type`, `attempts` times in a row. Its
  consumer is paused and resubscribes at `retry_at`. Read the PostgreSQL side of the logged
  failure; the entry clears when the marker settles.
- `Refusing an extraction_complete that cannot be parsed`: the producer published a marker the
  purge cannot read. It is in the type's DLQ, and `derived_relation_refresh_last_refused.reason`
  says which field. It does not hold up that type's next purge: fix the producer, then clear it.
- `A PostgreSQL write is still in flight`: see [A write that does not
  finish](#a-write-that-does-not-finish). Check whether PostgreSQL answers at all, then
  `pg_stat_activity` for what the write waits for.
- A deliberate load of an older dump writes nothing (`Skipped records older than the newest completed
  extraction`), even into emptied tables: the newer extraction is still recorded in
  `loader_extraction_latch`. To start over from an older dump, use a fresh database.
- Durable terminal delivery is requeued: consumers are paused first, so the queued
  message cannot hot-loop. A nack does not spend `x-delivery-limit`, so nothing else would stop
  it. Inspect the schema probe,
  legacy-latch reconciliation (at startup, extraction latch rows written before durable refresh
  get a generation, and rows with all four signals that are not yet refreshed become refresh
  jobs; rows older than the current version are skipped), and signal-commit logs. Recovery probes the failed
  signal without another broker delivery and resubscribes after its commit succeeds.
  Never force an ack while the job relation is unavailable.
- `durable_derived_refresh.status=degraded`: inspect `phase`, `retry_due`,
  `lease_expiry`, and `last_sanitized_failure`; the scanner retries without a new
  broker message. A versionless/invalid terminal delivery is refused to the DLQ and
  recorded in `derived_relation_refresh_last_refused`.
- Cleanup was refused: confirm whether the producer resumed an existing extraction or
  whether the source dump unexpectedly shrank before changing the safety threshold.

## Telemetry

`setup_telemetry("tableinator")` runs immediately after `setup_logging` and installs both a
`MeterProvider` and a `TracerProvider`; `start_event_loop_monitor()` runs on the next line, from
the service's own running loop. `shutdown_telemetry()` runs during graceful shutdown so the
final export of both signals lands and the monitor is cancelled. With
`OTEL_EXPORTER_OTLP_ENDPOINT` unset (the default), both providers are no-ops and the service
behaves exactly as it does without the `otel` extra. The two signals are independent: either
exporter can be set to `none` without affecting the other.

The service pushes application metrics over OTLP to the deployment-owned collector; the
collector remote-writes them to VictoriaMetrics. This service does not expose a Prometheus
scrape endpoint for OpenTelemetry metrics, and the health server's `/health` route is
unaffected. The collector, VictoriaMetrics, Grafana data source, and retention settings belong
to [deployment observability](https://github.com/groovemap-music/deployment/blob/main/docs/observability.md).

Instruments recorded from the per-message handler and the batch processor:

| Metric | Attributes |
| --- | --- |
| `groovemap.pipeline.messages` | `source=discogs`, `entity`, `outcome=processed\|skipped\|media_backfilled\|superseded\|failed` |
| `groovemap.pipeline.message.duration` | `source`, `entity` |
| `groovemap.pipeline.batch.size` | `store=postgresql`, `entity` |
| `groovemap.pipeline.batch.flush.duration` | `store=postgresql`, `entity`, `outcome=success\|failed` |
| `groovemap.pipeline.consumers.active` | `source=discogs` |
| `groovemap.derived_refresh.jobs` / `.duration` | `loader=discogs`, `outcome=completed\|retry\|fenced` |
| `groovemap.derived_refresh.pending.age` / `.attempts` / `.superseded` | `loader=discogs`, `phase` |

`messaging.client.consumed.messages` and `messaging.client.operation.duration` are recorded
locally with the same names and attributes the shared `groovemap-runtime` wrappers would emit,
because this service consumes via `queue.consume(handler)` directly rather than through
`common.process_message_with_retry`. `db.client.operation.duration` and
`groovemap.pipeline.reconnects` are emitted for free by `AsyncPostgreSQLPool` and
`AsyncResilientRabbitMQ`, which every database and broker call in this service already goes
through.

`db.client.operation.duration`, `db.client.connection.wait_time`, and
`messaging.client.operation.duration` use the runtime's seconds-scale bucket boundaries
(`common.runtime_metrics.SECONDS_DURATION_BUCKETS`, 0.1 ms to 60 s). The locally recorded
messaging histogram declares the same boundaries. Metric names, units, and attributes are
unchanged, but a percentile whose time range spans the upgrade mixes the old and new `le`
sets and should not be trusted.

The loader's own duration histograms start with the same boundaries and add the ones below
where the duration can exceed 60 s. The same caution applies to a range that spans the change.

| Metric | Boundaries above 60 s, in seconds | Why |
| --- | --- | --- |
| `groovemap.pipeline.message.duration` | 120, 300, 600, 900, 1500, 1800 | includes the time a batch holds the delivery (`POSTGRES_BATCH_MAX_HOLD_S`), within the 1800 s `consumer_timeout` |
| `groovemap.pipeline.batch.flush.duration` | 120, 180 | one write attempt, bounded by `POSTGRES_BATCH_MAX_WRITE_S`, plus settlement |
| `groovemap.derived_refresh.duration` | 120, 180, 300, 600, 900, 1800, 3600, 7200 | see the [ack-budget report](derived-refresh-ack-budget.md) |

`messaging.client.operation.duration` stops at 60 s, as the runtime's series does, so a held
delivery lands in its `+Inf` bucket; use `groovemap.pipeline.message.duration` for long holds.
`groovemap.pipeline.batch.size`, `groovemap.derived_refresh.pending.age`, `.attempts`, and
`.superseded` use the OpenTelemetry default boundaries.

Process-scoped runtime metrics (`process.cpu.time`, `process.cpu.utilization`,
`process.memory.usage`, `process.memory.virtual`, `process.thread.count`,
`process.open_file_descriptor.count`, `process.context_switches`, and
`cpython.gc.collections`) are installed by `setup_telemetry` itself. No `system.*` host metric
is collected; node-exporter owns the host. `groovemap.runtime.event_loop.lag` is a seconds
histogram sampled once per second by `start_event_loop_monitor()`, recording how long the loop
could not run a ready callback.

### Spans

| Span | Kind | Attributes | Opened by |
| --- | --- | --- | --- |
| `process {entity}` | `CONSUMER` | `messaging.system=rabbitmq`, `messaging.destination.name`, `messaging.operation.name=process` | `on_data_message`, per delivery |
| `flush postgresql {entity}` | `INTERNAL` | `db.system.name=postgresql`, `groovemap.entity`, `outcome=success\|failed` | the batch processor, per batch write |
| `{operation} postgresql` | `CLIENT` | `db.system.name`, `db.operation.name` | `AsyncPostgreSQLPool`, nested in whichever span above is open |

The consumer span is a child of the trace context the producer injected into the AMQP message
headers, so extraction, publication, and the PostgreSQL write of one record share a trace id.
Headers with no readable context — absent, or a malformed `traceparent` — start a new trace
instead of failing the delivery. tableinator consumes via `queue.consume(handler)` and so never
reaches `common.process_message_with_retry`; the span is opened locally from the runtime's
`get_tracer` and `extract_context`, with the same name, kind, and attribute keys that wrapper
would have produced, exactly as the `messaging.client.*` metrics above are.

In batch mode a delivery's consumer span closes when the record is queued, well before the
batch that writes it. Each flush therefore *links* to the deliveries it carries rather than
parenting them, capped at 64 links so a large batch cannot flood the collector. The flush span
covers the same window `groovemap.pipeline.batch.flush.duration` measures, so the pool's client
spans nest inside it, and it carries an `outcome` attribute drawn from that metric's closed set.
A flush span with no `outcome` is one that concluded in neither terminal state: the batch was
re-enqueued for an in-process retry, and its span records the error only.

A failure sets span status `ERROR` and an `error.type` attribute. No statement, record id, file
name, stack trace, or span event carrying a payload is ever attached to a span.
