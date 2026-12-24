# GrooveMap Discogs SQL loader

`discogs-sql-loader` consumes normalized Discogs catalog events and maintains the
PostgreSQL copy of GrooveMap's Discogs catalog. It owns the artists, labels, masters,
and releases tables used for structured queries and downstream enrichment.

```mermaid
flowchart LR
    ingestion[discogs-ingestion] -->|Discogs catalog events| rabbit[(RabbitMQ)]
    rabbit --> loader[discogs-sql-loader]
    loader -->|batched idempotent upserts| postgres[(PostgreSQL)]
    loader -->|status on role port 8002, HEALTH_PORT overrides| health[Health endpoint]
```

The loader accepts the versioned `groovemap.catalog-events` contract on four durable
fanout exchanges: `groovemap-discogs-artists`, `groovemap-discogs-labels`,
`groovemap-discogs-masters`, and `groovemap-discogs-releases`. Normal records become
JSONB rows keyed by Discogs ID. Terminal `file_complete` and `extraction_complete`
messages drain pending writes before completion or stale-row cleanup is acknowledged.

## Run and validate

Install the pinned toolchain and dependencies, then run the credential-free checks:

```bash
mise install
just setup
just check
```

To run the service on its own against throwaway containers, see
[Run it locally](#run-it-locally); for the full stack use the separately versioned
[`deployment`](https://github.com/groovemap-music/deployment) repository. Build and inspect
the repository-owned image with `just image`. The published
image name is `ghcr.io/groovemap-music/discogs-sql-loader`; tag releases publish it as a
`linux/amd64` and `linux/arm64` multi-platform index.

`just setup` also fetches the publication-hygiene script that CI runs, pinned to the
`reusable-ci.yml` release in `.github/workflows/ci.yml`; `just check` runs it offline.
Automation is pinned as `@<40-hex commit> # vX.Y.Z` so Dependabot can move it release by
release. Before anything is fetched, `scripts/verify_automation_pin.py` checks that each
commit is the one its release tag names in `groovemap-music/automation`, and the `Automation
pin` CI job runs the same check on every pin. `Automation pin` must be a required check in the
repository ruleset (a repository-settings change for the operator).
`just check` checks formatting, lints the source, verifies promoted contracts, scans for
secrets, rejects committed bytecode and local home paths, type-checks, runs the mocked unit
and regression suite with coverage, builds and installs the wheel, checks licenses, and
previews the next version. Tests do not connect to live PostgreSQL or RabbitMQ services.

Run `just test-integration` to run the PostgreSQL-backed suites against a pinned,
disposable PostgreSQL 19 container, then `just test-consumer-recovery`, which proves
consumer loss and recovery on a disposable RabbitMQ with the loader's quorum queues. The lane applies the pinned `database-schema`
initializer once, then exercises single-record and batch upserts in a unique synthetic
schema (JSONB round trips and `ON CONFLICT` updates), the `graph` vertex and edge
writes, the derived counters, and the durable derived-refresh worker. It removes the
container when complete. To use an already-running disposable database instead, set
`TEST_DATABASE_URL`; the command never prints that value. CI invokes this separate
service-backed lane after the credential-free required checks.

Run `just test-parity` to hold the graph this loader writes to the one
`discogs-graph-enricher` writes. It plays one sequence of fixture events through both
services — this loader into a disposable PostgreSQL, a pinned build of the enricher into a
disposable Neo4j — and compares, per edge label, the set of (source, target, properties)
tuples the two stores hold, against a registry of the differences on record. It is the
only lane that needs a second engine, so it is opt-in and `just test-integration`
deselects it. See [docs/store-parity.md](docs/store-parity.md).

## Run it locally

`uv run discogs-sql-loader` on its own waits 5 seconds and then exits 1 with
`Missing required environment variables`. It needs a PostgreSQL that already holds the
`database-schema` tables and a RabbitMQ to consume from. These steps start both as throwaway
containers, from the same pinned images the integration lanes use, then apply the schema, run
the loader and publish one record. Run `just setup` first.

1. Export the minimum variables in the shell that runs the containers and the loader. The
   values are local placeholders for throwaway containers; never put a real credential here.

   ```bash
   export POSTGRES_HOST=127.0.0.1
   export POSTGRES_USERNAME=groovemap
   export POSTGRES_PASSWORD=local-placeholder
   export POSTGRES_DATABASE=groovemap
   export RABBITMQ_HOST=127.0.0.1
   export RABBITMQ_USERNAME=groovemap
   export RABBITMQ_PASSWORD=local-placeholder
   export POSTGRES_PORT=5432
   export RABBITMQ_PORT=5672
   export STARTUP_DELAY=0
   export LOG_FILE=
   ```

   Why each one is set:

   | Variable | Why it is set |
   | --- | --- |
   | `POSTGRES_HOST` | Required. `127.0.0.1`, where the PostgreSQL container publishes |
   | `POSTGRES_USERNAME` | Required. Also the container's superuser |
   | `POSTGRES_PASSWORD` | Required. Also the container's password |
   | `POSTGRES_DATABASE` | Required. The container creates it |
   | `RABBITMQ_HOST` | Defaults to `rabbitmq`, the compose service name, which does not resolve outside the stack |
   | `RABBITMQ_USERNAME`, `RABBITMQ_PASSWORD` | Default to `groovemap`; the broker below is started with these |

   `POSTGRES_PORT` and `RABBITMQ_PORT` choose the host ports the containers publish on,
   `STARTUP_DELAY=0` skips the wait for compose dependencies, and an empty `LOG_FILE` keeps
   logs on the console rather than in `/logs`. [Operations](docs/operations.md#configuration)
   lists every other variable.

2. Start PostgreSQL and RabbitMQ. `--rm` removes each container, and its anonymous volume,
   when it stops.

   ```bash
   docker run --detach --rm --name discogs-sql-loader-postgres --env POSTGRES_USER="$POSTGRES_USERNAME" --env POSTGRES_PASSWORD --env POSTGRES_DB="$POSTGRES_DATABASE" --publish "127.0.0.1:$POSTGRES_PORT:5432" postgres:19-alpine@sha256:cac45fb483caee3668946088a1c0532db89d5285c28dbfeac889b4068296e06f
   docker run --detach --rm --name discogs-sql-loader-rabbitmq --env RABBITMQ_DEFAULT_USER="$RABBITMQ_USERNAME" --env RABBITMQ_DEFAULT_PASS="$RABBITMQ_PASSWORD" --publish "127.0.0.1:$RABBITMQ_PORT:5672" rabbitmq:4-management@sha256:c200fd496482cda18c412be4e6f244830e1e75949b8cf5f0e887cea9ea456109
   ```

   Both are ready when these two commands succeed:

   ```bash
   docker exec discogs-sql-loader-postgres pg_isready --quiet --host 127.0.0.1
   docker exec --user rabbitmq discogs-sql-loader-rabbitmq rabbitmq-diagnostics -q check_port_listener 5672
   ```

3. Apply the schema. The loader never creates or migrates database objects
   ([PostgreSQL persistence boundary](docs/database-schema.md)); `database-schema` does, and
   deployments run its initializer image before the loader starts. Locally,
   `just local-schema` applies the PostgreSQL half of the same pinned revision from the dev
   dependency. The `database-schema` command that dependency also installs applies the Neo4j
   schema too, and fails when no Neo4j is running.

   ```bash
   just local-schema
   ```

4. Start the loader and leave it running. It declares its exchanges and quorum queues,
   then serves `http://127.0.0.1:8002/health`.

   ```bash
   uv run discogs-sql-loader
   ```

5. In a second shell, run the step 1 exports again, then publish one sample artist and read
   its row back.
   The sample is the catalog-event contract's artist fixture, so the published body is:

   ```json
   {"id": "1", "name": "Contract Artist", "sha256": "bbe0e093efac693ccba00fa9178a500aac498a7d0ab661c86316c10bdedd6f74"}
   ```

   ```bash
   just local-publish-sample
   sleep 6  # the loader flushes a batch every POSTGRES_BATCH_FLUSH_INTERVAL (5 s)
   docker exec discogs-sql-loader-postgres psql --username "$POSTGRES_USERNAME" --dbname "$POSTGRES_DATABASE" --command "SELECT data_id, data->>'name' AS name FROM artists"
   ```

   The query returns one row: `data_id` `1`, `name` `Contract Artist`. `just
   local-publish-sample` fails, rather than dropping the record, if the loader has not
   declared its exchange and bound its queue yet. Both helper steps refuse a host that is
   not loopback.

6. Stop the loader with Ctrl-C, then remove the containers:

   ```bash
   docker stop discogs-sql-loader-postgres discogs-sql-loader-rabbitmq
   ```

## Operational behavior

- Batch mode is on by default. Messages are acknowledged only after their PostgreSQL
  transaction commits.
- On a transient PostgreSQL outage, messages remain recoverable and retry with bounded
  backoff rather than consuming the dead-letter budget.
- Shutdown first cancels consumers, then flushes accepted batches, and finally closes
  RabbitMQ and PostgreSQL connections.
- After `file_complete`, the matching consumer drains and may be canceled after a grace
  period. After `extraction_complete`, all remaining batches drain before guarded
  stale-row cleanup.
- Restart does not persist in-memory completion state. The producer may resume an
  extraction, and the large-delete guard prevents a resumed run from purging an
  almost-complete table.
- A record whose hash is unchanged normally refreshes only `updated_at`. The one
  exception is a `releases` row left with a NULL `media` column by a loader that predates
  the canonical media taxonomy: both write paths derive the block and fill that column in
  place, leaving `hash` and `data` alone. On an upgraded stack, a `force_reprocess` run
  therefore backfills `media` across the existing catalog without rewriting payloads that
  have not changed. Those rows are reported as `media_backfilled` rather than `skipped`
  or `processed`.

See [Operations](docs/operations.md) for configuration, input and output details,
completion semantics, health states, and troubleshooting. The
[documentation index](docs/README.md) links the focused resilience, performance, and
persistence-boundary references.

Delivery settlement and asynchronous batch lifecycle behavior come from the pinned shared
runtime. See the [shared delivery runtime attestation](docs/shared-delivery-runtime.md) for the
owner/runtime boundary, immutable revision, and verification commands.

## Telemetry

Metrics and traces are both configured from the standard OpenTelemetry environment
variables and share `OTEL_EXPORTER_OTLP_ENDPOINT`; with it unset the service installs no-op
providers and behaves exactly as it does without the `otel` extra. `OTEL_METRICS_EXPORTER`
and `OTEL_TRACES_EXPORTER` turn either signal off on its own. See
[Operations](docs/operations.md) for the full variable table.

Spans this service opens:

| Span | Kind | Attributes |
| --- | --- | --- |
| `process {entity}` | `CONSUMER` | `messaging.system=rabbitmq`, `messaging.destination.name`, `messaging.operation.name=process` |
| `flush postgresql {entity}` | `INTERNAL` | `db.system.name=postgresql`, `groovemap.entity`, `outcome=success\|failed` |
| `{operation} postgresql` | `CLIENT` | from the shared connection pool, nested inside whichever span above is open |

The consumer span is opened from the `traceparent` the producer wrote into the message
headers, so a record's journey from extraction to its PostgreSQL row is one trace. A
delivery whose headers carry no readable context starts a new trace rather than failing.
In batch mode the consumer span closes when the record is queued, so the batch that
eventually writes it carries the delivery as a span *link* (at most 64 per flush) instead
of a parent. A flush span with no `outcome` attribute is one that concluded in neither
terminal state: the batch was re-enqueued for an in-process retry.

Runtime metrics come from `groovemap-runtime` with no code in this repository:
`process.cpu.time`, `process.cpu.utilization`, `process.memory.usage`,
`process.memory.virtual`, `process.thread.count`, `process.open_file_descriptor.count`,
`process.context_switches`, and `cpython.gc.collections`. The one exception is
`groovemap.runtime.event_loop.lag`, a seconds histogram sampled every second by a monitor
this service starts from its own event loop; it measures the time the loop could not run a
ready callback, which is where a coroutine blocking the loop shows up and nowhere else.

## Contracts and compatibility

The catalog-event contract is promoted from `discogs-ingestion`; persistence
compatibility is promoted from `database-schema`. `just source-check` verifies both
boundaries and their generated binding.

The repository name, image, executable, health identity, logs, and startup banner use
`discogs-sql-loader`. A small set of pre-split identifiers remains intentionally stable
for imports and durable AMQP queue names; see
[Compatibility identifiers](docs/compatibility.md).

## License

The current tree is available under the [MIT License](LICENSE). Historical revisions
retain their then-applicable license.
