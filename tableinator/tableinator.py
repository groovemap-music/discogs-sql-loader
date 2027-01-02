import asyncio
import contextlib
import os
import signal
import sys
import time
import uuid
from asyncio import run
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, Protocol

import structlog
from common import (
    AsyncPostgreSQLPool,
    AsyncResilientRabbitMQ,
    DatabaseUnavailableError,
    DeliveryResult,
    HealthServer,
    OutageBackoff,
    Settlement,
    WriteAdmission,
    normalize_record,
    parse_postgres_host_port,
    run_delivery,
    setup_logging,
    setup_telemetry,
    shutdown_telemetry,
    start_event_loop_monitor,
)
from common.postgres_resilient import PostgreSQLFailureClassifier
from meteorjson import loads

from tableinator import telemetry
from tableinator.batch_processor import (
    DEFAULT_MAX_HOLD_S,
    DEFAULT_MAX_REQUEUES,
    DEFAULT_MAX_WRITE_S,
    DEFAULT_RETRY_UNHEALTHY_THRESHOLD,
    DEFAULT_STALL_S,
    BatchConfig,
    PostgreSQLBatchProcessor,
    validate_stall_s,
)
from tableinator.catalog_contract import (
    AMQP_EXCHANGE_TYPE,
)
from tableinator.catalog_contract import (
    ENTITY_TYPES as DATA_TYPES,
)
from tableinator.catalog_contract import (
    exchange_name as catalog_exchange_name,
)
from tableinator.catalog_contract import (
    queue_name as catalog_queue_name,
)
from tableinator.config import TableinatorConfig
from tableinator.durable_refresh import (
    ordered_version,
    probe_durable_schema,
    read_refresh_health,
    reconcile_legacy_latches,
    record_durable_signal,
    run_worker_loop,
)
from tableinator.extraction_latch import (
    LatchRelation,
    consecutive_purge_vetoes,
    extraction_latch_key,
    probe_latch_relation,
    purge_was_vetoed,
    record_extraction_signal,
    record_purge_veto,
)
from tableinator.graph_counters import refresh_derived_relations
from tableinator.identity import AliasTally
from tableinator.media import media_for_release
from tableinator.queue_names import (
    dead_letter_exchange_name as catalog_dead_letter_exchange_name,
)
from tableinator.queue_names import (
    dead_letter_queue_name as catalog_dead_letter_queue_name,
)
from tableinator.record_persistence import PostgreSQLRecordPersistence, purge_input_defect
from tableinator.record_shape import INVALID_SHAPE, shape_defects
from tableinator.record_version import (
    INVALID_DUMP_VERSION,
    UNVERSIONED,
    has_invalid_dump_version,
    probe_dump_version_columns,
    take_dump_version,
)
from tableinator.seen_list import (
    DEFAULT_KEEPER_INTERVAL_S,
    DEFAULT_MIN_FRACTION,
    SeenMode,
    configured_keeper_interval,
    configured_min_fraction,
    configured_mode,
    effective_mode,
    probe_seen_lists,
    reopen_lost_lists,
)
from tableinator.write_watch import postgres_writes


if TYPE_CHECKING:
    from aio_pika.abc import AbstractIncomingMessage


logger = structlog.get_logger(__name__)

SERVICE_NAME = "discogs-sql-loader"
LOG_PATH = Path("/logs") / f"{SERVICE_NAME}.log"
# The durable AMQP queues predate the repository split. Changing this consumer key
# would create a second set of queues and strand deliveries in the existing ones.
AMQP_CONSUMER_NAME = "tableinator"
# The docker-compose service key from the GrooveMap OpenTelemetry metrics conventions
# (design ADR-0006), distinct from SERVICE_NAME above which names logs and the health
# identity.
OTEL_SERVICE_NAME = "tableinator"

STARTUP_BANNER = r"""
+--------------------------------------------------+
| GrooveMap                                        |
| discogs-sql-loader                               |
+--------------------------------------------------+
""".strip("\n")

# Config will be initialized in main
config: TableinatorConfig | None = None

# Progress tracking
message_counts = {"artists": 0, "labels": 0, "masters": 0, "releases": 0}
progress_interval = 100  # Log progress every 100 messages
last_message_time = {"artists": 0.0, "labels": 0.0, "masters": 0.0, "releases": 0.0}
completed_files: set[str] = set()  # Track which files have completed processing
# Types whose extraction_complete this process has settled. A type that is in completed_files, has no
# consumer and is not in here is waiting for its terminal marker, which the extractor publishes only
# after every file is done and so lands on a queue nobody is consuming (gm-discogs-sql-loader-ryro).
extraction_signalled: set[str] = set()

# Non-batch mode only: paces requeues while PostgreSQL is unavailable, because a nacked
# message comes straight back. run_delivery counts x-acquired-count and dead-letters after
# 500 requeues, about 8.3 hours at the 60 s cap. Batch mode holds deliveries in memory
# instead, and BatchConfig.max_requeues bounds how often a hold goes back to the broker.
outage_backoff = OutageBackoff(SERVICE_NAME)
current_task = None
current_progress = 0.0

# Consumer management
consumer_tags: dict[str, str] = {}  # {"artists": "consumer-tag-123", ...}
consumer_cancel_tasks: dict[str, asyncio.Task[None]] = {}  # {"artists": asyncio.Task, ...}
queues: dict[str, Any] = {}  # {"artists": queue_object, ...}
CONSUMER_CANCEL_TIMEOUT = 5.0  # Bound cancel-ok and uncertain-channel recovery during completion/shutdown.
consumer_cancellation_failed = False

# Total time the teardown after SIGTERM may take. Docker sends SIGKILL after 10 s by default
# (`stop_grace_period`), and telemetry still has to flush after this, so the default leaves 2 s.
# Work that cannot finish inside it stays unacked and RabbitMQ redelivers it.
SHUTDOWN_GRACE_MIN_S = 2.0
SHUTDOWN_GRACE_MAX_S = 600.0
# Kept back from the budget for closing RabbitMQ and the pool after the flush.
SHUTDOWN_CLOSE_RESERVE_S = 2.0
# Last slice of the budget, for flushing telemetry. shutdown_telemetry makes three flush/shutdown
# calls, each given a third of this, so an unreachable collector cannot outlast the grace.
SHUTDOWN_TELEMETRY_S = 1.5


MAX_LOGGED_KEYS = 20


def describe_payload(data: Any, body: bytes | str | None = None) -> dict[str, Any]:
    """Describe a payload for a log line without echoing any of its values.

    Returns the Python type, the sorted top-level keys (capped at MAX_LOGGED_KEYS, with a
    count), the wire size in bytes and the content hash when it is a string. A release
    payload is large and may hold anything, so the body itself never reaches the log.
    """
    description: dict[str, Any] = {"payload_type": type(data).__name__}
    if body is not None:
        description["payload_bytes"] = len(body.encode() if isinstance(body, str) else body)
    if isinstance(data, dict):
        keys = sorted(str(key) for key in data)
        description["payload_keys"] = keys[:MAX_LOGGED_KEYS]
        description["payload_key_count"] = len(keys)
        sha256 = data.get("sha256")
        if isinstance(sha256, str):
            description["sha256"] = sha256[:64]
    return description


def parse_shutdown_grace_s(raw: str | None) -> float:
    """Return the shutdown budget in seconds from ``SHUTDOWN_GRACE_S`` (default 8); reject nonsense."""
    if raw is None or not raw.strip():
        return 8.0
    try:
        value = float(raw)
    except ValueError:
        raise ValueError(f"SHUTDOWN_GRACE_S={raw!r} is not a number") from None
    if not SHUTDOWN_GRACE_MIN_S <= value <= SHUTDOWN_GRACE_MAX_S:
        raise ValueError(f"SHUTDOWN_GRACE_S={value:g} must be between {SHUTDOWN_GRACE_MIN_S:g} and {SHUTDOWN_GRACE_MAX_S:g} seconds")
    return value


SHUTDOWN_GRACE_S = parse_shutdown_grace_s(os.environ.get("SHUTDOWN_GRACE_S"))


# Absolute (monotonic) end of the stop grace for the shutdown in progress; None before one starts.
shutdown_grace_deadline: float | None = None


def begin_shutdown_clock() -> float:
    """Fix and return the end of the stop grace, counted from the signal (or from now for an interrupt)."""
    global shutdown_grace_deadline
    anchor = shutdown_requested_at if shutdown_requested_at is not None else time.monotonic()
    shutdown_grace_deadline = anchor + SHUTDOWN_GRACE_S
    return shutdown_grace_deadline


def reset_shutdown_clock() -> None:
    global shutdown_grace_deadline, shutdown_requested_at
    shutdown_grace_deadline = None
    shutdown_requested_at = None


def telemetry_timeout_s() -> float:
    """Per-call timeout for ``shutdown_telemetry``: a third of the grace left, 0.1 s at least, 5 s at most."""
    if shutdown_grace_deadline is None:
        return 5.0
    return min(5.0, max((shutdown_grace_deadline - time.monotonic()) / 3, 0.1))


async def stop_task_within(task: asyncio.Task[Any], deadline: float, step: str) -> None:
    """Cancel ``task`` and wait for it, but not past ``deadline``; a task that will not stop is left."""
    task.cancel()
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        logger.error("❌ Shutdown budget spent; did not wait for task", step=step)
        return
    done, _ = await asyncio.wait({task}, timeout=remaining)
    if not done:
        logger.error("❌ Task did not stop within the shutdown budget; abandoned", step=step)
    elif not task.cancelled():
        task.exception()  # mark retrieved


async def within_shutdown_deadline(awaitable: Any, deadline: float, step: str) -> Any:
    """Await one teardown step for at most the time left before ``deadline`` (monotonic).

    A step that does not finish is cancelled and logged; teardown goes on, so the process still exits
    inside the stop grace. Returns the step's result, or None when it timed out.
    """
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        if asyncio.iscoroutine(awaitable):
            awaitable.close()
        logger.error("❌ Shutdown budget spent; skipped step", step=step)
        return None
    try:
        return await asyncio.wait_for(awaitable, timeout=remaining)
    except TimeoutError:
        logger.error("❌ Shutdown step exceeded the budget; abandoned", step=step, shutdown_grace_s=SHUTDOWN_GRACE_S)
        return None


# Tags missing from the delivery channel on the previous check; see consumers_lost_at_broker.
suspected_lost_tags: set[str] = set()
CONSUMER_CANCEL_DELAY = int(os.environ.get("CONSUMER_CANCEL_DELAY", "300"))  # Default 5 minutes

# Safety cap for the stale-row purge. A resumed extraction skips files completed in an
# earlier session, so those data types receive zero messages this run while still getting
# an extraction_complete signal. Purging then would delete every row written before the
# restart. If a purge would remove at least this fraction of a non-empty table, it is
# almost certainly a resumed-extraction artifact (Discogs dumps grow, they do not shrink
# by ~100%), so we veto it rather than wipe the table.
PURGE_MAX_DELETE_FRACTION = float(
    os.environ.get("PURGE_MAX_DELETE_FRACTION", "0.90")
)  # Default 90% - refuse purges that would delete this share or more of a table

# ── gm-discogs-sql-loader-1hjp: a terminal marker that fails ─────────────────
# A nack does not spend x-delivery-limit, so an extraction_complete nacked back onto a queue
# its consumer still holds is redelivered at once, purged again, and nacked again: thousands
# of times a second, forever, with nothing dead-lettered. A marker that cannot be parsed is
# refused to the DLQ (`purge_input_defect`). Any other failure of its purge (or of the inline
# derived-relation refresh after it) cancels that one type's consumer, waits for cancel-ok, and
# only then requeues the marker; the consumer comes back after a backoff that doubles per
# consecutive failure, up to TERMINAL_RETRY_MAX_S. The durable handoff has its own, stricter
# pause (`pause_durable_consumers`), which closes every type.
TERMINAL_RETRY_BASE_S = float(os.environ.get("TERMINAL_RETRY_BASE_S", "5"))
TERMINAL_RETRY_MAX_S = float(os.environ.get("TERMINAL_RETRY_MAX_S", "300"))
# Consecutive terminal failures per type; cleared when the type's marker settles.
terminal_retry_attempts: dict[str, int] = {}
# When each paused type may be resubscribed, on the monotonic clock. Every resubscription path
# honours it, so the stuck-state and parked-marker recoveries cannot undo the pause early.
terminal_retry_resume_at: dict[str, float] = {}
terminal_retry_tasks: dict[str, asyncio.Task[None]] = {}
# The health payload's view of the pauses: stage, attempts, the wait, and the failure's type only.
terminal_retry_health: dict[str, dict[str, Any]] = {}

# ── gm-discogs-sql-loader-g77f: reload seen lists ────────────────────────────
# How the loader proves a reload saw a row: touch (rewrite updated_at), shadow (touch and append
# to the seen list, and log how the two purges compare), or seen (append only, purge from the
# list). `main` resolves SEEN_LIST_MODE against the startup probe; until then, and in unit tests,
# the loader touches. See tableinator.seen_list and docs/database-schema.md.
seen_mode: SeenMode = SeenMode.TOUCH
# gm-discogs-sql-loader-xiyf: the ordering guard. On once `probe_dump_version_columns` finds
# `dump_version` on every entity table; until then, and in unit tests, a record older than the
# stored row still replaces it. See tableinator.record_version.
version_guard: bool = False
seen_min_fraction: float = DEFAULT_MIN_FRACTION
# How often the keeper re-opens a list whose registry row a PostgreSQL reset took with it.
seen_keeper_interval: float = DEFAULT_KEEPER_INTERVAL_S

# What each import's releases claimed as identifier aliases, for the one summary line its
# extraction_complete writes. In memory only, so a restart starts the counts again.
alias_tally = AliasTally()

# ── gm-discogs-sql-loader-2eg.3: the derived-relation refresh ────────────────
# The counter, degree, and genre-aggregate relations are whole-catalog sums over the edge
# tables, so they are refreshed once — after every data type of ONE extraction has signalled
# extraction_complete, which is the latch `graphinator` defers its own post-import pass to
# (`handle_extraction_complete`: the four fanout queues drain at very different rates and
# releases finishes last, so a per-type refresh would sum a half-written catalog). The
# stale-row purge above needs no such latch, because a purge is scoped to the one table
# whose signal arrived; this is a new latch, not a reuse of anything the purge has.
#
# The latch itself lives in PostgreSQL, keyed on the extraction — see
# `tableinator.extraction_latch` for why neither an unkeyed count nor an in-memory set is
# sound. `completed_files` cannot stand in for it either: it is also written by
# `file_complete` and ERASED by `_recover_consumers`, so it answers "has this type's file
# finished" rather than "has this type signalled the end of THIS extraction".


class _UnnamedExtraction(Exception):
    """An `extraction_complete` that names no extraction, so no latch row can key on it."""


# The declared latch relation, resolved once at startup by a read of `information_schema`.
# None means the schema in front of this loader does not declare it, and the loader then
# runs degraded: no signal is recorded and the pass never fires. This service never creates
# database objects — `docs/database-schema.md`, guarded by `tests/test_service_contract.py`.
extraction_latch: LatchRelation | None = None

# The last `extraction_complete` refused for naming no extraction, or None if none has
# been. The refusal is correct — see `extraction_latch_key` — but until now the only trace
# of it was one ERROR line, while the health payload went on reading `enabled`: a latch that
# is declared and working, quietly refreshing nothing, because the extractor upstream stopped
# stamping a version. This is a separate field rather than a flip of that one, because the
# two say different things — the relation IS there, and a signal WAS dropped.
derived_relation_refresh_last_refused: dict[str, str] | None = None

# Single-flight within the process. The four consumers deliver their signals concurrently,
# so two of them can both observe a complete latch; the pass is idempotent, so the loser
# re-running would be correct but would take ACCESS EXCLUSIVE on seven tables for a second
# full sweep. The `refreshed_at` stamp the winner writes is what makes the loser a no-op.
derived_refresh_lock = asyncio.Lock()
# Production initializes these before subscribing to RabbitMQ. Keeping the direct-handler
# default inline preserves the old path in unit tests and makes `DERIVED_REFRESH_MODE=inline`
# a reversible deployment rollback while the additive schema objects remain in place.
durable_refresh_active = False
durable_refresh_ready = False
# Tables the last schema check found missing or incompatible; empty once it passes.
schema_missing_tables: list[str] = []
durable_refresh_health: dict[str, Any] = {"status": "starting"}
durable_refresh_worker_task: asyncio.Task[None] | None = None
durable_refresh_recovery_task: asyncio.Task[None] | None = None
durable_refresh_paused = False
# The broker retains every nacked terminal delivery. These process-local copies are
# only recovery probes: commit them before reopening consumption, never ack from them.
durable_refresh_recovery_signals: set[tuple[str, str]] = set()
durable_refresh_resume_types: set[str] = set()
durable_refresh_pause_lock = asyncio.Lock()
durable_refresh_broker_reset_pending = False
# ── end gm-discogs-sql-loader-2eg.3 ──────────────────────────────────────────

# Periodic queue checking settings
QUEUE_CHECK_INTERVAL = int(
    os.environ.get("QUEUE_CHECK_INTERVAL", "3600")
)  # Default 1 hour - how often to check for new messages when connection is closed

# How often to look for an extraction_complete parked on a type whose consumer was already cancelled.
# A passive declare on a queue is a single cheap RPC, and a parked marker is only visible to the
# console as NO CONSUMER for as long as this interval, instead of up to QUEUE_CHECK_INTERVAL.
MARKER_CHECK_INTERVAL = int(os.environ.get("MARKER_CHECK_INTERVAL", "5"))

# Interval for checking stuck state (consumers died unexpectedly)
STUCK_CHECK_INTERVAL = int(os.environ.get("STUCK_CHECK_INTERVAL", "30"))  # Default 30 seconds - how often to check for stuck state

# Idle mode settings - reduce log noise when no messages arrive after startup
STARTUP_IDLE_TIMEOUT = int(os.environ.get("STARTUP_IDLE_TIMEOUT", "30"))  # Seconds after startup with no messages before entering idle mode
IDLE_LOG_INTERVAL = int(os.environ.get("IDLE_LOG_INTERVAL", "300"))  # 5 min between idle status logs

# Idle mode state
idle_mode = False

# Connection parameters will be initialized in main
connection_params: dict[str, Any] = {}

# Connection state tracking
# Create async connection pool for concurrent access
connection_pool: AsyncPostgreSQLPool | None = None

rabbitmq_manager: Any = None  # Will hold AsyncResilientRabbitMQ instance
active_connection: Any = None  # Current active connection
active_channel: Any = None  # Current active channel; declares topology and answers passive queries
# One channel per data type carries that type's deliveries, so a channel the broker closes (a
# delivery-acknowledgement timeout, a precondition failure) stops one queue and not all four.
delivery_channels: dict[str, Any] = {}
connection_check_task: asyncio.Task[None] | None = None  # Background task for periodic queue checks


def retry_loops() -> dict[str, dict[str, int]]:
    """Per type, the consecutive terminal-marker nacks and batch retries that have reached the threshold."""
    batch_retries = batch_processor.consecutive_retries() if batch_processor is not None else {}
    loops: dict[str, dict[str, int]] = {}
    for data_type in DATA_TYPES:
        counts = {
            "terminal_marker_nacks": terminal_retry_attempts.get(data_type, 0),
            "batch_retries": batch_retries.get(data_type, 0),
        }
        if any(count >= RETRY_UNHEALTHY_THRESHOLD for count in counts.values()):
            loops[data_type] = counts
    return loops


def not_consuming_message(missing_tables: list[str]) -> str:
    """The one line that says why no consumer started: names tables only, never a DSN or credential."""
    if not missing_tables:
        return "Not consuming: the durable refresh state could not be verified. See the errors above."
    return f"Not consuming: the database schema is missing. Apply database-schema, then restart. Missing or incompatible tables: {', '.join(missing_tables)}."


def get_health_data() -> dict[str, Any]:
    """Get current health data for monitoring."""
    # Determine current task based on active consumers and recent activity
    active_task = None
    current_time = time.time()

    # Check for recent message activity (within last 10 seconds)
    for data_type, last_time in last_message_time.items():
        if last_time > 0 and (current_time - last_time) < 10:
            active_task = f"Processing {data_type}"
            break

    # If no recent activity but consumers exist, show as idle
    if active_task is None and len(consumer_tags) > 0:
        active_task = "Idle - waiting for messages"

    # Check for stuck state: no consumers but work remains (files not completed)
    no_active_consumers = len(consumer_tags) == 0
    files_incomplete = len(completed_files) < len(DATA_TYPES)
    has_processed_messages = any(count > 0 for count in message_counts.values())
    is_stuck = no_active_consumers and files_incomplete and has_processed_messages

    if is_stuck:
        active_task = "STUCK - consumers died, awaiting recovery"

    stalled_batches = batch_processor.report_stall_gauges(BATCH_STALL_S) if batch_processor is not None else {}
    if stalled_batches:
        active_task = "STALLED - batches are not settling"

    # Determine health status:
    # - "starting" if connection pool not yet initialized (startup in progress)
    # - "unhealthy" if connection pool was initialized but is now None (connection lost)
    # - "unhealthy" if in stuck state (consumers died unexpectedly)
    # - "healthy" if connection pool is initialized and ready
    if connection_pool is None:
        # Check if we're still in startup (no consumers registered yet)
        if len(consumer_tags) == 0 and all(c == 0 for c in message_counts.values()):
            status = "starting"
            active_task = "Initializing PostgreSQL connection"
        else:
            status = "unhealthy"
    elif (
        is_stuck
        or bool(stalled_batches)
        or consumer_cancellation_failed
        or bool(retry_loops())
        or (durable_refresh_active and (not durable_refresh_ready or durable_refresh_health.get("status") == "degraded"))
    ):
        status = "unhealthy"
    else:
        status = "healthy"

    # Say why, in the log's words: a bare 503 left an operator guessing at an empty database.
    schema_problem: dict[str, Any] = {}
    if durable_refresh_active and not durable_refresh_ready and schema_missing_tables:
        schema_problem = {
            "reason": "schema_missing",
            "message": not_consuming_message(schema_missing_tables),
            "missing_tables": list(schema_missing_tables),
        }

    return {
        "status": status,
        **schema_problem,
        "service": SERVICE_NAME,
        "current_task": active_task,
        "progress": current_progress,
        "message_counts": message_counts.copy(),
        "last_message_time": last_message_time.copy(),
        "consumer_cancellation_failed": consumer_cancellation_failed,
        # Types whose oldest delivery has waited longer than the bound with nothing settling, in seconds.
        "stalled_batches": {data_type: round(age, 1) for data_type, age in stalled_batches.items()},
        # Age of the longest write in flight. It never changes the status: large means a frozen PostgreSQL,
        # a slow write, or one waiting for a lock. See tableinator.write_watch.
        "postgres_oldest_write_seconds": round(postgres_writes.oldest_age(), 1),
        "active_consumers": list(consumer_tags.keys()),
        "completed_files": list(completed_files),
        # Expected waits, not faults: types whose consumer is cancelled until their terminal marker arrives.
        "awaiting_extraction_complete": types_awaiting_marker(),
        # Types whose terminal marker failed to purge or refresh, and whose consumer is paused until a backed-off retry.
        "terminal_retry": {data_type: dict(state) for data_type, state in terminal_retry_health.items()},
        # Types stuck in a retry loop (unhealthy): consecutive terminal-marker nacks and batch retries, past the threshold.
        "retry_loops": retry_loops(),
        # A refresh that is silently not happening is the failure this field exists to surface.
        "derived_relation_refresh": ("degraded" if not durable_refresh_ready else str(durable_refresh_health.get("status", "starting")))
        if durable_refresh_active
        else ("enabled" if extraction_latch is not None else "degraded"),
        "durable_derived_refresh": durable_refresh_health.copy() if durable_refresh_active else {"status": "inline"},
        # ... and this one surfaces the other shape of that failure: the latch is enabled and
        # a signal was still dropped, because it named no extraction to key on.
        "derived_relation_refresh_last_refused": derived_relation_refresh_last_refused,
        # touch, shadow, or seen: the mode the startup probe allowed, not only the one configured.
        "seen_list_mode": seen_mode.value,
        "timestamp": datetime.now(UTC).isoformat(),
    }


# Batch processor (optional, enabled via BATCH_MODE env var)
batch_processor: PostgreSQLBatchProcessor | None = None
BATCH_MODE = os.environ.get("POSTGRES_BATCH_MODE", "true").lower() == "true"
BATCH_SIZE = int(os.environ.get("POSTGRES_BATCH_SIZE", "100"))
BATCH_FLUSH_INTERVAL = float(os.environ.get("POSTGRES_BATCH_FLUSH_INTERVAL", "5.0"))
# Held-delivery bound: deliveries waiting out PostgreSQL backoff longer than this go back to RabbitMQ
# with requeue=True. BatchConfig rejects values that could reach the broker consumer_timeout (lux: 30 minutes).
BATCH_MAX_HOLD_S = float(os.environ.get("POSTGRES_BATCH_MAX_HOLD_S", str(DEFAULT_MAX_HOLD_S)))
# Times a held delivery may go back to RabbitMQ before it is dead-lettered instead.
BATCH_MAX_REQUEUES = int(os.environ.get("POSTGRES_BATCH_MAX_REQUEUES", str(DEFAULT_MAX_REQUEUES)))
# Longest one batch write may run before it counts as a transient failure, which is what lets the hold
# act on a frozen PostgreSQL. BatchConfig counts it against the broker's consumer_timeout.
BATCH_MAX_WRITE_S = float(os.environ.get("POSTGRES_BATCH_MAX_WRITE_S", str(DEFAULT_MAX_WRITE_S)))
# Health turns unhealthy once a type's oldest delivery has waited this long with nothing settling. See
# batch_processor.DEFAULT_STALL_S. It must stay below BATCH_MAX_HOLD_S, or a hold would never show.
BATCH_STALL_S = float(os.environ.get("POSTGRES_BATCH_STALL_S", str(DEFAULT_STALL_S)))
# Health turns unhealthy once a type's terminal marker has been nacked, or its batch retried, this many
# times in a row without success. Unlike the stall bound it also catches a loop that keeps settling.
RETRY_UNHEALTHY_THRESHOLD = max(1, int(os.environ.get("POSTGRES_HEALTH_RETRY_THRESHOLD", str(DEFAULT_RETRY_UNHEALTHY_THRESHOLD))))

# Extractions in a row that may veto a type's purge before it is reported as an alert. Dumps are
# a month apart, so one veto is a bad record to deal with and two mean stale rows are piling up.
PURGE_VETO_ALERT_RUNS = 2

# Most dead letters read to find out whether they are all terminal markers. An extraction sends two
# markers per type, so a queue with more than this many holds something else worth looking at.
MARKER_PEEK_LIMIT = 200

# Fallback pool max when config is not yet loaded (matches TableinatorConfig default).
_DEFAULT_POOL_MAX = 12
_DURABLE_REFRESH_RESERVED_CONNECTIONS = 3
write_admission: WriteAdmission | None = None


def writer_admission_capacity(pool_capacity: int, *, durable_refresh: bool) -> int:
    """Leave durable refresh's transaction, heartbeat, and health connections available."""
    if isinstance(pool_capacity, bool) or not isinstance(pool_capacity, int) or pool_capacity <= 0:
        raise ValueError("PostgreSQL pool capacity must be a positive integer")
    if not isinstance(durable_refresh, bool):
        raise ValueError("durable_refresh must be a boolean")

    reserved = _DURABLE_REFRESH_RESERVED_CONNECTIONS if durable_refresh else 0
    available = pool_capacity - reserved
    if available <= 0:
        if durable_refresh:
            raise ValueError("durable refresh reserves three PostgreSQL connections and requires at least one writer connection")
        raise ValueError("PostgreSQL pool must leave at least one writer connection")
    return available


def channel_prefetch() -> int:
    """Resolve the per-consumer broker delivery limit.

    Two different shapes, because the two modes hold PostgreSQL connections very
    differently:

    * **Batch mode** — handlers hand the message to :class:`PostgreSQLBatchProcessor`
      and return immediately; only the flush task holds a pooled connection, and its
      concurrency is bounded by the batch processor's own semaphore. Each queue needs
      at least ``BATCH_SIZE`` unacked deliveries of its OWN data type for a batch to
      fill, so QoS stays per-consumer (``global_=False``). A shared database admission
      budget separately bounds active writes across all entity consumers.
    * **Non-batch mode** (``POSTGRES_BATCH_MODE=false``) — every in-flight handler
      holds a pooled connection for the duration of its upsert. Keep each consumer's
      delivery limit coupled to the pool size; the shared database admission budget
      provides the aggregate pool bound across all entity consumers.
    """
    if BATCH_MODE:
        # prefetch_count must be >= batch_size to allow batches to fill before flushing
        return max(200, BATCH_SIZE * 2)
    pool_max = config.postgres_pool_max_size if config is not None else _DEFAULT_POOL_MAX
    return pool_max


def batch_config() -> BatchConfig:
    """Build the batch policy from the environment.

    ``max_pending`` follows the prefetch: QoS is per consumer, so every type can have a full window
    unacked at once, and a delivery past capacity goes back to the broker unwritten when its hold
    ends, spending a requeue. Those deliveries are in this process either way, so this costs no
    memory: it only changes where they wait.
    """
    return BatchConfig(
        batch_size=BATCH_SIZE,
        flush_interval=BATCH_FLUSH_INTERVAL,
        max_pending=channel_prefetch() * len(DATA_TYPES),
        max_hold_s=BATCH_MAX_HOLD_S,
        max_requeues=BATCH_MAX_REQUEUES,
        max_write_s=BATCH_MAX_WRITE_S,
    )


# Global shutdown flag, and the signal that set it (for the log line emitted from normal code).
shutdown_requested = False
shutdown_signum: int | None = None
# Monotonic time the shutdown request arrived; the stop-grace deadline counts from it.
shutdown_requested_at: float | None = None


def signal_handler(signum: int, _frame: Any) -> None:
    """Record a shutdown request. Runs between bytecodes of the main thread, so it does no I/O.

    A log write here can re-enter a stdout write that the main thread is in the middle of and
    raise ``RuntimeError: reentrant call inside <stdout>``. The receipt is logged by
    ``announce_shutdown_request`` from normal code instead.
    """
    global shutdown_requested, shutdown_signum, shutdown_requested_at
    shutdown_signum = signum
    shutdown_requested_at = time.monotonic()
    shutdown_requested = True


def announce_shutdown_request() -> None:
    """Log the shutdown request recorded by ``signal_handler``. Call from normal code only."""
    if shutdown_signum is not None:
        logger.info("🛑 Received signal, initiating graceful shutdown...", signum=shutdown_signum)


def get_connection() -> Any:
    """Get a database connection from the pool."""
    if connection_pool is None:
        raise RuntimeError("Connection pool not initialized")

    return connection_pool.connection()


async def schedule_consumer_cancellation(data_type: str, queue: Any) -> None:
    """Schedule cancellation of a consumer after a delay."""

    consumer_tag = consumer_tags.get(data_type)

    async def cancel_after_delay() -> None:
        global consumer_cancellation_failed
        cancel_started = False
        try:
            await asyncio.sleep(CONSUMER_CANCEL_DELAY)

            if consumer_tag is not None and consumer_tags.get(data_type) == consumer_tag:
                logger.info(
                    f"🔧 Canceling consumer for {data_type} after {CONSUMER_CANCEL_DELAY}s grace period",
                    data_type=data_type,
                    CONSUMER_CANCEL_DELAY=CONSUMER_CANCEL_DELAY,
                )

                # Confirm cancel-ok, with both broker RPC and task deadlines. Completion
                # state alone is never evidence that the subscriber has stopped.
                cancel_started = True
                await asyncio.wait_for(queue.cancel(consumer_tag, nowait=False, timeout=CONSUMER_CANCEL_TIMEOUT), timeout=CONSUMER_CANCEL_TIMEOUT)

                # Remove from tracking
                if consumer_tags.get(data_type) == consumer_tag:
                    del consumer_tags[data_type]
                    telemetry.record_consumer_stopped()

                logger.info(
                    f"✅ Consumer for {data_type} successfully canceled",
                    data_type=data_type,
                )

                # Check if all consumers are now idle
                if await check_all_consumers_idle():
                    logger.info("🔧 All consumers idle, closing RabbitMQ connection")
                    await close_rabbitmq_connection()
        except asyncio.CancelledError:
            if cancel_started:
                consumer_cancellation_failed = True
            raise
        except Exception as e:
            consumer_cancellation_failed = True
            logger.error("❌ Failed to confirm consumer cancel; recovery required", data_type=data_type, error_type=type(e).__name__)
        finally:
            # Clean up the task reference
            if consumer_cancel_tasks.get(data_type) is asyncio.current_task():
                consumer_cancel_tasks.pop(data_type, None)

    # Cancel any existing scheduled cancellation
    if data_type in consumer_cancel_tasks:
        consumer_cancel_tasks[data_type].cancel()

    # Schedule new cancellation
    consumer_cancel_tasks[data_type] = asyncio.create_task(cancel_after_delay())


async def cancel_all_consumers() -> None:
    """Stop new deliveries at shutdown by cancelling every consumer.

    Shutdown previously had no deregistration phase at all: the flag flipped, the
    consumers stayed subscribed, and the per-message guard nacked whatever the
    broker kept pushing. Cancelling here closes the delivery tap BEFORE the
    seconds-long flush/teardown sequence, so nothing is redelivered into a
    service that is on its way out. Best-effort: teardown continues regardless.
    """
    global consumer_cancellation_failed

    # Prevent completion timers and terminal-retry resubscriptions from racing shutdown's
    # confirmed cancellation RPCs.
    pending = [*consumer_cancel_tasks.values(), *terminal_retry_tasks.values()]
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)

    for data_type, consumer_tag in list(consumer_tags.items()):
        queue = queues.get(data_type)
        if queue is None:
            consumer_cancellation_failed = True
            logger.warning("⚠️ Missing consumer queue at shutdown; cancellation unconfirmed", data_type=data_type)
            continue
        try:
            await asyncio.wait_for(queue.cancel(consumer_tag, nowait=False, timeout=CONSUMER_CANCEL_TIMEOUT), timeout=CONSUMER_CANCEL_TIMEOUT)
            if consumer_tags.get(data_type) == consumer_tag:
                consumer_tags.pop(data_type, None)
                telemetry.record_consumer_stopped()
        except Exception as e:
            consumer_cancellation_failed = True
            logger.warning("⚠️ Failed to confirm consumer cancel during shutdown", data_type=data_type, error_type=type(e).__name__)
            # A timed-out RPC can poison this channel. Close it once during teardown
            # rather than spending one full deadline per remaining subscriber.
            break
    logger.info("Consumer shutdown cancellation finished", unconfirmed_consumers=list(consumer_tags))


async def pause_durable_consumers(data_type: str, version: str) -> bool:
    """Close every delivery tap before requeueing a failed durable terminal.

    A nack does not spend x-delivery-limit, so nothing stops a subscribed consumer
    redelivering it hundreds of times a second while PostgreSQL is unavailable.
    Return false when broker cancellation is uncertain; the caller must leave its
    message unacked rather than risk a hot requeue.
    """
    global durable_refresh_paused, durable_refresh_ready, durable_refresh_broker_reset_pending

    async with durable_refresh_pause_lock:
        durable_refresh_paused = True
        durable_refresh_ready = False
        durable_refresh_recovery_signals.add((data_type, version))
        durable_refresh_resume_types.update(consumer_tags)
        durable_refresh_health.update({"status": "degraded", "consumer_pause": True, "last_sanitized_failure": "signal_commit_failed"})
        for type_name, consumer_tag in list(consumer_tags.items()):
            queue = queues.get(type_name)
            if queue is None:
                logger.error("❌ Cannot confirm durable consumer cancellation", data_type=type_name)
                durable_refresh_broker_reset_pending = True
                await _reset_durable_broker()
                return False
            try:
                # Wait for cancel-ok: `nowait=True` would allow an immediate nack
                # to race a still-live subscriber on the same quorum queue.
                await asyncio.wait_for(queue.cancel(consumer_tag, nowait=False, timeout=CONSUMER_CANCEL_TIMEOUT), timeout=CONSUMER_CANCEL_TIMEOUT)
            except Exception as exc:
                logger.error("❌ Durable consumer cancellation failed", data_type=type_name, error_type=type(exc).__name__)
                durable_refresh_broker_reset_pending = True
                await _reset_durable_broker()
                return False
            consumer_tags.pop(type_name, None)
            telemetry.record_consumer_stopped()
        logger.error("❌ Durable terminal consumption paused until its database commit recovers", data_type=data_type, version=version)
        return True


async def _reset_durable_broker() -> bool:
    """Close the delivery channel so an unsettled terminal is broker-requeued.

    An uncertain `basic.cancel` is not proof that the consumer stopped. Keep the
    recovery gate closed until connection/channel closure is confirmed. Never
    clear a stale tag merely because a database probe now succeeds.
    """
    global active_connection, active_channel, durable_refresh_broker_reset_pending, consumer_cancellation_failed

    connection = active_connection
    channel = active_channel
    channels = [*delivery_channels.values(), *([channel] if channel is not None else [])]
    if connection is None and not channels and consumer_tags:
        logger.error("❌ Cannot confirm closure of a tagged durable consumer without its delivery channel")
        return False
    try:
        if connection is not None:
            await asyncio.wait_for(connection.close(), timeout=CONSUMER_CANCEL_TIMEOUT)
            active_connection = None
            active_channel = None
            delivery_channels.clear()
        else:
            for open_channel in channels:
                await asyncio.wait_for(open_channel.close(), timeout=CONSUMER_CANCEL_TIMEOUT)
            active_channel = None
            delivery_channels.clear()
    except Exception as exc:
        logger.error("❌ Could not close uncertain durable delivery channel", error_type=type(exc).__name__)
        if not channels:
            return False
        try:
            for open_channel in channels:
                await asyncio.wait_for(open_channel.close(), timeout=CONSUMER_CANCEL_TIMEOUT)
        except Exception as channel_exc:
            logger.error("❌ Durable channel close also failed", error_type=type(channel_exc).__name__)
            return False
        active_channel = None
        delivery_channels.clear()
    for _ in range(len(consumer_tags)):
        telemetry.record_consumer_stopped()
    consumer_tags.clear()
    durable_refresh_broker_reset_pending = False
    consumer_cancellation_failed = False
    logger.warning("⚠️ Closed durable delivery channel; broker will requeue unsettled terminals once")
    return True


async def _start_consumer(data_type: str) -> str:
    """Consume ``data_type`` on its own channel, opening (or reopening) that channel first.

    ``queues[data_type]`` becomes the queue bound to that channel, because cancelling a consumer
    has to go through the channel that holds it.
    """
    channel = delivery_channels.get(data_type)
    if channel is None or getattr(channel, "is_closed", False) is True:
        channel = await active_connection.channel()
        await channel.set_qos(prefetch_count=channel_prefetch(), global_=False)
        delivery_channels[data_type] = channel
    # Redeclaring with the topology's own arguments is idempotent, and aio-pika restores the queue
    # and its consumer on this channel with them after a reconnect.
    queue = await channel.declare_queue(
        auto_delete=False,
        durable=True,
        name=catalog_queue_name(AMQP_CONSUMER_NAME, data_type),
        arguments={
            "x-queue-type": "quorum",
            "x-dead-letter-exchange": catalog_dead_letter_exchange_name(AMQP_CONSUMER_NAME, data_type),
            "x-delivery-limit": 20,
        },
    )
    queues[data_type] = queue
    # Choose the tag and record it before consuming. A delivery can be handled before consume() returns
    # to the caller (aio-pika 10.2.6 runs the callback inside the delivery task instead of a new one), and
    # a file_complete or extraction_complete handled in that window schedules its cancellation against
    # whatever consumer_tags holds then: with no tag recorded, the cancel is silently never issued.
    consumer_tag = f"ctag-{data_type}-{uuid.uuid4().hex}"
    consumer_tags[data_type] = consumer_tag
    try:
        confirmed: str = await queue.consume(make_data_handler(data_type), consumer_tag=consumer_tag)
    except BaseException:
        if consumer_tags.get(data_type) == consumer_tag:
            del consumer_tags[data_type]
        raise
    if confirmed != consumer_tag and consumer_tags.get(data_type) == consumer_tag:
        consumer_tags[data_type] = confirmed
    return confirmed


async def _close_delivery_channels() -> None:
    """Close every per-type channel, best effort; the connection close that follows is the proof."""
    channels = list(delivery_channels.values())
    delivery_channels.clear()
    for channel in channels:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(channel.close(), timeout=CONSUMER_CANCEL_TIMEOUT)


def terminal_retry_pending(data_type: str) -> bool:
    """Whether ``data_type``'s consumer is paused until a backed-off retry of its terminal marker."""
    resume_at = terminal_retry_resume_at.get(data_type)
    return resume_at is not None and time.monotonic() < resume_at


def clear_terminal_retry(data_type: str) -> None:
    """Forget a type's terminal failures once its marker has settled, acked or dead-lettered."""
    terminal_retry_attempts.pop(data_type, None)
    terminal_retry_resume_at.pop(data_type, None)
    terminal_retry_health.pop(data_type, None)
    task = terminal_retry_tasks.pop(data_type, None)
    if task is not None and task is not asyncio.current_task():
        task.cancel()


async def _stop_consumer_for_terminal_retry(data_type: str) -> bool:
    """Stop ``data_type``'s deliveries before its failed terminal marker goes back to the queue.

    True when cancel-ok confirmed the consumer stopped, or none is subscribed, so the caller may
    nack the marker. False when the type's own channel had to be closed instead, which has
    already returned the marker to the queue, or when not even that could be confirmed: the
    marker must then stay unacked, and `consumer_cancellation_failed` has the periodic checker
    close the transport. Other types keep consuming in the first two cases.
    """
    global consumer_cancellation_failed

    consumer_tag = consumer_tags.get(data_type)
    if consumer_tag is None:
        return True
    queue = queues.get(data_type)
    if queue is not None:
        try:
            # Wait for cancel-ok: `nowait=True` would let the nack below race a live subscriber.
            await asyncio.wait_for(queue.cancel(consumer_tag, nowait=False, timeout=CONSUMER_CANCEL_TIMEOUT), timeout=CONSUMER_CANCEL_TIMEOUT)
        except Exception as exc:
            logger.error("❌ Could not confirm the consumer cancel before a terminal retry", data_type=data_type, error_type=type(exc).__name__)
        else:
            if consumer_tags.get(data_type) == consumer_tag:
                consumer_tags.pop(data_type, None)
                telemetry.record_consumer_stopped()
            return True
    channel = delivery_channels.get(data_type)
    if channel is not None:
        try:
            await asyncio.wait_for(channel.close(), timeout=CONSUMER_CANCEL_TIMEOUT)
        except Exception as exc:
            if getattr(channel, "is_closed", False) is not True:
                logger.error("❌ Could not close the delivery channel before a terminal retry", data_type=data_type, error_type=type(exc).__name__)
                consumer_cancellation_failed = True
                return False
        if delivery_channels.get(data_type) is channel:
            delivery_channels.pop(data_type, None)
        if consumer_tags.get(data_type) == consumer_tag:
            consumer_tags.pop(data_type, None)
            telemetry.record_consumer_stopped()
        return False
    consumer_cancellation_failed = True
    return False


async def pause_for_terminal_retry(data_type: str, message: AbstractIncomingMessage, stage: str, error_type: str) -> None:
    """Requeue a terminal marker whose purge or refresh failed, without letting it hot-loop.

    Only this type's consumer stops: the failure is this type's purge, and the other types'
    records and markers have nothing to wait for. Every consecutive failure doubles the wait,
    from TERMINAL_RETRY_BASE_S up to TERMINAL_RETRY_MAX_S, and the type's health entry says so.
    """
    attempt = terminal_retry_attempts.get(data_type, 0) + 1
    terminal_retry_attempts[data_type] = attempt
    delay = min(TERMINAL_RETRY_BASE_S * 2 ** min(attempt - 1, 20), TERMINAL_RETRY_MAX_S)
    terminal_retry_resume_at[data_type] = time.monotonic() + delay
    terminal_retry_health[data_type] = {
        "stage": stage,
        "attempts": attempt,
        "retry_in_s": delay,
        "retry_at": (datetime.now(UTC) + timedelta(seconds=delay)).isoformat(),
        "error_type": error_type,
    }
    # A grace-period cancel scheduled by an earlier file_complete would race the cancel below.
    pending_cancel = consumer_cancel_tasks.pop(data_type, None)
    if pending_cancel is not None:
        pending_cancel.cancel()
    if await _stop_consumer_for_terminal_retry(data_type):
        try:
            await message.nack(requeue=True)
        except Exception as exc:
            # Its channel is gone, and closing a channel returns its unacked deliveries.
            logger.warning(
                "⚠️ Could not requeue the terminal marker; its channel closure returns it", data_type=data_type, error_type=type(exc).__name__
            )
    previous = terminal_retry_tasks.get(data_type)
    if previous is not None:
        previous.cancel()
    terminal_retry_tasks[data_type] = asyncio.create_task(_resume_after_terminal_backoff(data_type))
    logger.error(
        "❌ extraction_complete failed — paused this type's consumer until a backed-off retry",
        data_type=data_type,
        stage=stage,
        attempt=attempt,
        retry_in_s=delay,
        error_type=error_type,
    )


async def _resume_terminal_retry_consumer(data_type: str) -> bool:
    """Resubscribe ``data_type`` once its backoff has passed. True once it is consuming again."""
    # A closed durable gate or an unconfirmed cancel belongs to its own recovery, which runs
    # first: until then a tag still listed here may be the uncertain one, not a live consumer.
    if consumer_cancellation_failed or (durable_refresh_active and (durable_refresh_paused or not durable_refresh_ready)):
        return False
    if data_type in consumer_tags:
        return True
    if active_connection is None:
        await _recover_consumers()
        return data_type in consumer_tags
    try:
        consumer_tags[data_type] = await _start_consumer(data_type)
    except Exception as exc:
        logger.error("❌ Could not resubscribe for a terminal retry", data_type=data_type, error_type=type(exc).__name__)
        delivery_channels.pop(data_type, None)
        return False
    telemetry.record_consumer_started()
    last_message_time[data_type] = time.time()
    logger.info("🔁 Resubscribed to retry extraction_complete", data_type=data_type, attempt=terminal_retry_attempts.get(data_type))
    return True


async def _resume_after_terminal_backoff(data_type: str) -> None:
    """Wait out ``data_type``'s backoff, then resubscribe it, retrying until it consumes again."""
    try:
        while not shutdown_requested:
            wait = terminal_retry_resume_at.get(data_type, 0.0) - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
                continue
            if await _resume_terminal_retry_consumer(data_type):
                return
            await asyncio.sleep(TERMINAL_RETRY_BASE_S)
    finally:
        if terminal_retry_tasks.get(data_type) is asyncio.current_task():
            terminal_retry_tasks.pop(data_type, None)


async def attempt_durable_recovery() -> bool:
    """Reopen delivery only after schema and every failed signal are committed.

    Replaying a failed signal is idempotent with broker redelivery. If it still
    cannot commit, leave the broker message queued with no active consumer and
    retry the database probe later without consuming another delivery attempt.
    """
    global durable_refresh_paused, durable_refresh_ready, durable_refresh_worker_task, durable_refresh_broker_reset_pending

    if not durable_refresh_active or shutdown_requested or connection_pool is None:
        return False
    async with durable_refresh_pause_lock:
        if durable_refresh_broker_reset_pending and not await _reset_durable_broker():
            return False
        if not await probe_durable_schema(connection_pool, logger, schema_missing_tables):
            durable_refresh_ready = False
            durable_refresh_paused = True
            durable_refresh_health.update({"status": "degraded", "consumer_pause": True, "last_sanitized_failure": "schema_unavailable"})
            return False
        try:
            await reconcile_legacy_latches(connection_pool, DATA_TYPES, logger)
            for data_type, version in sorted(durable_refresh_recovery_signals):
                admission = write_admission
                if admission is None:
                    raise DatabaseUnavailableError("Write admission not initialized")
                async with admission.slot():
                    await record_durable_signal(connection_pool, version, data_type, DATA_TYPES)
            snapshot = await read_refresh_health(connection_pool)
        except Exception as exc:
            durable_refresh_ready = False
            durable_refresh_paused = True
            durable_refresh_health.update({"status": "degraded", "consumer_pause": True, "last_sanitized_failure": type(exc).__name__})
            logger.error("❌ Durable recovery probe failed; consumers remain paused", error_type=type(exc).__name__)
            return False
        durable_refresh_ready = True
        durable_refresh_paused = False
        durable_refresh_health.clear()
        durable_refresh_health.update(snapshot)
        if durable_refresh_worker_task is None:
            durable_refresh_worker_task = asyncio.create_task(
                run_worker_loop(connection_pool, logger, f"{SERVICE_NAME}-{os.getpid()}", durable_refresh_health)
            )
        try:
            if active_connection is not None and active_channel is not None:
                for type_name in sorted(durable_refresh_resume_types):
                    if type_name not in consumer_tags and type_name in queues:
                        consumer_tags[type_name] = await _start_consumer(type_name)
                        telemetry.record_consumer_started()
            else:
                await _recover_consumers()
            missing = durable_refresh_resume_types.difference(consumer_tags)
            if missing:
                raise RuntimeError(f"durable consumers did not resume: {sorted(missing)}")
        except Exception as exc:
            durable_refresh_paused = True
            durable_refresh_ready = False
            uncertain_cancellation = False
            for type_name, consumer_tag in list(consumer_tags.items()):
                queue = queues.get(type_name)
                if queue is None:
                    logger.error("❌ Missing queue for partial durable resubscription", data_type=type_name)
                    uncertain_cancellation = True
                    continue
                try:
                    await asyncio.wait_for(queue.cancel(consumer_tag, nowait=False, timeout=CONSUMER_CANCEL_TIMEOUT), timeout=CONSUMER_CANCEL_TIMEOUT)
                except Exception as cancel_exc:
                    logger.error("❌ Could not cancel partial durable resubscription", data_type=type_name, error_type=type(cancel_exc).__name__)
                    uncertain_cancellation = True
                    continue
                consumer_tags.pop(type_name, None)
                telemetry.record_consumer_stopped()
            if uncertain_cancellation:
                durable_refresh_broker_reset_pending = True
                await _reset_durable_broker()
            durable_refresh_health.update({"status": "degraded", "consumer_pause": True, "last_sanitized_failure": type(exc).__name__})
            logger.error("❌ Durable consumer resubscription failed", error_type=type(exc).__name__)
            return False
        durable_refresh_recovery_signals.clear()
        durable_refresh_resume_types.clear()
        logger.info("✅ Durable terminal consumption resumed after database recovery")
        return True


async def durable_recovery_loop() -> None:
    """Probe a paused handoff periodically without spending broker deliveries."""
    while not shutdown_requested:
        if durable_refresh_paused or not durable_refresh_ready:
            try:
                await attempt_durable_recovery()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                durable_refresh_health.update({"status": "degraded", "last_sanitized_failure": type(exc).__name__})
                logger.error("❌ Durable recovery loop failed", error_type=type(exc).__name__)
        await asyncio.sleep(15)


async def close_rabbitmq_connection() -> bool:
    """Close idle transports without discarding unconfirmed cleanup state."""
    closed = await _close_recovery_broker()
    if closed:
        logger.info(
            f"✅ RabbitMQ connection closed. Will check for new messages every {QUEUE_CHECK_INTERVAL}s",
            QUEUE_CHECK_INTERVAL=QUEUE_CHECK_INTERVAL,
        )
    return closed


async def close_database_after_broker_drain() -> bool:
    """Close the pool and release its admission budget only after broker drain."""
    global connection_pool, write_admission

    if not await close_rabbitmq_connection():
        logger.error("❌ Keeping PostgreSQL pool and write admission open because RabbitMQ callback drain is unconfirmed")
        return False

    # The shared runtime tracks complete callback lifetimes as well as SQL holders
    # and waiters; a timeout preserves the work and keeps its pool/budget alive.
    admission = write_admission
    if admission is not None and not await admission.drain(timeout=CONSUMER_CANCEL_TIMEOUT):
        logger.error("❌ Keeping PostgreSQL pool and write admission open because delivery callbacks did not drain")
        return False

    try:
        if connection_pool:
            await connection_pool.close()
            logger.info("✅ Async connection pool closed")
    except Exception as exc:
        logger.warning("⚠️ Error closing connection pool; retaining write admission", error=type(exc).__name__)
        return False

    connection_pool = None
    write_admission = None
    return True


async def check_all_consumers_idle() -> bool:
    """Check if all consumers are cancelled (idle) AND all files completed.

    A type waiting out a terminal retry is not idle: its marker is still queued, and its resume
    task will resubscribe on the open connection.
    """
    return len(consumer_tags) == 0 and len(DATA_TYPES) == len(completed_files) and not terminal_retry_tasks


async def check_consumers_unexpectedly_dead() -> bool:
    """Check if the loader holds no consumers while file work remains.

    Nothing else re-attaches a loader in this state: the hourly check only serves one
    whose files all completed. That holds even if no message was ever processed, as
    after a failed recovery on a loader still waiting for its first extraction.

    Returns:
        True if consumers must be re-established
    """
    no_active_consumers = len(consumer_tags) == 0
    # A type paused for a backed-off terminal retry did not die; its own task resumes it.
    files_incomplete = any(t not in completed_files and not terminal_retry_pending(t) for t in DATA_TYPES)

    return no_active_consumers and files_incomplete and not shutdown_requested


async def lost_consumer_types() -> set[str]:
    """Data types whose tracked consumer no longer exists on its delivery channel.

    aiormq removes a tag from ``Channel.consumers`` when the broker's basic.cancel
    arrives, as it does for a delivery-acknowledgement timeout on a quorum queue, and a
    reopened channel starts without its tags. That table is therefore fed by the frames
    themselves. Do not ask the broker through ``active_channel.declare_queue(passive=True)``
    instead: ``RobustChannel`` answers that from its cache for any queue it already knows,
    so ``consumer_count`` is the value from before ``consume()`` and is always 0.

    aio-pika re-subscribes the same tags by itself within seconds, so recovering on the
    first sighting would close a connection that is already healing and requeue its
    in-flight deliveries. Only a tag missing on two consecutive checks is lost, except that a
    channel the client reports closed is lost at once. Types whose file completed are not
    watched: their consumers are cancelled on purpose.

    Each type is judged on its own channel, so one type's loss names only that type.
    """
    global suspected_lost_tags

    if not consumer_tags or shutdown_requested:
        suspected_lost_tags = set()
        return set()

    watched = {data_type: tag for data_type, tag in consumer_tags.items() if data_type not in completed_files}
    closed: set[str] = set()
    missing: dict[str, str] = {}
    for data_type, tag in consumer_tags.items():
        channel = delivery_channels.get(data_type, active_channel)
        if channel is None:
            continue
        if getattr(channel, "is_closed", False) is True:
            closed.add(data_type)
            continue
        if data_type not in watched:
            continue
        try:
            delivery_channel = await asyncio.wait_for(channel.get_underlay_channel(), timeout=CONSUMER_CANCEL_TIMEOUT)
            if tag not in delivery_channel.consumers:
                missing[data_type] = tag
        except Exception as exc:
            logger.warning("⚠️ Delivery channel is unavailable", data_type=data_type, error_type=type(exc).__name__)
            missing[data_type] = tag

    lost = {data_type for data_type, tag in missing.items() if tag in suspected_lost_tags}
    suspected_lost_tags = set(missing.values())
    return lost | closed


async def consumers_lost_at_broker() -> bool:
    """Whether any tracked consumer is gone from its delivery channel; see :func:`lost_consumer_types`."""
    return bool(await lost_consumer_types())


async def _recover_data_type(data_type: str) -> bool:
    """Re-establish one type's consumer on a fresh channel, leaving every other type consuming.

    Returns False when the old channel cannot be confirmed closed or the new consumer cannot start,
    so the caller falls back to rebuilding the whole connection.
    """
    # The same gate as _recover_consumers: a paused or not-ready durable refresh keeps every consumer
    # closed on purpose, and a restarted one would be handed terminals it can only requeue.
    if durable_refresh_active and (durable_refresh_paused or not durable_refresh_ready):
        return False
    old_channel = delivery_channels.pop(data_type, None)
    old_tag = consumer_tags.get(data_type)
    if old_channel is not None:
        try:
            await asyncio.wait_for(old_channel.close(), timeout=CONSUMER_CANCEL_TIMEOUT)
        except Exception as exc:
            if getattr(old_channel, "is_closed", False) is not True:
                delivery_channels[data_type] = old_channel
                logger.warning("⚠️ Could not close the lost consumer's channel", data_type=data_type, error_type=type(exc).__name__)
                return False
    if old_tag is not None:
        consumer_tags.pop(data_type, None)
        telemetry.record_consumer_stopped()
    if active_connection is None:
        return False
    try:
        consumer_tags[data_type] = await _start_consumer(data_type)
    except Exception as exc:
        logger.error("❌ Could not restart the consumer on a new channel", data_type=data_type, error_type=type(exc).__name__)
        delivery_channels.pop(data_type, None)
        return False
    telemetry.record_consumer_started()
    last_message_time[data_type] = time.time()
    logger.info("✅ Restarted consumer on its own channel", data_type=data_type)
    return True


def types_awaiting_marker() -> list[str]:
    """Types whose file is done and whose consumer is cancelled, but whose extraction_complete is not settled."""
    return [t for t in DATA_TYPES if t in completed_files and t not in consumer_tags and t not in extraction_signalled]


async def queue_depth(data_type: str) -> int | None:
    """Return the messages ready on one type's queue, or None if the broker cannot say.

    A new channel, because a passive declare reads the live count only on a channel that does
    not know the queue yet.
    """
    connection = active_connection
    if connection is None:
        return None
    channel = None
    try:
        channel = await connection.channel()
        declared = await channel.declare_queue(name=catalog_queue_name(AMQP_CONSUMER_NAME, data_type), passive=True, robust=False)
        return int(declared.declaration_result.message_count)
    except Exception as error:
        logger.warning("⚠️ Could not read the queue depth", data_type=data_type, error_type=type(error).__name__)
        return None
    finally:
        if channel is not None:
            with contextlib.suppress(Exception):
                await channel.close()


async def recover_parked_markers() -> bool:
    """Resubscribe, one type at a time, any type whose extraction_complete is queued with no consumer.

    The consumer is cancelled CONSUMER_CANCEL_DELAY after file_complete to hold nothing while the
    other files run, but the extractor publishes extraction_complete only after the last file. This
    restarts a type's consumer the moment its marker is queued instead of waiting for the idle
    reconnect, and leaves every other type, and the cancellation bound, untouched: the consumer
    cancels again CONSUMER_CANCEL_DELAY after the marker is settled.
    """
    pending = types_awaiting_marker()
    if not pending or shutdown_requested:
        return False
    if durable_refresh_active and (durable_refresh_paused or not durable_refresh_ready):
        return False
    if active_connection is None:
        # Every consumer is cancelled and the transport is closed: the full probe reconnects and
        # restarts consumption when a queue holds anything.
        await _recover_consumers()
        return True
    resumed = False
    for data_type in pending:
        depth = await queue_depth(data_type)
        # A type paused for a backed-off terminal retry is parked on purpose; its own task resumes it.
        if not depth or data_type in consumer_tags or terminal_retry_pending(data_type) or active_connection is None:
            continue
        try:
            consumer_tags[data_type] = await _start_consumer(data_type)
        except Exception as exc:
            logger.error("❌ Could not resubscribe to a parked extraction_complete", data_type=data_type, error_type=type(exc).__name__)
            delivery_channels.pop(data_type, None)
            continue
        telemetry.record_consumer_started()
        last_message_time[data_type] = time.time()
        resumed = True
        logger.info("📬 Resubscribed to deliver a parked terminal signal", data_type=data_type, queued=depth)
    return resumed


async def periodic_queue_checker() -> None:
    """Periodically check queue health and recover from stuck states.

    This task handles two scenarios:
    1. Normal idle state: All files completed, check for new messages periodically
    2. Stuck state: Consumers died unexpectedly, need immediate recovery

    The stuck state check runs frequently (every STUCK_CHECK_INTERVAL seconds) to
    detect and recover quickly. The normal idle check runs at QUEUE_CHECK_INTERVAL.
    """

    last_full_check = 0.0  # Track when we last did a full queue check
    last_stuck_check = time.monotonic()

    while not shutdown_requested:
        try:
            # Tick fast only while a terminal marker may be parked on a cancelled consumer.
            await asyncio.sleep(min(STUCK_CHECK_INTERVAL, MARKER_CHECK_INTERVAL) if types_awaiting_marker() else STUCK_CHECK_INTERVAL)
            if durable_refresh_active and (durable_refresh_paused or not durable_refresh_ready):
                continue

            if consumer_cancellation_failed:
                # Preserve uncertain tags until the delivery channel is confirmed closed.
                # A timeout cannot satisfy the ordinary zero-tag recovery predicate.
                if await _reset_durable_broker():
                    await _recover_consumers()
                continue

            await recover_parked_markers()

            # Everything below keeps its own STUCK_CHECK_INTERVAL cadence: it confirms a lost
            # consumer only on two consecutive looks, which a faster tick would shorten.
            if time.monotonic() - last_stuck_check < STUCK_CHECK_INTERVAL:
                continue
            last_stuck_check = time.monotonic()

            current_time = time.time()

            lost_types = await lost_consumer_types()
            if lost_types:
                logger.error(
                    "❌ Consumers are gone from their delivery channel and did not come back. Re-establishing consumption...",
                    lost_types=sorted(lost_types),
                    active_consumers=len(consumer_tags),
                    completed_files=list(completed_files),
                )
                # Only the lost types move to new channels. The rest keep consuming, and their
                # in-flight deliveries are not requeued by a connection close.
                if all([await _recover_data_type(data_type) for data_type in sorted(lost_types)]):
                    continue
                await _recover_consumers()
                continue

            # Check for stuck state (consumers died but work remains)
            if await check_consumers_unexpectedly_dead():
                logger.warning(
                    "⚠️ Detected stuck state: consumers died but files not completed. Attempting recovery...",
                    active_consumers=len(consumer_tags),
                    completed_files=list(completed_files),
                    message_counts=message_counts,
                )
                await _recover_consumers()
                continue

            # Normal idle check: only run at QUEUE_CHECK_INTERVAL
            time_since_last_check = current_time - last_full_check
            if time_since_last_check < QUEUE_CHECK_INTERVAL:
                continue

            # Only do full queue check if no active consumers and connection is closed
            if active_connection or len(consumer_tags) > 0:
                continue

            last_full_check = current_time
            logger.info("🔄 Checking all queues for new messages...")
            await _recover_consumers()

        except asyncio.CancelledError:
            logger.info("🛑 Queue checker task cancelled")
            break
        except Exception as e:
            logger.error("❌ Error in periodic queue checker", error=str(e))
            # Continue running despite errors


async def _close_recovery_broker() -> bool:
    """Retain retryable transport state until broker closure is confirmed."""
    global active_connection, active_channel, queues, consumer_cancellation_failed

    connection, channel = active_connection, active_channel
    if connection is None and channel is None and not delivery_channels:
        if consumer_tags:
            consumer_cancellation_failed = True
            logger.error("❌ Cannot confirm recovery cleanup without the tagged transport")
            return False
        return True

    channels = [*delivery_channels.values(), *([channel] if channel is not None else [])]
    channel_closed = not channels
    try:
        if channels:
            channel_closed = True
            for open_channel in channels:
                try:
                    await asyncio.wait_for(open_channel.close(), timeout=CONSUMER_CANCEL_TIMEOUT)
                except Exception as exc:
                    channel_closed = False
                    logger.warning("⚠️ Recovery channel close failed", error_type=type(exc).__name__)
        if connection is not None:
            # Connection closure also confirms all of its channels and consumers stopped.
            await asyncio.wait_for(connection.close(), timeout=CONSUMER_CANCEL_TIMEOUT)
        elif not channel_closed:
            consumer_cancellation_failed = True
            return False
    except asyncio.CancelledError:
        consumer_cancellation_failed = True
        raise
    except Exception as exc:
        consumer_cancellation_failed = True
        logger.warning("⚠️ Recovery connection close failed", error_type=type(exc).__name__)
        return False

    active_connection = None
    active_channel = None
    delivery_channels.clear()
    queues = {}
    for _ in range(len(consumer_tags)):
        telemetry.record_consumer_stopped()
    consumer_tags.clear()
    consumer_cancellation_failed = False
    return True


async def _recover_consumers() -> None:
    """Recover consumers by reconnecting to RabbitMQ and restarting consumption.

    This function handles the actual recovery logic for both:
    - Normal recovery after idle period
    - Emergency recovery after unexpected consumer death
    """
    global active_connection, active_channel, queues, idle_mode, consumer_cancellation_failed

    if durable_refresh_active and (durable_refresh_paused or not durable_refresh_ready):
        return

    # Never create replacement consumers while the old transport is unconfirmed.
    if not await _close_recovery_broker():
        return

    # Own the temporary transport immediately, including a failed channel-open path.
    try:
        active_connection = await rabbitmq_manager.connect()
        active_channel = await active_connection.channel()
    except asyncio.CancelledError:
        consumer_cancellation_failed = True
        raise
    except Exception as e:
        logger.error("❌ Failed to connect to RabbitMQ for recovery", error_type=type(e).__name__)
        await _close_recovery_broker()
        return

    temp_channel = active_channel
    try:
        # Check each queue for pending messages
        queues_with_messages = []
        for data_type in DATA_TYPES:
            queue_name = catalog_queue_name(AMQP_CONSUMER_NAME, data_type)

            # A passive declare reads the live count only on a channel that does not know the
            # queue yet, and robust=False keeps it that way and out of aio-pika's restore list.
            declared_queue = await temp_channel.declare_queue(name=queue_name, passive=True, robust=False)

            if declared_queue.declaration_result.message_count > 0:
                queues_with_messages.append((data_type, declared_queue.declaration_result.message_count))

        # An empty queue does not mean the work is done: the extractor may simply not have
        # published yet. Only a loader whose files all completed may stay disconnected.
        incomplete_types = [data_type for data_type in DATA_TYPES if data_type not in completed_files]
        if queues_with_messages or incomplete_types:
            if queues_with_messages:
                logger.info(
                    "📬 Found messages in queues, restarting consumers",
                    queues=queues_with_messages,
                    total_messages=sum(count for _, count in queues_with_messages),
                )
            else:
                logger.info("🔌 Queues are empty but files are incomplete, restarting consumers", incomplete_types=incomplete_types)

            # Re-establish full connection and start consuming

            # Set QoS - scale with batch_size in batch mode, couple to the PostgreSQL
            # pool capacity in non-batch mode (see channel_prefetch).
            prefetch_count = channel_prefetch()
            await active_channel.set_qos(prefetch_count=prefetch_count, global_=False)

            # Declare per-data-type fanout exchanges and consumer-owned queues
            queues = {}
            for data_type in DATA_TYPES:
                exchange_name = catalog_exchange_name(data_type)
                queue_name = catalog_queue_name(AMQP_CONSUMER_NAME, data_type)
                dlx_name = catalog_dead_letter_exchange_name(AMQP_CONSUMER_NAME, data_type)
                dlq_name = catalog_dead_letter_queue_name(AMQP_CONSUMER_NAME, data_type)

                # Declare fanout exchange (must match extractor)
                exchange = await active_channel.declare_exchange(
                    exchange_name,
                    AMQP_EXCHANGE_TYPE,
                    durable=True,
                    auto_delete=False,
                )

                # Declare consumer-owned dead-letter exchange
                dlx_exchange = await active_channel.declare_exchange(
                    dlx_name,
                    AMQP_EXCHANGE_TYPE,
                    durable=True,
                    auto_delete=False,
                )

                # Declare DLQ (classic queue for dead letters)
                dlq = await active_channel.declare_queue(
                    auto_delete=False,
                    durable=True,
                    name=dlq_name,
                    arguments={"x-queue-type": "classic"},
                )
                await dlq.bind(dlx_exchange)

                # Declare main quorum queue with consumer-owned DLX
                queue_args = {
                    "x-queue-type": "quorum",
                    "x-dead-letter-exchange": dlx_name,
                    "x-delivery-limit": 20,
                }
                queue = await active_channel.declare_queue(
                    auto_delete=False,
                    durable=True,
                    name=queue_name,
                    arguments=queue_args,
                )
                await queue.bind(exchange)
                queues[data_type] = queue

            # Start consumers for ALL data types lacking one — not just those
            # with a current backlog. A type whose queue was empty at the
            # passive-declare instant still needs a consumer; otherwise messages
            # that arrive later are never consumed, because once active_connection
            # is set and consumer_tags is non-empty both periodic recovery routes
            # are permanently gated off, silently starving that data type.
            pending_counts = dict(queues_with_messages)
            for data_type in DATA_TYPES:
                # A type paused for a backed-off terminal retry stays paused; its own task resumes it.
                if data_type in queues and data_type not in consumer_tags and not terminal_retry_pending(data_type):
                    consumer_tag = await _start_consumer(data_type)
                    consumer_tags[data_type] = consumer_tag
                    telemetry.record_consumer_started()
                    # Re-arm backlogged types now; a later first record also resets
                    # completion for types whose queues are currently empty.
                    if data_type in pending_counts:
                        completed_files.discard(data_type)
                    last_message_time[data_type] = time.time()
                    logger.info(
                        f"✅ Started consumer for {data_type}",
                        data_type=data_type,
                        pending_messages=pending_counts.get(data_type, 0),
                    )

            logger.info(
                "✅ Recovery complete - consumers restarted",
                active_consumers=list(consumer_tags.keys()),
            )
            # Clear idle mode since we have active consumers again
            idle_mode = False
            # Don't close temp_connection since we're using it as active_connection
        else:
            logger.info("⏳ No messages in any queue and all files complete, connection remains closed")
            await _close_recovery_broker()

    except asyncio.CancelledError:
        # Cancellation can interrupt an RPC after the broker acted; keep retry state.
        consumer_cancellation_failed = True
        raise
    except Exception as e:
        logger.error("❌ Error during consumer recovery", error_type=type(e).__name__)
        await _close_recovery_broker()


async def dead_letters_waiting(data_type: str) -> int | None:
    """Return how many dead letters the broker holds for one type, or None if it cannot say.

    The broker is the only record that survives a restart and sees its own delivery_limit
    dead-letters, which never reach this process. A new channel, because a passive declare
    reads the live count only on a channel that does not know the queue yet.
    """
    connection = active_connection
    if connection is None:
        return None
    channel = None
    try:
        channel = await connection.channel()
        dlq = await channel.declare_queue(
            name=catalog_dead_letter_queue_name(AMQP_CONSUMER_NAME, data_type),
            passive=True,
            robust=False,
        )
        return int(dlq.declaration_result.message_count)
    except Exception as error:
        logger.warning("⚠️ Could not read the dead-letter queue", data_type=data_type, error_type=type(error).__name__)
        return None
    finally:
        if channel is not None:
            with contextlib.suppress(Exception):
                await channel.close()


def is_terminal_marker(body: bytes) -> bool:
    """Whether a message body is a `file_complete` or `extraction_complete` marker.

    A body that cannot be read may have been a record, so it is not a marker.
    """
    try:
        data = loads(body)
    except Exception:
        return False
    return isinstance(data, dict) and data.get("type") in ("file_complete", "extraction_complete")


async def only_markers_waiting(data_type: str, waiting: int) -> bool:
    """Return whether all `waiting` dead letters of one type are terminal markers.

    A refused marker names no row, so nothing went unrefreshed because of it. The queue is read
    without consuming it: each message is fetched unacknowledged up to the first one that is not a
    marker, and then all of them are put back in their places. Anything unclear (a broker error, more
    markers than `MARKER_PEEK_LIMIT`, a queue that ended early because someone else holds the
    rest) is False, which keeps the veto.
    """
    connection = active_connection
    if connection is None or waiting > MARKER_PEEK_LIMIT:
        return False
    channel = None
    try:
        # A channel of its own, because closing it is what puts every fetched message back.
        channel = await connection.channel()
        dlq = await channel.declare_queue(
            name=catalog_dead_letter_queue_name(AMQP_CONSUMER_NAME, data_type),
            passive=True,
            robust=False,
        )
        markers = 0
        while markers <= MARKER_PEEK_LIMIT:
            message = await dlq.get(no_ack=False, fail=False)
            if message is None:
                return markers >= waiting
            if not is_terminal_marker(message.body):
                return False
            markers += 1
        return False
    except Exception as error:
        logger.warning("⚠️ Could not read the dead letters", data_type=data_type, error_type=type(error).__name__)
        return False
    finally:
        if channel is not None:
            with contextlib.suppress(Exception):
                await channel.close()


async def purge_veto_reason(data_type: str, data: dict[str, Any]) -> str | None:
    """Return why this type's purge must not run for this extraction, or None if it may.

    A dead-lettered record that is still in the dump never had its row refreshed, so a purge
    would delete a current record beyond the DLQ. Dead letters left unreplayed keep vetoing
    until an operator replays or clears them: see docs/operations.md. A refused terminal marker
    is not a record, so a queue that holds only markers does not veto.
    """
    if batch_processor is not None and batch_processor.had_dlq_nacks(data_type):
        return "records were dead-lettered this run"
    waiting = await dead_letters_waiting(data_type)
    if waiting is None:
        return "the dead-letter queue could not be read"
    if waiting > 0:
        if not await only_markers_waiting(data_type, waiting):
            return f"{waiting} dead letters are waiting"
        logger.info(
            "🏁 Only refused terminal markers are in the dead-letter queue, so they do not hold up the stale row purge",
            data_type=data_type,
            markers=waiting,
        )
    version = extraction_latch_key(data)
    if connection_pool is None or extraction_latch is None or version is None:
        return None
    try:
        vetoed = await purge_was_vetoed(connection_pool, extraction_latch, version, data_type)
    except Exception as error:
        logger.warning("⚠️ Could not read the recorded purge veto", data_type=data_type, error_type=type(error).__name__)
        return "the recorded veto could not be read"
    return "an earlier delivery of this signal was vetoed" if vetoed else None


async def persist_purge_veto(data_type: str, data: dict[str, Any]) -> bool:
    """Record a veto on the latch. False means the signal must go back rather than be acked."""
    version = extraction_latch_key(data)
    if connection_pool is None or extraction_latch is None or version is None:
        return True
    try:
        admission = write_admission
        if admission is None:
            raise DatabaseUnavailableError("Write admission not initialized")
        async with admission.slot():
            with postgres_writes.track(data_type):
                await record_purge_veto(connection_pool, extraction_latch, version, data_type)
    except Exception as error:
        logger.error("❌ Could not record the purge veto — requeueing terminal signal", data_type=data_type, error_type=type(error).__name__)
        return False
    return True


async def report_purge_vetoes(data_type: str) -> None:
    """Report how many extractions in a row vetoed this type's purge, and shout at the threshold.

    One veto followed by a clean purge is normal. A record rejected in every dump is not: its
    veto protects a live row, but stale rows then never clear. Reporting must not hold up the
    signal, so a failure here is only logged.
    """
    admission = write_admission
    if connection_pool is None or extraction_latch is None or admission is None:
        return
    try:
        async with admission.slot():
            consecutive = await consecutive_purge_vetoes(connection_pool, extraction_latch, data_type)
    except Exception as error:
        logger.warning("⚠️ Could not count consecutive purge vetoes", data_type=data_type, error_type=type(error).__name__)
        return
    telemetry.record_purge_consecutive_vetoes(data_type, consecutive)
    if consecutive >= PURGE_VETO_ALERT_RUNS:
        logger.error(
            "🚨 Stale-row purge vetoed on consecutive extractions, so stale rows are not clearing: see docs/operations.md",
            data_type=data_type,
            consecutive=consecutive,
        )


def record_persistence() -> PostgreSQLRecordPersistence:
    """Return the record persistence for the running pool and seen-list mode."""
    return PostgreSQLRecordPersistence(
        connection_pool,
        logger,
        PURGE_MAX_DELETE_FRACTION,
        media_for_release,
        seen_mode,
        seen_min_fraction,
        version_guard=version_guard,
        alias_tally=alias_tally,
        completion_latch=extraction_latch,
    )


async def purge_stale_rows(data_type: str, started_at: str, record_count: int | None = None) -> str | None:
    """Delete rows not refreshed by the current extraction when safe.

    Returns why a seen-mode guard skipped the purge, which the caller records as a veto.
    """
    if connection_pool is None:
        return None
    admission = write_admission
    if admission is None:
        raise DatabaseUnavailableError("Write admission not initialized")
    async with admission.slot():
        return await record_persistence().purge_stale_rows(data_type, started_at, record_count)


async def keep_seen_lists() -> list[str]:
    """Re-open every seen list whose registry row is gone, once. Never raises.

    PostgreSQL empties unlogged relations, the lists and their registry alike, on crash recovery,
    an immediate shutdown, a restore or a botched upgrade. Re-opening only at the type's next
    terminal signal cost lux's whole December reload: the next extraction had begun by then. See
    `tableinator.seen_list.reopen_lost_lists` for why a re-open can never make a list intact for
    an extraction that was already running.
    """
    if connection_pool is None or not seen_mode.appends:
        return []
    admission = write_admission
    if admission is None:
        return []
    try:
        async with admission.slot():
            return await reopen_lost_lists(connection_pool, logger)
    except Exception as error:
        logger.error("❌ Could not check the seen lists' registry", error_type=type(error).__name__)
        return []


async def seen_list_keeper() -> None:
    """Run `keep_seen_lists` every `seen_keeper_interval` seconds, for the process's lifetime."""
    while not shutdown_requested:
        await asyncio.sleep(seen_keeper_interval)
        await keep_seen_lists()


async def start_seen_list(data_type: str, started_at: str) -> None:
    """Restart the type's seen list after its extraction settled without a purge (a veto)."""
    if connection_pool is None or not seen_mode.appends:
        return
    admission = write_admission
    if admission is None:
        return
    async with admission.slot():
        await record_persistence().start_seen_list(data_type, started_at)


def make_data_handler(
    data_type: str,
) -> Any:
    """Create a per-data-type message handler that injects data_type context."""

    async def handler(message: AbstractIncomingMessage) -> None:
        admission = write_admission
        if admission is None:
            raise DatabaseUnavailableError("Write admission not initialized")
        async with admission.handler():
            await on_data_message(message, data_type)

    return handler


async def on_data_message(message: AbstractIncomingMessage, data_type: str) -> None:
    """Process one delivery inside its CONSUMER span.

    The span is opened from the message's own ``traceparent`` header, so this service's
    work continues the trace the extractor started when it published the record rather
    than starting a fresh one. A delivery that carries no readable context starts a new
    trace instead of failing (see tableinator.telemetry.consume_span).

    In batch mode the span closes as soon as the record is queued -- the write happens
    later, in whatever batch it lands in -- so the delivery is carried forward as a span
    LINK on that batch's ``flush postgresql {entity}`` span rather than as a parent.
    """
    with telemetry.consume_span(data_type, getattr(message, "headers", None)) as span:
        await _process_data_message(message, data_type, span)


class TerminalRecorder(Protocol):
    """The per-delivery callback that records a delivery's terminal outcome once."""

    def __call__(self, outcome: str, error_type: str | None = None) -> None: ...


class _PurgeOutcome(NamedTuple):
    """What the stale-row purge step of an ``extraction_complete`` decided."""

    ok: bool
    error_type: str | None
    vetoed: bool


class _RefreshOutcome(NamedTuple):
    """What the derived-relation refresh step of an ``extraction_complete`` decided."""

    ok: bool
    error_type: str | None
    durable_handoff_failed: bool


async def _purge_for_extraction(data: dict[str, Any], data_type: str) -> _PurgeOutcome:
    """Purge stale rows for ``data_type``, or record a veto instead, before the terminal signal is recorded."""
    # Purge stale rows from prior extractions, unless a record of this type is in the
    # DLQ: it was never upserted, so its row's updated_at was never refreshed and would
    # otherwise look stale and get purged. The veto is written to the latch first, so it
    # holds for a redelivery of this signal and can be counted across dumps.
    purge_ok = True
    purge_error_type: str | None = None
    veto_reason = await purge_veto_reason(data_type, data)
    purge_vetoed = veto_reason is not None
    if purge_vetoed:
        logger.warning(
            "⚠️ Skipping stale row purge — some dump-present rows may not have been refreshed",
            data_type=data_type,
            reason=veto_reason,
        )
        purge_ok = await persist_purge_veto(data_type, data)
        if purge_ok:
            await start_seen_list(data_type, data.get("started_at", ""))
        else:
            purge_error_type = "purge_veto_unrecorded"
    elif connection_pool is not None:
        seen_veto: str | None = None
        try:
            record_counts = data.get("record_counts", {})
            seen_veto = await purge_stale_rows(
                data_type,
                data.get("started_at", ""),
                record_counts.get(data_type),
            )
        except Exception as purge_exc:
            logger.error(
                "❌ Purge failed, requeueing extraction_complete for a backed-off retry",
                data_type=data_type,
                error_type=type(purge_exc).__name__,
                error=str(purge_exc),
            )
            purge_ok = False
            purge_error_type = type(purge_exc).__name__
        if seen_veto is not None:
            # A seen list that is lost or short is recorded exactly like a dead-letter
            # veto, so a redelivery stays vetoed and the consecutive-veto alert counts it.
            # Then the list restarts, so the next extraction has an intact one.
            purge_ok = await persist_purge_veto(data_type, data)
            if purge_ok:
                await start_seen_list(data_type, data.get("started_at", ""))
            else:
                purge_error_type = "purge_veto_unrecorded"
    return _PurgeOutcome(purge_ok, purge_error_type, purge_vetoed)


async def _commit_durable_signal(data: dict[str, Any], data_type: str) -> bool:
    """Commit the durable terminal signal and its job; ``False`` when the commit failed."""
    try:
        admission = write_admission
        if admission is None:
            raise DatabaseUnavailableError("Write admission not initialized")
        async with admission.slot():
            with postgres_writes.track(data_type):
                durable = await record_durable_signal(connection_pool, data.get("version"), data_type, DATA_TYPES)
        logger.info(
            "✅ Derived-refresh signal durably committed before acknowledgement",
            version=durable.version,
            generation=durable.generation,
            scheduled=durable.scheduled,
            superseded=durable.superseded,
            received=sorted(durable.signals),
            closed=list(durable.closed),
        )
    except Exception as refresh_exc:
        logger.error(
            "❌ Durable signal/job commit failed — requeueing terminal signal",
            data_type=data_type,
            error_type=type(refresh_exc).__name__,
        )
        return False
    return True


async def _refresh_inline(data: dict[str, Any], data_type: str, pool: AsyncPostgreSQLPool, latch_relation: LatchRelation) -> tuple[bool, str | None]:
    """Record the extraction signal and run the derived pass inline; ``(ok, error_type)``."""
    global derived_relation_refresh_last_refused

    refresh_ok = True
    refresh_error_type: str | None = None
    async with derived_refresh_lock:
        try:
            version = extraction_latch_key(data)
            if version is None:
                # No version and no started_at. Every such dump would land on one
                # latch row, the first would stamp it refreshed, and every dump
                # after it would read as already done and silently never refresh.
                # Nothing can tell them apart, so nothing is recorded.
                derived_relation_refresh_last_refused = {
                    "at": datetime.now(UTC).isoformat(),
                    "data_type": data_type,
                    "reason": "extraction_complete named no extraction (no version, no started_at)",
                }
                logger.error(
                    "❌ extraction_complete names no extraction (no version, no started_at) — "
                    "recording no signal and refreshing no derived relations",
                    data_type=data_type,
                )
                raise _UnnamedExtraction
            admission = write_admission
            if admission is None:
                raise DatabaseUnavailableError("Write admission not initialized")
            async with admission.slot():
                latch = await record_extraction_signal(pool, latch_relation, version, data_type)
                if latch.should_refresh(DATA_TYPES):
                    await refresh_derived_relations(pool, logger, version, latch_relation)
            if latch.already_refreshed:
                logger.info(
                    "✅ Derived relations were already refreshed for this extraction",
                    data_type=data_type,
                    version=version,
                )
            elif latch.superseded:
                logger.warning(
                    "⏭️ Ignoring a straggler extraction_complete — a later extraction has started",
                    data_type=data_type,
                    version=version,
                )
            else:
                logger.info(
                    "⏳ Deferring the derived-relation refresh until every data type completes",
                    data_type=data_type,
                    version=version,
                    received=sorted(latch.signals),
                    pending=latch.pending(DATA_TYPES),
                )
        except _UnnamedExtraction:
            # Already logged. The delivery is still terminal: the purge ran and
            # this type is complete, and requeueing would only redeliver a
            # message that can never gain a version.
            pass
        except Exception as refresh_exc:
            logger.error(
                "❌ Derived-relation refresh failed, requeueing extraction_complete for a backed-off retry",
                data_type=data_type,
                error_type=type(refresh_exc).__name__,
                error=str(refresh_exc),
            )
            refresh_ok = False
            refresh_error_type = type(refresh_exc).__name__
    return refresh_ok, refresh_error_type


async def _refresh_for_extraction(data: dict[str, Any], data_type: str, purge: _PurgeOutcome) -> _RefreshOutcome:
    """Record the terminal signal, durably or inline, only after this type's purge succeeded."""
    # Record the terminal signal only after this type's purge. Durable mode
    # commits the fourth signal and a scheduled job before ack; its worker
    # then runs the entire derived pass in a separate fenced transaction.
    # Explicit inline rollback still runs that pass before ack and nacks on
    # failure. Both paths use the same latch and refresh implementation.
    if purge.ok and durable_refresh_active:
        if connection_pool is None or not durable_refresh_ready:
            logger.error("❌ Durable refresh schema unavailable — requeueing terminal signal", data_type=data_type)
            return _RefreshOutcome(False, None, True)
        if not await _commit_durable_signal(data, data_type):
            return _RefreshOutcome(False, None, True)
    elif purge.ok and connection_pool is not None and extraction_latch is None:
        logger.warning(
            "⚠️ Skipping the derived-relation refresh — no extraction latch relation is declared",
            data_type=data_type,
        )
    elif purge.ok and connection_pool is not None and extraction_latch is not None:
        ok, error_type = await _refresh_inline(data, data_type, connection_pool, extraction_latch)
        return _RefreshOutcome(ok, error_type, False)
    return _RefreshOutcome(True, None, False)


def report_alias_summary(data_type: str, data: dict[str, Any]) -> None:
    """Write the finished import's one line on identifier aliases, and forget its counts.

    Called once the marker is acked, so a marker that is retried does not repeat the line. The
    extractor's own record count goes beside this process's: a lower `records_counted` means
    part of the import was not counted here, as after a restart in the middle of it.
    """
    version = data.get("version")
    summary = alias_tally.finish(data_type, version if isinstance(version, str) else None)
    if summary is None:
        return
    logger.info(
        "🏷️ Identifier aliases for this import (a conflict is a value an earlier release already holds, which is normal)",
        data_type=data_type,
        version=version,
        aliases=summary.aliases,
        alias_conflicts=summary.conflicts,
        records_counted=summary.records,
        records_extracted=data.get("record_counts", {}).get(data_type),
    )


async def _settle_extraction_complete(
    message: AbstractIncomingMessage,
    data: dict[str, Any],
    data_type: str,
    record_terminal: TerminalRecorder,
    purge: _PurgeOutcome,
    refresh: _RefreshOutcome,
) -> None:
    """Ack the marker once purge and refresh both held; otherwise pause for a backed-off retry."""
    if purge.ok and refresh.ok:
        # extraction_complete is this type's terminal signal, so it must also
        # (re-)mark the type complete. completed_files is otherwise written
        # only by file_complete and ERASED by _recover_consumers for any type
        # whose queue still holds messages — and when the only pending message
        # IS this signal, nothing ever restored the flag. The service then
        # logged "Stalled consumers detected" at ERROR every 30s forever,
        # check_all_consumers_idle() could never return True, and the
        # connection plus four idle consumers were held open until restart.
        # A plain restart between the file_complete ack and this delivery
        # reaches the same terminal state.
        completed_files.add(data_type)
        extraction_signalled.add(data_type)

        # Re-arm cancellation: the file_complete that originally scheduled it
        # was consumed in an earlier session or before recovery.
        if CONSUMER_CANCEL_DELAY > 0 and data_type in queues:
            await schedule_consumer_cancellation(data_type, queues[data_type])

        await message.ack()
        clear_terminal_retry(data_type)
        report_alias_summary(data_type, data)
        # Only now is this process's flag spent; the latch and the DLQ still hold. Cleared any earlier, a failed commit or ack
        # would redeliver this signal with the veto gone, and it would purge rows
        # whose records are still in the DLQ.
        if purge.vetoed and batch_processor is not None:
            batch_processor.reset_dlq_nacks(data_type)
        # After the signal commits, because a clean run counts only once it is recorded.
        await report_purge_vetoes(data_type)
        record_terminal("processed")
    else:
        if refresh.durable_handoff_failed and not await pause_durable_consumers(data_type, ordered_version(data.get("version"))):
            # Cancellation was not confirmed. Closing its channel
            # requeues once; if closure also failed, recovery keeps
            # trying while this delivery remains unsettled.
            record_terminal("failed", "durable_consumer_pause_failed")
            return
        if refresh.durable_handoff_failed:
            # Every consumer is already paused, so this nack cannot hot-loop.
            await message.nack(requeue=True)
        elif not purge.ok:
            await pause_for_terminal_retry(data_type, message, "purge", purge.error_type or "purge_failed")
        else:
            await pause_for_terminal_retry(data_type, message, "refresh", refresh.error_type or "refresh_failed")
        record_terminal("failed", "purge_failed" if not purge.ok else "refresh_failed")


async def _handle_extraction_complete(
    message: AbstractIncomingMessage,
    data: dict[str, Any],
    data_type: str,
    record_terminal: TerminalRecorder,
) -> None:
    """Settle an ``extraction_complete`` marker: flush, validate, purge, refresh, then ack or retry.

    Always settles ``message`` (ack, nack, or the terminal-retry pause) and records the outcome,
    except where a durable consumer pause fails and the delivery is left for recovery.
    """
    global derived_relation_refresh_last_refused

    logger.info(
        "🏁 Received extraction_complete signal",
        data_type=data_type,
        version=data.get("version"),
    )

    # Flush remaining batches for this data type before cleanup. A purge
    # on top of an incomplete drain is actively destructive: the pending
    # messages' rows still carry an old updated_at, so purge_stale_rows
    # would DELETE exactly the records that were about to be refreshed.
    if batch_processor is not None and not await batch_processor.flush_queue(data_type):
        logger.error(
            "❌ Flush incomplete — requeueing extraction_complete instead of purging stale rows",
            data_type=data_type,
        )
        await message.nack(requeue=True)
        record_terminal("failed", "flush_incomplete")
        return

    if durable_refresh_active:
        try:
            ordered_version(data.get("version"))
        except ValueError:
            derived_relation_refresh_last_refused = {
                "at": datetime.now(UTC).isoformat(),
                "data_type": data_type,
                "reason": "durable extraction_complete lacks a valid ordered YYYYMMDD version",
            }
            logger.error("❌ Refusing versionless or unordered terminal extraction signal", data_type=data_type)
            await message.nack(requeue=False)
            record_terminal("failed", "invalid_extraction_version")
            clear_terminal_retry(data_type)
            return

    # A marker whose purge inputs cannot be parsed fails the same way on every delivery,
    # so it is refused to the DLQ like an unordered version above, never requeued: a nack
    # does not spend x-delivery-limit, and it would come straight back forever.
    marker_defect = purge_input_defect(data, data_type)
    if marker_defect is not None:
        derived_relation_refresh_last_refused = {
            "at": datetime.now(UTC).isoformat(),
            "data_type": data_type,
            "reason": marker_defect,
        }
        logger.error("❌ Refusing an extraction_complete that cannot be parsed", data_type=data_type, reason=marker_defect)
        await message.nack(requeue=False)
        record_terminal("failed", "invalid_extraction_marker")
        clear_terminal_retry(data_type)
        return

    purge = await _purge_for_extraction(data, data_type)
    refresh = await _refresh_for_extraction(data, data_type, purge)
    await _settle_extraction_complete(message, data, data_type, record_terminal, purge, refresh)


async def _handle_file_complete(
    message: AbstractIncomingMessage,
    data: dict[str, Any],
    data_type: str,
    record_terminal: TerminalRecorder,
) -> None:
    """Settle a ``file_complete`` marker: drain this type's batches, mark it done, then ack (or requeue)."""
    total_processed = data.get("total_processed", 0)
    logger.info(f"✅ File processing complete for {data_type}! Total records processed: {total_processed}")

    # Flush remaining batches for this data type before cancellation
    if batch_processor is not None and not await batch_processor.flush_queue(data_type):
        # The drain gave up with rows still pending (typically a database
        # outage). Marking the file complete here would cancel the
        # consumer and let purge_stale_rows delete the very rows those
        # pending messages were about to refresh, while the service
        # reports success. Requeue the marker instead — the pending
        # records stay queued and periodic_flush retries them.
        logger.error(
            "❌ Flush incomplete — requeueing file_complete instead of marking the file done",
            data_type=data_type,
        )
        await message.nack(requeue=True)
        record_terminal("failed", "flush_incomplete")
        return

    # Mark complete only after flush to prevent premature idle detection
    completed_files.add(data_type)

    # Schedule consumer cancellation if enabled
    if CONSUMER_CANCEL_DELAY > 0 and data_type in queues:
        await schedule_consumer_cancellation(data_type, queues[data_type])

    await message.ack()
    record_terminal("processed")


async def _validate_record(
    message: AbstractIncomingMessage,
    data: dict[str, Any],
    data_type: str,
    record_terminal: TerminalRecorder,
) -> bool:
    """Dead-letter a record missing a usable id or content hash; ``True`` when it may be written."""
    # Normal message processing - require a non-empty 'id' field.
    # Falsy (not just absent), matching every sibling site: graphinator.py's
    # `if not record.get("id")`, both batch processors' `if not data_id`, and the
    # brainz* consumers. Key-presence alone let `"id": null` through to an INSERT
    # into a NOT NULL PRIMARY KEY, whose deterministic IntegrityError landed in the
    # generic handler and was nacked with requeue=True — burning all 20 redeliveries
    # before dead-lettering — while `"id": ""` silently wrote a junk row keyed on the
    # empty string and acked it as success.
    if not data.get("id"):
        logger.error(
            "❌ Message missing 'id' field",
            data_type=data_type,
            **describe_payload(data, message.body),
        )
        await message.nack(requeue=False)
        record_terminal("failed", "missing_id")
        return False
    # `data_id` is a text column. A number reaches SQL as `varchar = smallint`, a
    # ProgrammingError the shared classifier calls transient, so the record would be retried
    # as an outage instead of dead-lettered (gm-discogs-sql-loader-39ft).
    if not isinstance(data["id"], str):
        logger.error("❌ Message 'id' is not a string", data_type=data_type, id_type=type(data["id"]).__name__)
        await message.nack(requeue=False)
        record_terminal("failed", "invalid_id")
        return False
    # The content hash gates every write. An empty one would be stored and then match the next
    # hashless version, freezing the row, so a record without one is dead-lettered here, ahead
    # of both the batch and non-batch paths (gm-discogs-sql-loader-q90n).
    sha256 = data.get("sha256")
    if not isinstance(sha256, str) or not sha256:
        logger.error("❌ Message missing 'sha256' field", data_type=data_type, id=data["id"])
        await message.nack(requeue=False)
        record_terminal("failed", "missing_hash")
        return False
    # A `dump_version` that is present but cannot order the record would otherwise be read as no
    # version at all, and a changed record would be refused or lost without a word.
    if has_invalid_dump_version(data):
        logger.error(
            "❌ Message 'dump_version' is not a YYYYMMDD date",
            data_type=data_type,
            id=data["id"],
            dump_version_type=type(data["dump_version"]).__name__,
        )
        await message.nack(requeue=False)
        record_terminal("failed", INVALID_DUMP_VERSION)
        return False
    # Readers of the stored document iterate these lists, and the graph writer would derive nothing
    # from one it cannot read, without a word (tableinator.record_shape).
    defects = shape_defects(data)
    if defects:
        logger.error("❌ Message has fields of the wrong shape", data_type=data_type, id=data["id"], fields=defects)
        await message.nack(requeue=False)
        record_terminal("failed", INVALID_SHAPE)
        return False
    return True


async def _hand_off_to_batch(
    processor: PostgreSQLBatchProcessor,
    message: AbstractIncomingMessage,
    data: dict[str, Any],
    data_type: str,
    span: Any,
) -> None:
    """Give a validated record to the batch processor, which owns its ack, nack and requeue from here."""
    accepted = await processor.add_message(
        data_type=data_type,
        data=data,
        ack_callback=message.ack,
        # This delivery's CONSUMER span closes when the handler returns, long
        # before the batch it joined is written, so the flush span links back to
        # it instead of nesting under it.
        span_context=telemetry.span_context_of(span),
        # requeue=False: this callback nacks permanently-invalid input
        # (unknown data_type, missing 'id', normalize failure, poison
        # batch) — send it straight to the DLQ instead of retrying what
        # cannot succeed. Matches the non-batch validation path above.
        # Transient failures are held in memory and retried in-process.
        nack_callback=lambda: message.nack(requeue=False),
        # A delivery held in PostgreSQL backoff past BATCH_MAX_HOLD_S goes back to the
        # broker, which redelivers it later. The engine counts those returns from
        # these headers and dead-letters one past BatchConfig.max_requeues.
        requeue_callback=lambda: message.nack(requeue=True),
        headers=getattr(message, "headers", None),
    )

    # Only update progress tracking when message was actually accepted
    if accepted and data_type in message_counts:
        message_counts[data_type] += 1
        last_message_time[data_type] = time.time()
    return


def _prepare_record(data: dict[str, Any], data_type: str) -> tuple[str, str | None, dict[str, Any]]:
    """Normalise one record for a single-row write; returns ``(data_id, dump_version, data)``."""
    data_id: str = data["id"]
    # An envelope field, never stored in `data` (tableinator.record_version).
    dump_version = take_dump_version(data)

    # Apply consumer-side normalization (year parsing from date strings)
    data = normalize_record(data_type, data)

    # Extract record details for logging
    record_name = None
    if data_type == "artists":
        record_name = data.get("name", "Unknown Artist")
    elif data_type == "labels":
        record_name = data.get("name", "Unknown Label")
    elif data_type == "releases":
        record_name = data.get("title", "Unknown Release")
    elif data_type == "masters":
        record_name = data.get("title", "Unknown Master")

    # Log at debug level to reduce noise
    if record_name:
        logger.debug(
            "🔄 Processing record",
            data_type=data_type[:-1],
            data_id=data_id,
            record_name=record_name,
        )
    else:
        logger.debug("🔄 Processing record", data_type=data_type[:-1], data_id=data_id)
    return data_id, dump_version, data


async def _persist_single_record(
    message: AbstractIncomingMessage,
    data_type: str,
    data_id: str,
    data: dict[str, Any],
    dump_version: str | None,
    span: Any,
) -> None:
    """Write one record through the shared delivery runner, which settles the delivery."""

    # Process record through the shared delivery runner. PostgreSQL policy stays
    # local; the runtime owns the single terminal ack/requeue/reject decision.
    async def persist_record() -> DeliveryResult:
        if connection_pool is None:
            raise DatabaseUnavailableError("Connection pool not initialized")

        persistence = record_persistence()
        admission = write_admission
        if admission is None:
            raise DatabaseUnavailableError("Write admission not initialized")
        async with admission.slot():
            terminal_outcome = await persistence.persist_record(data_type, data_id, data, dump_version=dump_version)
        # A record with no usable `dump_version` is dead-lettered, not acknowledged: its row was not
        # refreshed, and the dead letter is what keeps the purge vetoed across a restart. A record merely
        # older than the stored row (`superseded`) is a normal late replay and is acknowledged.
        if terminal_outcome == UNVERSIONED:
            return DeliveryResult(Settlement.REJECT, terminal_outcome)
        return DeliveryResult(Settlement.ACK, terminal_outcome)

    class DeliveryTelemetryObserver:
        """Bridge the current consumer span and metrics to ``run_delivery``."""

        @contextlib.contextmanager
        def consume(self, _destination: str, _headers: object | None) -> Any:
            yield span

        def settled(self, *, entity: str, result: DeliveryResult, duration_s: float, span: Any) -> None:
            outcome = result.outcome if result.settlement is Settlement.ACK or result.outcome == UNVERSIONED else "failed"
            telemetry.record_message(entity, outcome, duration_s)
            telemetry.record_consumed_message(entity, duration_s, result.error_type)
            if result.error_type is not None:
                telemetry.mark_span_error_type(span, result.error_type)

    async def wait_before_requeue() -> None:
        await outage_backoff.wait()

    result = await run_delivery(
        message,
        persist_record,
        classifier=PostgreSQLFailureClassifier(),
        observer=DeliveryTelemetryObserver(),
        destination=data_type,
        entity=data_type,
        wait_before_requeue=wait_before_requeue,
    )

    if result.settlement is Settlement.ACK:
        # PostgreSQL answered — clear the outage backoff.
        outage_backoff.reset()
        # Increment counter and log progress only after successful DB write and ack
        if data_type in message_counts:
            message_counts[data_type] += 1
            last_message_time[data_type] = time.time()
            if message_counts[data_type] % progress_interval == 0:
                logger.info(
                    "📊 Processed records in PostgreSQL",
                    count=message_counts[data_type],
                    data_type=data_type,
                )
    elif result.outcome == UNVERSIONED:
        # PostgreSQL answered and the delivery is settled; the warning from the write names the record.
        outage_backoff.reset()
    elif result.settlement is Settlement.REQUEUE:
        logger.warning(
            "⚠️ Database connection issue, delivery requeued",
            data_type=data_type,
            error_type=result.error_type,
        )
    else:
        logger.error(
            "❌ Non-retryable data error, nacking without requeue",
            data_type=data_type,
            error_type=result.error_type,
        )


async def _process_data_message(message: AbstractIncomingMessage, data_type: str, span: Any) -> None:
    message_started = time.perf_counter()

    def record_terminal(outcome: str, error_type: str | None = None) -> None:
        """Record this delivery's outcome once it reaches a terminal ack/nack.

        Covers both the domain groovemap.pipeline.messages/.message.duration metrics
        and, since this handler consumes via ``queue.consume`` directly rather than
        through ``common.process_message_with_retry``, the messaging.client.* metrics
        that wrapper would otherwise have emitted for free. A message handed to the
        batch processor (BATCH_MODE) is NOT terminal here — its outcome is recorded by
        batch_processor.py when the batch it lands in actually flushes.
        """
        duration = time.perf_counter() - message_started
        telemetry.record_message(data_type, outcome, duration)
        telemetry.record_consumed_message(data_type, duration, error_type)

    if shutdown_requested:
        # Leave the delivery UNACKED — never nack(requeue=True) here. The
        # consumer is still subscribed at this point, so a requeue is redelivered
        # within milliseconds and nacked again, in a hot loop that nothing ends.
        # Returning without settling lets the connection close requeue them
        # exactly once, which spends one x-delivery-count.
        logger.debug("🛑 Shutdown requested, leaving message unacked for redelivery")
        return

    try:
        data: dict[str, Any] = loads(message.body)

        if data.get("type") not in ("file_complete", "extraction_complete"):
            # The first record of the next extraction re-arms progress/stuck detection
            # and invalidates the previous run's grace-period cancellation timer.
            completed_files.discard(data_type)
            extraction_signalled.discard(data_type)
            pending_cancel = consumer_cancel_tasks.pop(data_type, None)
            if pending_cancel is not None:
                pending_cancel.cancel()

        # Check if this is a file completion message
        if data.get("type") == "file_complete":
            await _handle_file_complete(message, data, data_type, record_terminal)
            return

        # Check if this is an extraction completion message
        if data.get("type") == "extraction_complete":
            await _handle_extraction_complete(message, data, data_type, record_terminal)
            return

        if not await _validate_record(message, data, data_type, record_terminal):
            return

        # If batch mode is enabled, delegate to batch processor
        if BATCH_MODE and batch_processor is not None:
            await _hand_off_to_batch(batch_processor, message, data, data_type, span)
            return

        # Non-batch mode: process individual messages
        data_id, dump_version, data = _prepare_record(data, data_type)

    except Exception as e:
        # The decoder's message can quote the offending bytes, so log the class and size only.
        logger.error(
            "❌ Failed to parse message",
            data_type=data_type,
            error_type=type(e).__name__,
            payload_bytes=len(message.body),
        )
        await message.nack(requeue=False)
        record_terminal("failed", telemetry.error_type_of(e))
        return

    await _persist_single_record(message, data_type, data_id, data, dump_version, span)


BATCH_STALL_REPORT_INTERVAL_S = 15.0


async def batch_stall_reporter() -> None:
    """Publish the stall gauges on a clock, so a stall shows in metrics even when nothing polls /health."""
    while not shutdown_requested:
        await asyncio.sleep(BATCH_STALL_REPORT_INTERVAL_S)
        if batch_processor is not None:
            with contextlib.suppress(Exception):
                batch_processor.report_stall_gauges(BATCH_STALL_S)


async def progress_reporter() -> None:
    global idle_mode

    report_count = 0
    startup_time = time.time()
    last_idle_log = 0.0

    while not shutdown_requested:
        # More frequent reports initially, then every 30 seconds
        if report_count < 3:
            await asyncio.sleep(10)  # First 3 reports every 10 seconds
        else:
            await asyncio.sleep(30)  # Then every 30 seconds
        report_count += 1

        # Skip all logging if all files are complete
        if len(completed_files) == len(DATA_TYPES):
            continue

        total = sum(message_counts.values())
        current_time = time.time()

        # Idle mode detection: no messages received after STARTUP_IDLE_TIMEOUT
        # Idle mode only suppresses reporting - consumers stay connected
        if not idle_mode and total == 0 and (current_time - startup_time) >= STARTUP_IDLE_TIMEOUT:
            idle_mode = True
            last_idle_log = current_time
            logger.info(
                f"😴 No messages received after {STARTUP_IDLE_TIMEOUT}s, entering idle mode. Consumers remain connected, reporting paused.",
                startup_idle_timeout=STARTUP_IDLE_TIMEOUT,
            )
            continue

        # While in idle mode, only log briefly every IDLE_LOG_INTERVAL
        if idle_mode:
            if total > 0:
                # Messages started flowing, exit idle mode
                idle_mode = False
                logger.info("🔄 Messages detected, resuming normal operation")
            elif (current_time - last_idle_log) >= IDLE_LOG_INTERVAL:
                last_idle_log = current_time
                logger.info(
                    "😴 Idle mode - waiting for messages. Consumers connected.",
                )
            continue

        # Check for stalled consumers (skip completed files)
        stalled_consumers = []
        for data_type, last_time in last_message_time.items():
            if data_type not in completed_files and last_time > 0 and (current_time - last_time) > 120:  # No messages for 2 minutes
                stalled_consumers.append(data_type)

        if stalled_consumers:
            logger.error(f"⚠️ Stalled consumers detected: {stalled_consumers}. No messages processed for >2 minutes.")

        # Always show progress, even if no messages processed yet
        # Build progress string with completion emojis
        progress_parts = []
        for data_type in ["artists", "labels", "masters", "releases"]:
            emoji = "✅ " if data_type in completed_files else ""
            progress_parts.append(f"{emoji}{data_type.capitalize()}: {message_counts[data_type]}")

        logger.info(f"📊 PostgreSQL Progress: {total} total messages processed ({', '.join(progress_parts)})")

        # Log current processing state
        if total == 0:
            logger.info("⏳ Waiting for messages to process...")
        elif all(current_time - last_time < 5 for last_time in last_message_time.values() if last_time > 0):
            logger.info("✅ All consumers actively processing")
        elif any(last_time > 0 and 5 < current_time - last_time < 120 for last_time in last_message_time.values()):
            slow_consumers = [dt for dt, lt in last_message_time.items() if lt > 0 and 5 < current_time - lt < 120]
            logger.warning(
                f"⚠️ Slow consumers detected: {slow_consumers}",
                slow_consumers=slow_consumers,
            )

        # Log consumer status
        active_consumers = list(consumer_tags.keys())
        canceled_consumers = [dt for dt in DATA_TYPES if dt not in consumer_tags and dt in completed_files]

        if canceled_consumers:
            logger.info(
                f"🔧 Canceled consumers: {canceled_consumers}",
                canceled_consumers=canceled_consumers,
            )
        if active_consumers:
            logger.info(
                f"✅ Active consumers: {active_consumers}",
                active_consumers=active_consumers,
            )


class StartupFailure(Exception):
    """Startup gave up; ``cli()`` turns this into exit status 1 so Docker restarts the service."""


async def main() -> None:
    global \
        connection_pool, \
        write_admission, \
        config, \
        connection_params, \
        queues, \
        rabbitmq_manager, \
        active_connection, \
        active_channel, \
        connection_check_task, \
        batch_processor, \
        extraction_latch, \
        durable_refresh_active, \
        durable_refresh_ready, \
        durable_refresh_worker_task, \
        durable_refresh_recovery_task, \
        durable_refresh_paused, \
        seen_mode, \
        version_guard, \
        seen_min_fraction, \
        seen_keeper_interval

    # Set up signal handlers for graceful shutdown
    reset_shutdown_clock()
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    setup_logging(SERVICE_NAME, log_file=LOG_PATH)
    setup_telemetry(OTEL_SERVICE_NAME)
    # Sample this loop's scheduling delay into groovemap.runtime.event_loop.lag. It has to
    # be started from the running loop, so it belongs here and not next to setup_telemetry
    # in a module-level bootstrap; shutdown_telemetry() cancels it. Returns None -- and
    # logs one line -- whenever there is nothing to sample into, so no result to check.
    start_event_loop_monitor()
    logger.info("🚀 Starting GrooveMap discogs-sql-loader with PostgreSQL connection pooling")

    # Read and validate every setting before the start-up delay. The delay exists to let
    # dependencies come up, so it only applies to a valid configuration; a misconfigured
    # container fails at once with the same message and exit code. Nothing here connects.
    # Initialize configuration
    try:
        config = TableinatorConfig.from_env()
    except ValueError as e:
        logger.error("❌ Configuration error", error=str(e))
        raise StartupFailure("configuration error") from e

    try:
        startup_delay = int(os.environ.get("STARTUP_DELAY", "5"))
    except ValueError as e:
        logger.error("❌ Configuration error", error=str(e))
        raise StartupFailure("configuration error") from e
    durable_refresh_active = os.environ.get("DERIVED_REFRESH_MODE", "durable").lower() != "inline"
    try:
        requested_seen_mode = configured_mode()
        seen_min_fraction = configured_min_fraction()
        seen_keeper_interval = configured_keeper_interval()
    except ValueError as e:
        logger.error("❌ Invalid reload seen-list configuration", error=str(e))
        raise StartupFailure("invalid reload seen-list configuration") from e
    try:
        writer_capacity = writer_admission_capacity(config.postgres_pool_max_size, durable_refresh=durable_refresh_active)
    except ValueError as e:
        logger.error("❌ Invalid PostgreSQL writer admission capacity", error=str(e), configured_pool_max=config.postgres_pool_max_size)
        raise StartupFailure("invalid PostgreSQL writer admission capacity") from e

    # Add startup delay for dependent services
    if startup_delay > 0:
        logger.info(
            f"⏳ Waiting {startup_delay} seconds for dependent services to start...",
            startup_delay=startup_delay,
        )
        await asyncio.sleep(startup_delay)

    # A previous lifespan with an unconfirmed broker close may still have
    # callbacks using its pool budget. Never create a competing budget/pool.
    if connection_pool is not None or isinstance(write_admission, WriteAdmission):
        raise StartupFailure("previous PostgreSQL writer lifespan did not drain")

    # Start health server
    health_server = HealthServer(config.health_port, get_health_data)
    health_server.start_background()
    logger.info(f"🏥 Health server started on port {config.health_port}", health_port=config.health_port)

    # Parse host and port from address (POSTGRES_HOST may embed a port, e.g. a pooler)
    host, port = parse_postgres_host_port(config.postgres_host)

    # Set connection parameters
    connection_params = {
        "host": str(host),
        "port": int(port),
        "dbname": str(config.postgres_database),
        "user": str(config.postgres_username),
        "password": str(config.postgres_password),
    }

    # Initialize async resilient connection pool for concurrent access.
    # Writes go through the BatchProcessor, whose semaphore (max_concurrent_flushes)
    # caps simultaneous PostgreSQL flushes — so a small pool is sufficient and keeps
    # the service within the shared PgBouncer backend budget (see resolve_postgres_pool_sizes).
    try:
        connection_pool = AsyncPostgreSQLPool(
            connection_params=connection_params,
            max_connections=config.postgres_pool_max_size,
            min_connections=config.postgres_pool_min_size,
            max_retries=5,
            health_check_interval=30,
        )
        await connection_pool.initialize()
        # One loop-owned budget bounds entity handlers, batch flushes, and purges.
        # Durable mode subtracts the refresh transaction, lease heartbeat, and
        # health sampler reservations so those controls can still acquire connections.
        write_admission = WriteAdmission(writer_capacity)
        logger.info("🐘 Connected to PostgreSQL with async resilient connection pool")
        # gm-discogs-sql-loader-2eg.3: resolve the declared extraction latch relation once,
        # read-only. A miss is a logged degraded mode, never a reason to create the table.
        extraction_latch = await probe_latch_relation(connection_pool, logger)
        # gm-discogs-sql-loader-g77f: read-only as well. Without the schema the loader touches.
        schema_present = requested_seen_mode is not SeenMode.TOUCH and await probe_seen_lists(connection_pool, logger)
        seen_mode = effective_mode(requested_seen_mode, schema_present, logger)
        # gm-discogs-sql-loader-xiyf: read-only too, and before any consumer starts. Without the
        # column the guard stays off and the writes name no such column.
        version_guard = await probe_dump_version_columns(connection_pool, logger)
        # A reset while this service was down (a crash, a restore, an upgrade) is repaired now,
        # before any extraction is consumed, rather than at the type's next terminal signal.
        await keep_seen_lists()
        # The gauge lives in this process, so a restart must not read as the problem going away.
        for data_type in DATA_TYPES:
            await report_purge_vetoes(data_type)
        if durable_refresh_active:
            durable_refresh_ready = await probe_durable_schema(connection_pool, logger, schema_missing_tables)
            if durable_refresh_ready:
                try:
                    await reconcile_legacy_latches(connection_pool, DATA_TYPES, logger)
                    durable_refresh_health.clear()
                    durable_refresh_health.update(await read_refresh_health(connection_pool))
                except Exception as exc:
                    durable_refresh_ready = False
                    durable_refresh_health.clear()
                    durable_refresh_health.update({"status": "degraded", "last_sanitized_failure": type(exc).__name__})
                    logger.error("❌ Legacy latch reconciliation failed; terminal deliveries will requeue", error_type=type(exc).__name__)
            if not durable_refresh_ready:
                durable_refresh_paused = True
                durable_refresh_resume_types.update(DATA_TYPES)
                durable_refresh_health.clear()
                durable_refresh_health.update({"status": "degraded", "last_sanitized_failure": "schema_unavailable"})
        logger.info(
            "✅ Async connection pool initialized (min: %d, max: %d connections)",
            config.postgres_pool_min_size,
            config.postgres_pool_max_size,
        )
    except Exception as e:
        logger.error("❌ Failed to initialize connection pool", error=str(e))
        raise StartupFailure("connection pool initialization failed") from e

    # Initialize async batch processor if enabled
    if BATCH_MODE:
        try:
            validate_stall_s(BATCH_STALL_S, BATCH_MAX_HOLD_S)
        except ValueError as e:
            raise StartupFailure(str(e)) from e
        batch_processor = PostgreSQLBatchProcessor(
            connection_pool, batch_config(), write_admission, seen_mode, version_guard, alias_tally, extraction_latch
        )
        logger.info(
            "🚀 Async batch processing enabled",
            batch_size=BATCH_SIZE,
            flush_interval=BATCH_FLUSH_INTERVAL,
        )
    else:
        logger.info("📝 Using per-message processing (batch mode disabled)")
    print(STARTUP_BANNER)

    # Initialize resilient RabbitMQ connection manager (not connecting yet)
    rabbitmq_manager = AsyncResilientRabbitMQ(
        connection_url=config.amqp_connection,
        max_retries=10,  # More retries for startup
        heartbeat=600,
        connection_attempts=10,
        retry_delay=5.0,
    )

    # Try to connect with additional retry logic for startup
    max_startup_retries = 5
    startup_retry = 0
    amqp_connection = None

    while startup_retry < max_startup_retries and not shutdown_requested:
        try:
            logger.info(
                "🐰 Attempting to connect to RabbitMQ",
                attempt=startup_retry + 1,
                max_attempts=max_startup_retries,
            )
            amqp_connection = await rabbitmq_manager.connect()
            active_connection = amqp_connection
            break
        except Exception as e:
            startup_retry += 1
            if startup_retry < max_startup_retries:
                wait_time = min(30, 5 * startup_retry)  # Exponential backoff up to 30s
                logger.warning(
                    "⚠️ RabbitMQ connection failed. Retrying...",
                    error=str(e),
                    wait_seconds=wait_time,
                )
                await asyncio.sleep(wait_time)
            else:
                logger.error(
                    "❌ Failed to connect to AMQP broker",
                    max_attempts=max_startup_retries,
                    error=str(e),
                )
                raise StartupFailure("AMQP broker unreachable") from e

    if amqp_connection is None:
        if shutdown_requested:
            # A signal arrived while still connecting: a requested stop, not a failed start.
            announce_shutdown_request()
            logger.info("🛑 Shutdown requested before the AMQP connection was established")
            shutdown_telemetry()
            return
        logger.error("❌ No AMQP connection available")
        raise StartupFailure("no AMQP connection available")

    async with amqp_connection:
        if durable_refresh_active and durable_refresh_ready:
            durable_refresh_worker_task = asyncio.create_task(
                run_worker_loop(connection_pool, logger, f"{SERVICE_NAME}-{os.getpid()}", durable_refresh_health)
            )
        channel = await amqp_connection.channel()
        active_channel = channel

        # Keep enough per-consumer deliveries for batch fill; direct writes are separately
        # bounded by the shared admission budget sized to this PostgreSQL pool.
        prefetch_count = channel_prefetch()
        await channel.set_qos(prefetch_count=prefetch_count, global_=False)
        logger.info(
            "🔧 Per-consumer QoS and shared database admission configured",
            per_consumer_delivery_limit=prefetch_count,
            shared_database_writer_bound=config.postgres_pool_max_size,
            batch_size=BATCH_SIZE if BATCH_MODE else "N/A",
        )

        # Declare per-data-type fanout exchanges and consumer-owned queues
        queues = {}
        for data_type in DATA_TYPES:
            exchange_name = catalog_exchange_name(data_type)
            queue_name = catalog_queue_name(AMQP_CONSUMER_NAME, data_type)
            dlx_name = catalog_dead_letter_exchange_name(AMQP_CONSUMER_NAME, data_type)
            dlq_name = catalog_dead_letter_queue_name(AMQP_CONSUMER_NAME, data_type)

            # Declare fanout exchange (must match extractor)
            exchange = await channel.declare_exchange(exchange_name, AMQP_EXCHANGE_TYPE, durable=True, auto_delete=False)

            # Declare consumer-owned dead-letter exchange
            dlx_exchange = await channel.declare_exchange(dlx_name, AMQP_EXCHANGE_TYPE, durable=True, auto_delete=False)

            # Declare DLQ (classic queue for dead letters)
            dlq = await channel.declare_queue(
                auto_delete=False,
                durable=True,
                name=dlq_name,
                arguments={"x-queue-type": "classic"},
            )
            await dlq.bind(dlx_exchange)

            # Declare main quorum queue with consumer-owned DLX
            queue_args = {
                "x-queue-type": "quorum",
                "x-dead-letter-exchange": dlx_name,
                "x-delivery-limit": 20,
            }
            queue = await channel.declare_queue(
                auto_delete=False,
                durable=True,
                name=queue_name,
                arguments=queue_args,
            )
            await queue.bind(exchange)
            queues[data_type] = queue

        # Missing durable schema is a hard subscription gate. Merely requeueing
        # terminal deliveries while subscribed would redeliver them in a hot loop.
        if not durable_refresh_active or durable_refresh_ready:
            for data_type in DATA_TYPES:
                consumer_tags[data_type] = await _start_consumer(data_type)
                telemetry.record_consumer_started()
        if durable_refresh_active:
            durable_refresh_recovery_task = asyncio.create_task(durable_recovery_loop())

        if consumer_tags:
            logger.info(
                f"🚀 {SERVICE_NAME} started! Connected to AMQP broker ({len(DATA_TYPES)} fanout exchanges). "
                f"Consuming from {len(consumer_tags)} queues with connection pool "
                f"(max {config.postgres_pool_max_size} connections). "
                "Ready to process messages into PostgreSQL. Press CTRL+C to exit",
                consuming_queues=len(consumer_tags),
            )
        else:
            logger.error(not_consuming_message(schema_missing_tables), missing_tables=list(schema_missing_tables))

        progress_task = asyncio.create_task(progress_reporter())

        # Start periodic queue checker task
        connection_check_task = asyncio.create_task(periodic_queue_checker())
        logger.info(
            f"🔄 Started periodic queue checker (interval: {QUEUE_CHECK_INTERVAL}s)",
            QUEUE_CHECK_INTERVAL=QUEUE_CHECK_INTERVAL,
        )

        # Start batch processor periodic flush task if enabled
        batch_flush_task = None
        batch_stall_task = None
        if BATCH_MODE and batch_processor is not None:
            batch_flush_task = asyncio.create_task(batch_processor.periodic_flush())
            batch_stall_task = asyncio.create_task(batch_stall_reporter())
            logger.info("🔄 Started batch processor periodic flush task")
        write_watch_task = asyncio.create_task(postgres_writes.run())
        seen_keeper_task = asyncio.create_task(seen_list_keeper()) if seen_mode.appends else None

        try:
            # Check for shutdown periodically
            while not shutdown_requested:
                await asyncio.sleep(1.0)
            announce_shutdown_request()

        except KeyboardInterrupt:
            logger.info("🛑 Received interrupt signal, shutting down gracefully")
        finally:
            # Stop new deliveries FIRST, before the multi-second flush/teardown
            # below: a still-subscribed consumer keeps being handed messages it
            # can only leave unacked.
            # One deadline for the whole teardown, counted from the signal (or from now for an
            # interrupt), with the telemetry flush's slice kept at the end.
            shutdown_deadline = begin_shutdown_clock() - SHUTDOWN_TELEMETRY_S
            await within_shutdown_deadline(cancel_all_consumers(), shutdown_deadline, "cancel consumers")
            if consumer_cancellation_failed:
                await within_shutdown_deadline(_reset_durable_broker(), shutdown_deadline, "reset broker")

            if durable_refresh_recovery_task is not None:
                await stop_task_within(durable_refresh_recovery_task, shutdown_deadline, "durable refresh recovery")
                durable_refresh_recovery_task = None

            if durable_refresh_worker_task is not None:
                await stop_task_within(durable_refresh_worker_task, shutdown_deadline, "durable refresh worker")
                durable_refresh_worker_task = None

            # Cancel progress reporting
            await stop_task_within(progress_task, shutdown_deadline, "progress reporter")

            # Cancel connection check task
            if connection_check_task:
                await stop_task_within(connection_check_task, shutdown_deadline, "queue checker")
                logger.info("✅ Queue checker task stopped")

            # Cancel batch flush task and flush remaining messages
            if batch_flush_task:
                await stop_task_within(batch_flush_task, shutdown_deadline, "periodic flush")
            if batch_stall_task:
                await stop_task_within(batch_stall_task, shutdown_deadline, "stall reporter")
            if seen_keeper_task:
                await stop_task_within(seen_keeper_task, shutdown_deadline, "seen list keeper")
            await stop_task_within(write_watch_task, shutdown_deadline, "write watch")
            if batch_processor:
                batch_processor.shutdown()
                try:
                    flush_budget_s = max(shutdown_deadline - time.monotonic() - SHUTDOWN_CLOSE_RESERVE_S, 0.0)
                    flushed = await within_shutdown_deadline(batch_processor.flush_for_shutdown(flush_budget_s), shutdown_deadline, "flush")
                    if flushed:
                        logger.info("✅ Batch processor flushed and stopped")
                except Exception as e:
                    logger.warning("⚠️ Error flushing batch processor", error=str(e))

            # Cancel any pending consumer cancellation tasks
            for task in list(consumer_cancel_tasks.values()):
                await stop_task_within(task, shutdown_deadline, "consumer cancel timer")

            # Only release the pool budget after transport closure confirms that
            # RabbitMQ has cancelled and joined every callback using this pool.
            await within_shutdown_deadline(close_database_after_broker_drain(), shutdown_deadline, "close broker and pool")

        # Stop health server
        health_server.stop()

    # Force-flush and shut down the meter provider last, so any metrics recorded during
    # the teardown sequence above still land in the final export. Its three calls share what is
    # left of the grace, so an unreachable collector cannot push the exit past the stop grace.
    shutdown_telemetry(timeout_s=telemetry_timeout_s())


def cli() -> None:
    """Run the async service from its console-script entry point.

    A start that gives up (StartupFailure) or an unhandled error exits 1 so Docker's
    ``restart: on-failure`` fires; a signal-driven shutdown returns normally and exits 0.
    """
    exit_code = 0
    try:
        run(main())
    except KeyboardInterrupt:
        logger.warning("⚠️ Application interrupted")
    except StartupFailure as e:
        logger.error("❌ Startup failed", reason=str(e))
        exit_code = 1
    except Exception as e:
        logger.error("❌ Application error", error=str(e))
        exit_code = 1
    finally:
        if exit_code:
            shutdown_telemetry()
        logger.info(f"✅ {SERVICE_NAME} shutdown complete")
    if exit_code:
        sys.exit(exit_code)


if __name__ == "__main__":
    cli()
