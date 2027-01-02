"""Pytest configuration for tableinator tests."""

import asyncio
import contextlib
import uuid
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from common import AsyncPostgreSQLPool
from common import telemetry as common_telemetry
from opentelemetry.sdk.metrics import MeterProvider as SdkMeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider as SdkTracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from psycopg import AsyncConnection, AsyncCursor, AsyncTransaction

from tableinator import telemetry as tableinator_telemetry
from tests.hashes import content_hash


class _TestWriteAdmission:
    """No-op default for legacy unit tests; admission behavior has focused tests."""

    @contextlib.asynccontextmanager
    async def slot(self) -> Any:
        yield

    @contextlib.asynccontextmanager
    async def handler(self) -> Any:
        yield

    async def drain(self, *, timeout: float) -> bool:  # noqa: ARG002
        return True


if TYPE_CHECKING:
    from collections.abc import Iterator

    from common.identity import AliasRef
    from opentelemetry.sdk.metrics.export import Metric
    from opentelemetry.sdk.trace import ReadableSpan


# Every standard OpenTelemetry variable that changes what the SDK records or exports.
# The telemetry suites assert on what an in-memory provider recorded, so the ambient
# environment (a developer's shell, or CI's own OTEL_SDK_DISABLED=true for its own
# instrumentation) must never leak in and turn every instrument into a no-op or point
# it at a real collector.
OTEL_ENVIRONMENT = (
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_METRICS_EXEMPLAR_FILTER",
    "OTEL_METRICS_EXPORTER",
    "OTEL_METRIC_EXPORT_INTERVAL",
    "OTEL_PROPAGATORS",
    "OTEL_RESOURCE_ATTRIBUTES",
    "OTEL_SDK_DISABLED",
    "OTEL_SERVICE_NAME",
    "OTEL_TRACES_EXPORTER",
    "OTEL_TRACES_SAMPLER",
    "OTEL_TRACES_SAMPLER_ARG",
)


@pytest.fixture(autouse=True)
def isolated_otel_environment(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Run every test against a known-empty OpenTelemetry configuration."""
    for name in OTEL_ENVIRONMENT:
        monkeypatch.delenv(name, raising=False)
    yield


@pytest.fixture(autouse=True)
def service_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Provide deterministic dummy configuration for isolated service tests."""
    values = {
        "POSTGRES_DATABASE": "test",
        "POSTGRES_HOST": "localhost",
        "POSTGRES_PASSWORD": "test-password",
        "POSTGRES_USERNAME": "test-user",
        "RABBITMQ_HOST": "localhost",
        "RABBITMQ_PASSWORD": "guest",
        "RABBITMQ_PORT": "5672",
        "RABBITMQ_USERNAME": "guest",
        "STARTUP_DELAY": "0",
        # Existing isolated service tests exercise the retained rollback path.
        # Durable-mode tests opt in explicitly; production defaults to durable.
        "DERIVED_REFRESH_MODE": "inline",
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)


NATIVE_ID_NAMESPACE = uuid.UUID("6f6d2a7e-2f1e-4f2c-9f4a-0f3f6b1d9c21")


def native_id_for(ref: AliasRef) -> uuid.UUID:
    """Return the deterministic stand-in native id the offline suites resolve to."""
    return uuid.uuid5(NATIVE_ID_NAMESPACE, f"{ref.provider}/{ref.entity_kind}/{ref.external_id}")


@pytest.fixture(autouse=True)
def stub_resolve_aliases(request: pytest.FixtureRequest) -> Iterator[AsyncMock | None]:
    """Answer every native-id resolve offline with a deterministic id per alias ref.

    ``common.identity.resolve_aliases`` is three PostgreSQL round trips, and the default
    lanes must not reach a database, so both write paths get a stub that derives a stable
    id from the ref itself. Integration tests keep the real function: they own a live
    schema and are the place the minting statements are actually exercised. A test that
    asserts on how the loader resolves takes this fixture and reads or reconfigures it.
    """
    if request.node.get_closest_marker("integration"):
        yield None
        return

    async def resolve(_conn: Any, refs: Any, **_options: Any) -> dict[AliasRef, uuid.UUID]:
        return {ref: native_id_for(ref) for ref in refs}

    resolver = AsyncMock(side_effect=resolve)
    with (
        patch("tableinator.batch_writer.resolve_aliases", resolver),
        patch("tableinator.record_persistence.resolve_aliases", resolver),
    ):
        yield resolver


@pytest.fixture
def mock_postgres_connection() -> AsyncMock:
    """Return an async psycopg connection with faithful cursor/transaction contexts."""
    connection = AsyncMock(spec_set=AsyncConnection)
    cursor = AsyncMock(spec_set=AsyncCursor)
    cursor.__aenter__.return_value = cursor
    cursor.__aexit__.return_value = None
    cursor.fetchone.return_value = None
    cursor.fetchall.return_value = []
    connection.cursor.return_value = cursor

    transaction = AsyncMock(spec_set=AsyncTransaction)
    transaction.__aenter__.return_value = transaction
    transaction.__aexit__.return_value = None
    connection.transaction.return_value = transaction
    return connection


@pytest.fixture
def sample_artist_data() -> dict[str, Any]:
    """Return representative normalized Discogs artist data."""
    return {
        "id": "123456",
        "name": "Test Artist",
        "sha256": content_hash("abc123def456"),
        "members": [{"id": "234567", "name": "Member 1"}, {"id": "345678", "name": "Member 2"}],
        "aliases": [{"id": "456789", "name": "Alias 1"}],
    }


@pytest.fixture(autouse=True)
def reset_service_state() -> Iterator[None]:
    """Prevent mutable tableinator state from leaking between tests."""
    import tableinator.tableinator as service
    from tableinator.identity import AliasTally
    from tableinator.seen_list import DEFAULT_MIN_FRACTION, SeenMode

    def reset() -> None:
        service.shutdown_requested = False
        service.shutdown_signum = None
        service.config = None
        service.connection_pool = None
        service.write_admission = _TestWriteAdmission()
        service.rabbitmq_manager = None
        service.active_connection = None
        service.active_channel = None
        service.delivery_channels = {}
        service.connection_check_task = None
        service.batch_processor = None
        service.alias_tally = AliasTally()
        service.current_task = None
        service.current_progress = 0.0
        service.connection_params = {}
        service.message_counts = {"artists": 0, "labels": 0, "masters": 0, "releases": 0}
        service.last_message_time = {"artists": 0.0, "labels": 0.0, "masters": 0.0, "releases": 0.0}
        service.consumer_cancellation_failed = False
        service.suspected_lost_tags = set()
        service.consumer_tags = {}
        service.consumer_cancel_tasks = {}
        service.completed_files = set()
        service.extraction_signalled = set()
        service.queues = {}
        service.idle_mode = False
        service.durable_refresh_active = False
        service.durable_refresh_ready = False
        service.durable_refresh_worker_task = None
        service.durable_refresh_recovery_task = None
        service.durable_refresh_paused = False
        service.durable_refresh_recovery_signals = set()
        service.durable_refresh_resume_types = set()
        service.durable_refresh_pause_lock = asyncio.Lock()
        service.durable_refresh_broker_reset_pending = False
        service.durable_refresh_health = {"status": "starting"}
        service.seen_mode = SeenMode.TOUCH
        service.seen_min_fraction = DEFAULT_MIN_FRACTION

    reset()
    yield
    reset()


@pytest.fixture(autouse=True)
def fast_outage_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    """Preserve outage accounting without adding wall-clock delay."""
    from common.outage_backoff import OutageBackoff

    async def wait(backoff: OutageBackoff) -> float:
        return backoff.next_delay()

    monkeypatch.setattr(OutageBackoff, "wait", wait)


@pytest.fixture(autouse=True)
def disable_batch_mode() -> Iterator[None]:
    """Disable batch mode for all tableinator tests.

    The tests mock the old per-message processing flow, so we need to
    disable batch mode to use that code path.
    """
    with patch("tableinator.tableinator.BATCH_MODE", False), patch("tableinator.tableinator.batch_processor", None):
        yield


@pytest.fixture
def mock_async_pool():
    """Build a spec-checked async pool that yields one configured connection.

    The real ``AsyncPostgreSQLPool.connection()`` method is an async context
    manager, not a coroutine. The local context-manager function deliberately
    preserves that distinction so unit tests cannot accidentally ``await`` it.

    Usage:
        mock_conn = AsyncMock(spec_set=AsyncConnection)
        mock_cursor = mock_conn.cursor.return_value.__aenter__.return_value
        mock_cursor.fetchone.return_value = None

        pool = mock_async_pool(mock_conn)
        with patch("tableinator.tableinator.connection_pool", pool):
            # test code
    """

    def create_pool(mock_connection: Any = None) -> MagicMock:
        """Create a mock pool that returns the given connection."""
        if mock_connection is None:
            mock_connection = AsyncMock(spec_set=AsyncConnection)

        mock_pool = MagicMock(spec_set=AsyncPostgreSQLPool)

        mock_connection_cm = AsyncMock()
        mock_connection_cm.__aenter__ = AsyncMock(return_value=mock_connection)
        mock_connection_cm.__aexit__ = AsyncMock(return_value=None)

        # For async with connection_pool.connection() pattern:
        # connection() should return the context manager directly (not a coroutine)
        mock_pool.connection = MagicMock(return_value=mock_connection_cm)
        mock_pool.close.return_value = None

        return mock_pool

    return create_pool


class MetricsCollector:
    """An in-memory MeterProvider plus helpers for reading what was recorded."""

    def __init__(self) -> None:
        self.reader = InMemoryMetricReader()
        self.provider = SdkMeterProvider(metric_readers=[self.reader])

    def metrics(self) -> dict[str, Metric]:
        """Collect once and return every recorded metric by name."""
        data = self.reader.get_metrics_data()
        if data is None:
            return {}
        return {
            metric.name: metric
            for resource_metrics in data.resource_metrics
            for scope_metrics in resource_metrics.scope_metrics
            for metric in scope_metrics.metrics
        }

    def points(self, name: str) -> list[Any]:
        """Return the data points recorded for one metric name."""
        metric = self.metrics().get(name)
        return [] if metric is None else list(metric.data.data_points)

    def attributes(self, name: str) -> list[dict[str, Any]]:
        """Return the attribute dicts recorded for one metric name, in recording order."""
        return [dict(point.attributes) for point in self.points(name)]


@pytest.fixture
def metrics_collector(monkeypatch: pytest.MonkeyPatch) -> Iterator[MetricsCollector]:
    """Install an in-memory provider and make tableinator's instruments build against it.

    Mirrors groovemap-runtime's own `collector` fixture (tests/test_runtime_metrics.py)
    so tableinator's domain instruments and the shared wrappers can be asserted on with
    the same pattern.
    """
    active = MetricsCollector()
    monkeypatch.setattr(common_telemetry, "_provider", active.provider)
    monkeypatch.setattr(common_telemetry, "_generation", common_telemetry.provider_generation() + 1)
    tableinator_telemetry.reset_instruments()
    assert common_telemetry._active_provider() is active.provider
    yield active
    monkeypatch.setattr(common_telemetry, "_provider", None)
    tableinator_telemetry.reset_instruments()


class SpanCollector:
    """An in-memory TracerProvider plus helpers for reading what was recorded."""

    def __init__(self) -> None:
        self.exporter = InMemorySpanExporter()
        self.provider = SdkTracerProvider()
        self.provider.add_span_processor(SimpleSpanProcessor(self.exporter))

    def spans(self) -> list[ReadableSpan]:
        """Return every finished span, in the order they ended."""
        return list(self.exporter.get_finished_spans())

    def named(self, name: str) -> list[ReadableSpan]:
        """Return the finished spans with one name."""
        return [span for span in self.spans() if span.name == name]

    def one(self, name: str) -> ReadableSpan:
        """Return the single finished span with one name, asserting there is exactly one."""
        matches = self.named(name)
        assert len(matches) == 1, f"expected exactly one {name!r} span, found {len(matches)}: {[s.name for s in self.spans()]}"
        return matches[0]


@pytest.fixture
def span_collector(monkeypatch: pytest.MonkeyPatch) -> Iterator[SpanCollector]:
    """Install an in-memory TracerProvider as the one `common.get_tracer` hands out.

    The metrics counterpart (`metrics_collector`) patches `common.telemetry._provider`;
    this patches its tracing half, so a test can assert on the spans a code path opened
    without running the real `setup_telemetry` bootstrap or an exporter.
    """
    active = SpanCollector()
    monkeypatch.setattr(common_telemetry, "_tracer_provider", active.provider)
    assert common_telemetry.tracer_provider() is active.provider
    yield active
    monkeypatch.setattr(common_telemetry, "_tracer_provider", None)
    active.provider.shutdown()


@pytest.fixture(autouse=True)
def broker_holds_no_dead_letters(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unit tests have no broker to ask; a test about dead letters sets its own answer."""
    import tableinator.tableinator as service

    async def none_waiting(_data_type: str) -> int:
        return 0

    async def not_vetoed(*_args: object) -> bool:
        return False

    async def recorded(*_args: object) -> None:
        return None

    async def no_vetoes(*_args: object) -> int:
        return 0

    monkeypatch.setattr(service, "_real_dead_letters_waiting", service.dead_letters_waiting, raising=False)
    monkeypatch.setattr(service, "dead_letters_waiting", none_waiting)
    monkeypatch.setattr(service, "purge_was_vetoed", not_vetoed)
    monkeypatch.setattr(service, "record_purge_veto", recorded)
    monkeypatch.setattr(service, "consecutive_purge_vetoes", no_vetoes)


@pytest.fixture(autouse=True)
def no_terminal_retry_carries_over(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Give every test its own terminal-retry state, so one test's paused type cannot gate another's."""
    import tableinator.tableinator as service

    tasks: dict[str, asyncio.Task[None]] = {}
    monkeypatch.setattr(service, "terminal_retry_attempts", {})
    monkeypatch.setattr(service, "terminal_retry_resume_at", {})
    monkeypatch.setattr(service, "terminal_retry_health", {})
    monkeypatch.setattr(service, "terminal_retry_tasks", tasks)
    yield
    for task in tasks.values():
        with contextlib.suppress(RuntimeError):
            task.cancel()
