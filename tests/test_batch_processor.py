"""Owner-boundary tests for the shared Discogs SQL batch engine."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from common.batch import AsyncBatchEngine
from common.db_resilience import DatabaseUnavailableError
from common.delivery import DeliveryResult, FailureKind, Settlement
from psycopg.errors import (
    AdminShutdown,
    ConnectionFailure,
    DataError,
    InsufficientPrivilege,
    InterfaceError,
    OperationalError,
    ProgramLimitExceeded,
    SerializationFailure,
    UndefinedColumn,
    UndefinedFunction,
    UndefinedTable,
)

from tableinator.batch_processor import (
    DATA_TYPES,
    BatchConfig,
    BatchWriteResult,
    PendingMessage,
    PostgreSQLBatchObserver,
    PostgreSQLBatchProcessor,
    PostgreSQLBatchSink,
    PostgreSQLFailureClassifier,
    _CallbackDelivery,
    is_record_suspect,
)
from tests.hashes import content_hash


def result(
    unchanged: set[str] | None = None,
    media: set[str] | None = None,
    identity: set[str] | None = None,
) -> BatchWriteResult:
    return BatchWriteResult(unchanged or set(), media or set(), identity or set())


def processor_config(**overrides: Any) -> BatchConfig:
    values: dict[str, Any] = {
        "batch_size": 10,
        "flush_interval": 0.01,
        "max_pending": 20,
        "max_concurrent_flushes": 2,
        "min_batch_size": 1,
        "backoff_initial": 0.001,
        "backoff_max": 0.002,
        "backoff_multiplier": 2.0,
        "max_flush_retries": 2,
        "max_poison_retries": 2,
    }
    values.update(overrides)
    return BatchConfig(**values)


def message(data_id: str, *, data_type: str = "artists") -> PendingMessage:
    return PendingMessage(
        data_type,
        data_id,
        {"id": data_id, "sha256": content_hash(f"hash-{data_id}")},
        f"hash-{data_id}",
        AsyncMock(),
        AsyncMock(),
    )


class TestPolicyAdapters:
    def test_runtime_is_pinned_to_the_reviewed_revision(self) -> None:
        pyproject = Path("pyproject.toml").read_text()
        lock = Path("uv.lock").read_text()
        revision = "a7d41d06190426cb0394cc72a5a48cb9ae63c73f"
        assert revision in pyproject
        assert f"#{revision}" in lock

    def test_config_maps_every_lifecycle_setting_to_the_runtime_policy(self) -> None:
        config = processor_config()
        policy = config.runtime_policy()
        assert policy.batch_size == config.batch_size
        assert policy.flush_interval_s == config.flush_interval
        assert policy.max_pending == config.max_pending
        assert policy.max_concurrent_flushes == config.max_concurrent_flushes
        assert policy.max_drain_retries == config.max_flush_retries
        assert policy.max_poison_retries == config.max_poison_retries
        assert policy.max_hold_s == config.max_hold_s

    def test_default_hold_bound_is_1500_seconds_and_budgeted_under_the_lux_consumer_timeout(self) -> None:
        config = BatchConfig()
        assert config.max_hold_s == 1500.0
        assert config.runtime_policy().max_hold_s == 1500.0
        # Worst case: the hold, two bounded writes with their cancel grace, the tick that returns the
        # delivery, and the longest backoff sleep.
        assert config.max_write_s == 120.0
        assert config.runtime_policy().max_write_s == 120.0
        writes = 2 * (config.max_write_s + 5.0)
        assert config.max_hold_s + writes + config.flush_interval + config.backoff_max < 1800.0  # lux consumer_timeout 1,800,000 ms

    def test_hold_plus_check_lag_and_longest_backoff_must_stay_under_consumer_timeout(self) -> None:
        # 1515 + 250 (two writes) + 5 (flush_interval) + 30 (backoff_max) == 1800: the budget is exhausted.
        with pytest.raises(ValueError, match="consumer_timeout"):
            BatchConfig(max_hold_s=1515.0, flush_interval=5.0, backoff_max=30.0)
        BatchConfig(max_hold_s=1514.0, flush_interval=5.0, backoff_max=30.0)

    def test_the_write_bound_counts_against_the_consumer_timeout(self) -> None:
        # 1500 + 2 * (130 + 5) + 5 + 30 == 1805.
        with pytest.raises(ValueError, match="max_write_s=130"):
            BatchConfig(max_hold_s=1500.0, max_write_s=130.0)
        BatchConfig(max_hold_s=1500.0, max_write_s=125.0)

    def test_the_runtime_policy_carries_every_limit_the_config_sets(self) -> None:
        policy = BatchConfig(
            batch_size=7,
            flush_interval=3.0,
            max_pending=900,
            max_concurrent_flushes=3,
            min_batch_size=2,
            backoff_initial=0.5,
            backoff_max=9.0,
            backoff_multiplier=3.0,
            max_flush_retries=4,
            max_poison_retries=6,
            max_hold_s=700.0,
            max_requeues=9,
            max_write_s=77.0,
        ).runtime_policy()

        assert (policy.batch_size, policy.flush_interval_s, policy.max_pending, policy.max_concurrent_flushes) == (7, 3.0, 900, 3)
        assert (policy.min_batch_size, policy.backoff_initial_s, policy.backoff_max_s, policy.backoff_multiplier) == (2, 0.5, 9.0, 3.0)
        assert (policy.max_drain_retries, policy.max_poison_retries) == (4, 6)
        assert (policy.max_hold_s, policy.max_requeues, policy.max_write_s) == (700.0, 9, 77.0)

    def test_a_hold_bound_refuses_an_unbounded_write(self) -> None:
        with pytest.raises(ValueError, match="max_write_s=None"):
            BatchConfig(max_write_s=None)

    def test_disabling_the_hold_bound_skips_the_budget(self) -> None:
        assert BatchConfig(max_hold_s=None, backoff_max=10_000.0).max_hold_s is None

    def test_owner_uses_shared_engine_instead_of_a_local_queue_lifecycle(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config())
        assert isinstance(processor._engine, AsyncBatchEngine)
        assert not hasattr(processor, "queues")
        assert not hasattr(processor, "_flush_semaphore")
        assert not hasattr(processor, "_flush_locks")

    @pytest.mark.parametrize("error", [InterfaceError("lost"), OperationalError("down"), DatabaseUnavailableError("open")])
    def test_postgres_connectivity_failures_are_transient(self, error: BaseException) -> None:
        assert PostgreSQLFailureClassifier()(error) is FailureKind.TRANSIENT

    @pytest.mark.parametrize("error", [DataError("bad cast"), ValueError("bad payload"), RuntimeError("missing identity")])
    def test_deterministic_data_failures_are_not_retried_as_outages(self, error: BaseException) -> None:
        assert PostgreSQLFailureClassifier()(error) is FailureKind.DETERMINISTIC

    def test_program_limit_exceeded_is_an_operational_error_yet_deterministic(self) -> None:
        error = ProgramLimitExceeded('index row size 2888 exceeds btree version 4 maximum 2704 for index "person_pkey"')
        assert isinstance(error, OperationalError)
        assert error.sqlstate == "54000"
        assert PostgreSQLFailureClassifier()(error) is FailureKind.DETERMINISTIC

    @pytest.mark.parametrize(
        ("sqlstate", "label"), [("28000", "invalid authorization"), ("HV000", "foreign data wrapper"), ("XX999", "unrecognised class")]
    )
    def test_unrecognised_operational_sqlstates_are_retried_not_dead_lettered(self, sqlstate: str, label: str) -> None:
        error_type = type(label.replace(" ", "_"), (OperationalError,), {"sqlstate": sqlstate})
        error = error_type(f"{label} ({sqlstate})")
        assert isinstance(error, OperationalError)
        assert PostgreSQLFailureClassifier()(error) is FailureKind.TRANSIENT

    @pytest.mark.parametrize("error", [AdminShutdown("terminating"), ConnectionFailure("server closed"), SerializationFailure("retry")])
    def test_connection_class_sqlstates_stay_transient(self, error: BaseException) -> None:
        assert getattr(error, "sqlstate", None) is not None
        assert PostgreSQLFailureClassifier()(error) is FailureKind.TRANSIENT

    @pytest.mark.asyncio
    async def test_sink_preserves_outcome_sets_and_precedence(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config())
        batch_result = result({"unchanged", "media", "identity"}, {"media"}, {"identity"})
        processor._process_batch = AsyncMock(return_value=batch_result)  # type: ignore[method-assign]
        sink = PostgreSQLBatchSink(processor, processor._observer)
        processor._observer._states["artists"] = MagicMock()
        outcomes = await sink.write(
            "artists",
            [message("changed"), message("unchanged"), message("media"), message("identity")],
        )
        assert [item.outcome for item in outcomes] == ["processed", "skipped", "media_backfilled", "skipped"]


class TestSubmissionAndSettlement:
    @pytest.mark.asyncio
    async def test_valid_message_is_normalized_and_acked_after_the_write(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=1))
        processor._process_batch = AsyncMock(return_value=result())  # type: ignore[method-assign]
        ack = AsyncMock()
        nack = AsyncMock()

        assert await processor.add_message("artists", {"id": "1", "sha256": content_hash("h")}, ack, nack)

        processor._process_batch.assert_awaited_once()  # type: ignore[attr-defined]
        ack.assert_awaited_once()
        nack.assert_not_awaited()
        assert processor.get_stats()["pending"]["artists"] == 0

    @pytest.mark.asyncio
    async def test_missing_id_is_rejected_and_vetoes_purge(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config())
        nack = AsyncMock()
        assert not await processor.add_message("artists", {"name": "missing"}, AsyncMock(), nack)
        nack.assert_awaited_once()
        assert processor.had_dlq_nacks("artists")
        processor.reset_dlq_nacks("artists")
        assert not processor.had_dlq_nacks("artists")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bad_id", [4242, 4242.0, True, ["4242"], {"id": "4242"}])
    async def test_a_non_string_id_is_rejected_before_the_engine_and_vetoes_purge(self, bad_id: object) -> None:
        # A number reached SQL as `varchar = smallint`: an UndefinedFunction the shared classifier
        # calls transient, which held the record and every master behind it for about 25 hours.
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config())
        processor._process_batch = AsyncMock(return_value=result())  # type: ignore[method-assign]
        ack, nack = AsyncMock(), AsyncMock()
        assert not await processor.add_message("masters", {"id": bad_id}, ack, nack)
        nack.assert_awaited_once()
        ack.assert_not_awaited()
        processor._process_batch.assert_not_awaited()  # type: ignore[attr-defined]
        assert processor.get_stats()["pending"]["masters"] == 0
        assert processor._observer.outstanding_accepted()["masters"] == 0
        assert processor.had_dlq_nacks("masters")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("record", [{"id": "3001"}, {"id": "3001", "sha256": ""}, {"id": "3001", "sha256": None}, {"id": "3001", "sha256": 7}])
    async def test_a_record_without_a_usable_hash_is_dead_lettered_before_the_engine(self, record: dict[str, object]) -> None:
        # An empty hash was stored, then matched the next hashless version: a changed record was acked
        # as "skipped" and its row froze at the first content.
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config())
        processor._process_batch = AsyncMock(return_value=result())  # type: ignore[method-assign]
        ack, nack = AsyncMock(), AsyncMock()
        assert not await processor.add_message("labels", dict(record), ack, nack)
        nack.assert_awaited_once()
        ack.assert_not_awaited()
        processor._process_batch.assert_not_awaited()  # type: ignore[attr-defined]
        assert processor.get_stats()["pending"]["labels"] == 0
        assert processor._observer.outstanding_accepted()["labels"] == 0
        assert processor.had_dlq_nacks("labels")

    @pytest.mark.asyncio
    async def test_normalization_failure_is_rejected_and_vetoes_purge(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config())
        nack = AsyncMock()
        with patch("tableinator.batch_processor.normalize_record", side_effect=ValueError("bad")):
            assert not await processor.add_message("releases", {"id": "1", "sha256": content_hash("h")}, AsyncMock(), nack)
        nack.assert_awaited_once()
        assert processor.had_dlq_nacks("releases")

    @pytest.mark.asyncio
    async def test_unknown_entity_is_rejected_without_entering_shared_engine(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config())
        nack = AsyncMock()
        assert not await processor.add_message("unknown", {"id": "1", "sha256": content_hash("h")}, AsyncMock(), nack)
        nack.assert_awaited_once()
        assert sum(processor.get_stats()["pending"].values()) == 0

    @pytest.mark.asyncio
    async def test_all_outcomes_settle_exactly_once_and_update_owner_stats(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=4))
        processor._process_batch = AsyncMock(  # type: ignore[method-assign]
            return_value=result({"same", "media", "identity"}, {"media"}, {"identity"})
        )
        acks = [AsyncMock() for _ in range(4)]
        nacks = [AsyncMock() for _ in range(4)]
        with patch("tableinator.batch_processor.telemetry.record_message") as record_message:
            for data_id, ack, nack in zip(("changed", "same", "media", "identity"), acks, nacks, strict=True):
                await processor.add_message("artists", {"id": data_id, "sha256": content_hash("h")}, ack, nack)

        assert all(ack.await_count == 1 for ack in acks)
        assert all(nack.await_count == 0 for nack in nacks)
        assert [call.args[1] for call in record_message.call_args_list] == [
            "processed",
            "skipped",
            "media_backfilled",
            "skipped",
        ]
        stats = processor.get_stats()
        assert stats["processed"]["artists"] == 4
        assert stats["batches"]["artists"] == 1
        assert stats["media_backfilled"]["artists"] == 1
        assert stats["identity_backfilled"]["artists"] == 1


class TestSharedEngineSafety:
    @pytest.mark.asyncio
    async def test_transient_retry_never_charges_poison_or_nacks(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=1))
        processor._process_batch = AsyncMock(  # type: ignore[method-assign]
            side_effect=[OperationalError("down"), result()]
        )
        ack = AsyncMock()
        nack = AsyncMock()

        assert await processor.add_message("artists", {"id": "1", "sha256": content_hash("h")}, ack, nack)
        first = processor.get_stats()
        assert first["pending"]["artists"] == 1
        assert first["transient_failures"]["artists"] == 1
        assert first["consecutive_failures"]["artists"] == 0
        assert await processor.flush_queue("artists")
        ack.assert_awaited_once()
        nack.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_transient_retry_warning_names_the_cause(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=1))
        error = type("InvalidAuth", (OperationalError,), {"sqlstate": "28000"})("password=hunter2 refused")
        processor._process_batch = AsyncMock(side_effect=[error, result()])  # type: ignore[method-assign]

        with patch("tableinator.batch_processor.logger") as log:
            assert await processor.add_message("artists", {"id": "77", "sha256": content_hash("h")}, AsyncMock(), AsyncMock())

        retries = [c for c in log.warning.call_args_list if "deferred for retry" in c.args[0]]
        assert len(retries) == 1
        fields = retries[0].kwargs
        assert (fields["error_type"], fields["sqlstate"], fields["record_ids"]) == ("InvalidAuth", "28000", ["77"])
        assert fields["data_type"] == "artists"
        assert "hunter2" not in repr(fields)

    @pytest.mark.asyncio
    async def test_bounded_drain_keeps_transient_messages_pending(self) -> None:
        processor = PostgreSQLBatchProcessor(
            MagicMock(),
            processor_config(batch_size=2, max_flush_retries=1),
        )
        processor._process_batch = AsyncMock(side_effect=DatabaseUnavailableError("down"))  # type: ignore[method-assign]
        ack = AsyncMock()
        nack = AsyncMock()
        await processor.add_message("artists", {"id": "1", "sha256": content_hash("h")}, ack, nack)

        assert not await processor.flush_queue("artists")
        assert processor.get_stats()["pending"]["artists"] == 1
        ack.assert_not_awaited()
        nack.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_poison_is_bounded_rejected_once_and_vetoes_purge(self) -> None:
        processor = PostgreSQLBatchProcessor(
            MagicMock(),
            processor_config(batch_size=1, max_poison_retries=2),
        )
        processor._process_batch = AsyncMock(side_effect=ValueError("invalid jsonb"))  # type: ignore[method-assign]
        ack = AsyncMock()
        nack = AsyncMock()

        await processor.add_message("artists", {"id": "poison", "sha256": content_hash("h")}, ack, nack)

        assert processor._process_batch.await_count == 2  # type: ignore[attr-defined]
        ack.assert_not_awaited()
        nack.assert_awaited_once()
        assert processor.had_dlq_nacks("artists")
        assert processor.get_stats()["pending"]["artists"] == 0

    @pytest.mark.asyncio
    async def test_cancellation_restores_the_unsettled_batch_in_order(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=2))
        entered = asyncio.Event()
        release = asyncio.Event()

        async def blocked(_data_type: str, _messages: list[PendingMessage]) -> BatchWriteResult:
            entered.set()
            await release.wait()
            return result()

        processor._process_batch = blocked  # type: ignore[method-assign]
        first_ack = AsyncMock()
        second_ack = AsyncMock()
        await processor.add_message("artists", {"id": "1", "sha256": content_hash("h")}, first_ack, AsyncMock())
        submitting = asyncio.create_task(processor.add_message("artists", {"id": "2", "sha256": content_hash("h")}, second_ack, AsyncMock()))
        await entered.wait()
        submitting.cancel()
        with suppress(asyncio.CancelledError):
            await submitting
        assert processor.get_stats()["pending"]["artists"] == 2
        assert first_ack.await_count == second_ack.await_count == 0

        processor._process_batch = AsyncMock(return_value=result())  # type: ignore[method-assign]
        assert await processor.flush_queue("artists")
        first_ack.assert_awaited_once()
        second_ack.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_same_entity_flushes_are_serialized(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=1))
        active = 0
        maximum = 0

        async def write(_data_type: str, _messages: list[PendingMessage]) -> BatchWriteResult:
            nonlocal active, maximum
            active += 1
            maximum = max(maximum, active)
            await asyncio.sleep(0.005)
            active -= 1
            return result()

        processor._process_batch = write  # type: ignore[method-assign]
        await asyncio.gather(
            processor.add_message("artists", {"id": "1", "sha256": content_hash("h")}, AsyncMock(), AsyncMock()),
            processor.add_message("artists", {"id": "2", "sha256": content_hash("h")}, AsyncMock(), AsyncMock()),
        )
        assert maximum == 1

    @pytest.mark.asyncio
    async def test_different_entities_respect_global_flush_bound(self) -> None:
        processor = PostgreSQLBatchProcessor(
            MagicMock(),
            processor_config(batch_size=1, max_concurrent_flushes=2),
        )
        active = 0
        maximum = 0

        async def write(_data_type: str, _messages: list[PendingMessage]) -> BatchWriteResult:
            nonlocal active, maximum
            active += 1
            maximum = max(maximum, active)
            await asyncio.sleep(0.005)
            active -= 1
            return result()

        processor._process_batch = write  # type: ignore[method-assign]
        await asyncio.gather(
            *(processor.add_message(entity, {"id": entity, "sha256": content_hash("h")}, AsyncMock(), AsyncMock()) for entity in DATA_TYPES)
        )
        assert maximum == 2

    @pytest.mark.asyncio
    async def test_batch_sql_fails_closed_without_shared_admission(self) -> None:
        pool = MagicMock()
        processor = PostgreSQLBatchProcessor(pool, processor_config())

        with pytest.raises(DatabaseUnavailableError, match="Write admission not initialized"):
            await processor._process_batch("artists", [message("missing-budget")])

        pool.connection.assert_not_called()

    @pytest.mark.asyncio
    async def test_batch_sql_admission_is_shared_across_entity_flushes(self) -> None:
        """Batch fill remains independent while actual flushes use the pool budget."""
        from common import WriteAdmission

        from tableinator.batch_writer import PostgreSQLBatchWriter

        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(), WriteAdmission(1))
        active = 0
        maximum = 0
        first_entered = asyncio.Event()
        release = asyncio.Event()

        async def write(_writer: PostgreSQLBatchWriter, _data_type: str, _messages: list[PendingMessage]) -> BatchWriteResult:
            nonlocal active, maximum
            active += 1
            maximum = max(maximum, active)
            first_entered.set()
            try:
                await release.wait()
                return result()
            finally:
                active -= 1

        with patch.object(PostgreSQLBatchWriter, "_process_batch", new=write):
            first = asyncio.create_task(processor._process_batch("artists", [message("a")]))
            await asyncio.wait_for(first_entered.wait(), timeout=2)
            second = asyncio.create_task(processor._process_batch("labels", [message("b")]))
            await asyncio.sleep(0)
            assert maximum == 1
            release.set()
            await asyncio.gather(first, second)

        assert maximum == 1

    @pytest.mark.asyncio
    async def test_capacity_blocks_and_recovers_after_settlement(self) -> None:
        processor = PostgreSQLBatchProcessor(
            MagicMock(),
            processor_config(batch_size=2, max_pending=2),
        )
        entered = asyncio.Event()
        release = asyncio.Event()

        async def write(_data_type: str, _messages: list[PendingMessage]) -> BatchWriteResult:
            entered.set()
            await release.wait()
            return result()

        processor._process_batch = write  # type: ignore[method-assign]
        await processor.add_message("artists", {"id": "1", "sha256": content_hash("h")}, AsyncMock(), AsyncMock())
        second = asyncio.create_task(processor.add_message("artists", {"id": "2", "sha256": content_hash("h")}, AsyncMock(), AsyncMock()))
        await entered.wait()
        third = asyncio.create_task(processor.add_message("labels", {"id": "3", "sha256": content_hash("h")}, AsyncMock(), AsyncMock()))
        await asyncio.sleep(0)
        assert not third.done()
        release.set()
        await second
        await third
        assert processor.get_stats()["pending"]["labels"] == 1

    @pytest.mark.asyncio
    async def test_observer_failure_cannot_change_successful_settlement(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=1))
        processor._process_batch = AsyncMock(return_value=result())  # type: ignore[method-assign]
        ack = AsyncMock()
        with patch("tableinator.batch_processor.telemetry.record_batch_size", side_effect=RuntimeError("otel down")):
            await processor.add_message("artists", {"id": "1", "sha256": content_hash("h")}, ack, AsyncMock())
        ack.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_shutdown_stops_periodic_work_but_allows_final_drain(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=2))
        processor._process_batch = AsyncMock(return_value=result())  # type: ignore[method-assign]
        ack = AsyncMock()
        await processor.add_message("artists", {"id": "1", "sha256": content_hash("h")}, ack, AsyncMock())
        processor.shutdown()
        assert await processor.flush_all()
        ack.assert_awaited_once()
        assert processor.get_stats()["shutdown"] is True


class TestHeldDeliveryRequeue:
    @pytest.mark.asyncio
    async def test_transient_auth_failure_is_retried_in_a_multi_record_batch(self) -> None:
        # Class 28 must not trigger bisection or a DLQ nack: the whole batch is retried in-process.
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=2))
        invalid_auth = type("InvalidAuth", (OperationalError,), {"sqlstate": "28000"})("password authentication failed")
        processor._process_batch = AsyncMock(side_effect=[invalid_auth, result(), result()])  # type: ignore[method-assign]
        acks = {i: AsyncMock() for i in ("a", "b")}
        nacks = {i: AsyncMock() for i in acks}
        for i in acks:
            await processor.add_message("artists", {"id": i, "sha256": content_hash("h")}, acks[i], nacks[i])
        assert await processor.flush_queue("artists")
        assert all(acks[i].await_count == 1 for i in acks)
        assert all(nacks[i].await_count == 0 for i in nacks)
        assert not processor.had_dlq_nacks("artists")

    @pytest.mark.asyncio
    async def test_delivery_held_past_max_hold_is_requeued_not_acked_or_dropped(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=10, max_hold_s=0.05))
        processor._process_batch = AsyncMock(side_effect=OperationalError("server closed the connection"))  # type: ignore[method-assign]
        ack, nack, requeue = AsyncMock(), AsyncMock(), AsyncMock()
        assert await processor.add_message("artists", {"id": "held", "sha256": content_hash("h")}, ack, nack, requeue_callback=requeue)

        assert not await processor.flush_queue("artists")  # transient backoff: the delivery is held
        assert processor.get_stats()["pending"]["artists"] == 1
        await asyncio.sleep(0.06)  # now past max_hold_s
        await processor.flush_queue("artists")

        requeue.assert_awaited_once()
        ack.assert_not_awaited()
        nack.assert_not_awaited()
        # Still owed: the record is unwritten on the broker until a handler submits it again.
        assert processor.get_stats()["pending"]["artists"] == 1

    @pytest.mark.asyncio
    async def test_a_delivery_settled_inside_submit_leaves_nothing_accepted(self) -> None:
        """A waiter past capacity is returned inside submit, so accepted has to come first."""
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config())

        async def returned_while_waiting(key: str, *_args: Any, **_kwargs: Any) -> None:
            result = DeliveryResult(Settlement.REQUEUE, "held_timeout")
            processor._observer.settled(entity=key, result=result, duration_s=0.0, span=None)

        with patch.object(processor._engine, "submit", returned_while_waiting):
            assert await processor.add_message(
                "artists", {"id": "waiter", "sha256": content_hash("h")}, AsyncMock(), AsyncMock(), requeue_callback=AsyncMock()
            )

        assert processor._observer.outstanding_accepted()["artists"] == 0

    @pytest.mark.asyncio
    async def test_a_cancelled_handler_withdraws_what_it_was_accepted_for(self) -> None:
        """The engine never took it, so no settlement would clear the entry and health would stall."""
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=10, max_pending=1, max_hold_s=30.0))
        assert await processor.add_message(
            "artists", {"id": "held", "sha256": content_hash("h")}, AsyncMock(), AsyncMock(), requeue_callback=AsyncMock()
        )
        waiter = asyncio.create_task(
            processor.add_message("artists", {"id": "waiter", "sha256": content_hash("h")}, AsyncMock(), AsyncMock(), requeue_callback=AsyncMock())
        )
        await asyncio.sleep(0)
        assert processor._observer.outstanding_accepted()["artists"] == 2

        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter

        assert processor._observer.outstanding_accepted()["artists"] == 1

    @pytest.mark.asyncio
    async def test_requeue_without_a_requeue_callback_is_still_refused(self) -> None:
        delivery = _CallbackDelivery(AsyncMock(), AsyncMock())
        with pytest.raises(ValueError, match="retried in-process"):
            await delivery.nack(requeue=True)


class TestPoisonIsolation:
    @pytest.mark.asyncio
    async def test_one_oversized_record_is_dead_lettered_and_the_rest_commit(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=5))
        committed: list[str] = []

        async def write(_key: str, batch: list[PendingMessage]) -> BatchWriteResult:
            if any(m.data_id == "bad" for m in batch):
                raise ProgramLimitExceeded("index row size 2888 exceeds btree version 4 maximum 2704")
            committed.extend(m.data_id for m in batch)
            return result()

        processor._process_batch = AsyncMock(side_effect=write)  # type: ignore[method-assign]
        acks = {i: AsyncMock() for i in ("a", "b", "bad", "c", "d")}
        nacks = {i: AsyncMock() for i in acks}
        with patch("tableinator.batch_processor.logger") as log:
            for i in acks:
                await processor.add_message("artists", {"id": i, "sha256": content_hash("h")}, acks[i], nacks[i])

        assert sorted(committed) == ["a", "b", "c", "d"]
        assert all(acks[i].await_count == 1 for i in ("a", "b", "c", "d"))
        assert acks["bad"].await_count == 0
        nacks["bad"].assert_awaited_once()
        assert all(nacks[i].await_count == 0 for i in ("a", "b", "c", "d"))
        assert processor.had_dlq_nacks("artists")
        assert processor.get_stats()["pending"]["artists"] == 0
        dlq = [c for c in log.error.call_args_list if "dead-lettered" in c.args[0]]
        assert len(dlq) == 1
        assert dlq[0].kwargs["data_type"] == "artists"
        assert dlq[0].kwargs["record_id"] == "bad"
        assert dlq[0].kwargs["sqlstate"] == "54000"

    @pytest.mark.asyncio
    async def test_consumer_continues_with_the_next_batch_after_a_poison_record(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=2))

        async def write(_key: str, batch: list[PendingMessage]) -> BatchWriteResult:
            if any(m.data_id == "bad" for m in batch):
                raise ProgramLimitExceeded("too big")
            return result()

        processor._process_batch = AsyncMock(side_effect=write)  # type: ignore[method-assign]
        acks = [AsyncMock() for _ in range(4)]
        for i, ack in zip(("bad", "a", "b", "c"), acks, strict=True):
            await processor.add_message("artists", {"id": i, "sha256": content_hash("h")}, ack, AsyncMock())
        await processor.flush_queue("artists")
        assert [a.await_count for a in acks] == [0, 1, 1, 1]

    @pytest.mark.asyncio
    async def test_connection_failure_during_isolation_is_retried_not_dead_lettered(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=2))
        calls = {"n": 0}

        async def write(_key: str, _batch: list[PendingMessage]) -> BatchWriteResult:
            calls["n"] += 1
            if calls["n"] == 1:
                raise ProgramLimitExceeded("too big")
            if calls["n"] == 2:
                raise AdminShutdown("terminating connection due to administrator command")
            return result()

        processor._process_batch = AsyncMock(side_effect=write)  # type: ignore[method-assign]
        ack, nack = AsyncMock(), AsyncMock()
        await processor.add_message("artists", {"id": "1", "sha256": content_hash("h")}, ack, nack)
        await processor.add_message("artists", {"id": "2", "sha256": content_hash("h")}, AsyncMock(), AsyncMock())
        nack.assert_not_awaited()
        assert processor.get_stats()["pending"]["artists"] == 2
        assert processor.get_stats()["transient_failures"]["artists"] == 1

    @pytest.mark.asyncio
    async def test_admin_shutdown_alone_is_retried_not_dead_lettered(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=1))
        processor._process_batch = AsyncMock(side_effect=[AdminShutdown("down"), result()])  # type: ignore[method-assign]
        ack, nack = AsyncMock(), AsyncMock()
        await processor.add_message("artists", {"id": "1", "sha256": content_hash("h")}, ack, nack)
        nack.assert_not_awaited()
        assert await processor.flush_queue("artists")
        ack.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_lone_oversized_record_is_dead_lettered_after_bounded_attempts_naming_id_and_sqlstate(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=1, max_poison_retries=3, max_flush_retries=5))
        processor._process_batch = AsyncMock(side_effect=ProgramLimitExceeded("index row size 2888 exceeds btree"))  # type: ignore[method-assign]
        ack, nack = AsyncMock(), AsyncMock()
        with patch("tableinator.batch_processor.logger") as log:
            await processor.add_message("releases", {"id": "r-1", "sha256": content_hash("h")}, ack, nack)
        assert processor._process_batch.await_count == 3  # type: ignore[attr-defined]
        nack.assert_awaited_once()
        ack.assert_not_awaited()
        final = next(c for c in log.error.call_args_list if "Poison batch nacked" in c.args[0])
        assert final.kwargs["data_type"] == "releases"
        assert final.kwargs["record_ids"] == ["r-1"]
        assert final.kwargs["sqlstate"] == "54000"


def _undefined_function() -> UndefinedFunction:
    return UndefinedFunction("operator does not exist: character varying = smallint")


class TestRecordSuspectIsolation:
    """A ProgrammingError or a writer TypeError/KeyError/AttributeError is transient to the shared
    classifier, so it was never isolated: one bad record held its whole entity for about 25 hours."""

    @pytest.mark.parametrize(
        "error",
        [_undefined_function(), TypeError("unsupported operand"), KeyError("title"), AttributeError("'int' object has no attribute 'get'")],
    )
    def test_record_shaped_failures_are_suspect_but_still_transient(self, error: BaseException) -> None:
        assert is_record_suspect(error)
        assert PostgreSQLFailureClassifier()(error) is FailureKind.TRANSIENT

    @pytest.mark.parametrize(
        "error",
        [
            UndefinedTable('relation "masters" does not exist'),
            UndefinedColumn('column "gm_item_id" does not exist'),
            InsufficientPrivilege("permission denied for table masters"),
            AdminShutdown("terminating connection due to administrator command"),
            ConnectionFailure("connection lost"),
            DatabaseUnavailableError("down"),
        ],
    )
    def test_schema_privilege_and_connection_failures_are_not_suspect(self, error: BaseException) -> None:
        assert not is_record_suspect(error)

    @pytest.mark.asyncio
    async def test_a_record_failing_alone_is_dead_lettered_and_its_neighbour_written(self) -> None:
        # The live scenario: a master whose id SQL cannot compare, then a healthy master "6002".
        # The writer is called directly here, so the id reaches it unvalidated, as any other record-shaped value would.
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=2))
        committed: list[str] = []

        async def write(_key: str, batch: list[PendingMessage]) -> BatchWriteResult:
            if any(m.data_id == "bad" for m in batch):
                raise _undefined_function()
            committed.extend(m.data_id for m in batch)
            return result()

        processor._process_batch = AsyncMock(side_effect=write)  # type: ignore[method-assign]
        acks = {i: AsyncMock() for i in ("bad", "6002")}
        nacks = {i: AsyncMock() for i in acks}
        with patch("tableinator.batch_processor.logger") as log:
            for i in acks:
                await processor.add_message("masters", {"id": i, "sha256": content_hash("h")}, acks[i], nacks[i])

        assert committed == ["6002"]
        acks["6002"].assert_awaited_once()
        nacks["6002"].assert_not_awaited()
        nacks["bad"].assert_awaited_once()
        acks["bad"].assert_not_awaited()
        assert processor.had_dlq_nacks("masters")
        stats = processor.get_stats()
        assert stats["pending"]["masters"] == 0
        assert stats["transient_failures"]["masters"] == 0
        assert not any("deferred for retry" in c.args[0] for c in log.warning.call_args_list)
        dlq = [c for c in log.error.call_args_list if "dead-lettered" in c.args[0]]
        assert [(c.kwargs["record_id"], c.kwargs["sqlstate"], c.kwargs["error_type"]) for c in dlq] == [("bad", "42883", "UndefinedFunction")]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error", [TypeError("bad shape"), KeyError("title"), AttributeError("no get")])
    async def test_a_writer_error_on_one_record_is_dead_lettered_and_the_rest_commit(self, error: Exception) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=5))
        committed: list[str] = []

        async def write(_key: str, batch: list[PendingMessage]) -> BatchWriteResult:
            if any(m.data_id == "bad" for m in batch):
                raise error
            committed.extend(m.data_id for m in batch)
            return result()

        processor._process_batch = AsyncMock(side_effect=write)  # type: ignore[method-assign]
        acks = {i: AsyncMock() for i in ("a", "b", "bad", "c", "d")}
        nacks = {i: AsyncMock() for i in acks}
        with patch("tableinator.batch_processor.logger"):
            for i in acks:
                await processor.add_message("releases", {"id": i, "sha256": content_hash("h")}, acks[i], nacks[i])

        assert sorted(committed) == ["a", "b", "c", "d"]
        assert [acks[i].await_count for i in acks] == [1, 1, 0, 1, 1]
        assert [nacks[i].await_count for i in nacks] == [0, 0, 1, 0, 0]

    @pytest.mark.asyncio
    async def test_when_no_record_writes_the_failure_is_retried_not_dead_lettered(self) -> None:
        # A defect that fails every record alike leaves no neighbour that wrote: nothing shows the
        # failure is a record's own, so the whole batch is retried as the outage it may be.
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=3))
        processor._process_batch = AsyncMock(side_effect=_undefined_function())  # type: ignore[method-assign]
        nacks = [AsyncMock() for _ in range(3)]
        for i, nack in zip(("1", "2", "3"), nacks, strict=True):
            await processor.add_message("masters", {"id": i, "sha256": content_hash("h")}, AsyncMock(), nack)
        assert all(nack.await_count == 0 for nack in nacks)
        assert not processor.had_dlq_nacks("masters")
        stats = processor.get_stats()
        assert stats["pending"]["masters"] == 3
        assert stats["transient_failures"]["masters"] == 1
        assert stats["consecutive_failures"]["masters"] == 0

    @pytest.mark.asyncio
    async def test_a_lone_suspect_record_is_retried_until_a_neighbour_shows_it_is_its_own(self) -> None:
        # Alone, nothing tells its failure from an outage. A retried batch takes what has arrived
        # since (the engine never shrinks a batch below min_batch_size), and once a neighbour
        # writes beside it the record is shown to be at fault.
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=2, min_batch_size=2, max_flush_retries=1))

        async def write(_key: str, batch: list[PendingMessage]) -> BatchWriteResult:
            if any(m.data_id == "bad" for m in batch):
                raise _undefined_function()
            return result()

        processor._process_batch = AsyncMock(side_effect=write)  # type: ignore[method-assign]
        bad_ack, bad_nack = AsyncMock(), AsyncMock()
        await processor.add_message("masters", {"id": "bad", "sha256": content_hash("h")}, bad_ack, bad_nack)
        assert not await processor.flush_queue("masters")
        bad_nack.assert_not_awaited()
        assert processor.get_stats()["transient_failures"]["masters"] == 1

        good_ack = AsyncMock()
        await asyncio.sleep(0.01)
        await processor.add_message("masters", {"id": "6002", "sha256": content_hash("h")}, good_ack, AsyncMock())
        assert await processor.flush_queue("masters")
        good_ack.assert_awaited_once()
        bad_nack.assert_awaited_once()
        bad_ack.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [UndefinedTable('relation "graph_edges" does not exist'), InsufficientPrivilege("permission denied"), UndefinedColumn("no column")],
    )
    async def test_a_schema_failure_on_some_records_is_retried_not_dead_lettered(self, error: Exception) -> None:
        # A table or column the deployed schema lacks fails only the records whose writes reach it
        # (a changed document reaches the graph tables, an unchanged one does not). Neighbours
        # writing does not make that the records' fault.
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=2))

        async def write(_key: str, batch: list[PendingMessage]) -> BatchWriteResult:
            if any(m.data_id == "changed" for m in batch):
                raise error
            return result()

        processor._process_batch = AsyncMock(side_effect=write)  # type: ignore[method-assign]
        nacks = {i: AsyncMock() for i in ("changed", "unchanged")}
        for i in nacks:
            await processor.add_message("masters", {"id": i, "sha256": content_hash("h")}, AsyncMock(), nacks[i])
        assert all(nack.await_count == 0 for nack in nacks.values())
        assert processor.get_stats()["pending"]["masters"] == 2
        assert processor.get_stats()["transient_failures"]["masters"] == 1

    @pytest.mark.asyncio
    async def test_a_connection_failure_while_isolating_a_suspect_is_retried_not_dead_lettered(self) -> None:
        processor = PostgreSQLBatchProcessor(MagicMock(), processor_config(batch_size=2))
        processor._process_batch = AsyncMock(side_effect=[_undefined_function(), result(), AdminShutdown("down")])  # type: ignore[method-assign]
        nacks = {i: AsyncMock() for i in ("6002", "bad")}
        for i in nacks:
            await processor.add_message("masters", {"id": i, "sha256": content_hash("h")}, AsyncMock(), nacks[i])
        assert all(nack.await_count == 0 for nack in nacks.values())
        assert processor.get_stats()["pending"]["masters"] == 2
        assert processor.get_stats()["transient_failures"]["masters"] == 1


def test_a_rejection_outside_a_flush_still_vetoes_the_purge() -> None:
    """A hold's budget ends outside any flush; the engine suppresses failures in ``settled``."""
    observer = PostgreSQLBatchObserver()
    observer.accepted("artists", 0.0)
    observer.settled(entity="artists", result=DeliveryResult(Settlement.REJECT, "redelivery_exhausted"), duration_s=0.0, span=None)
    assert observer.had_dlq_nacks("artists")


def test_a_hold_returned_to_the_broker_does_not_veto_the_purge() -> None:
    observer = PostgreSQLBatchObserver()
    observer.accepted("artists", 0.0)
    observer.settled(entity="artists", result=DeliveryResult(Settlement.REQUEUE, "held_timeout"), duration_s=0.0, span=None)
    assert not observer.had_dlq_nacks("artists")
    assert not observer._accepted_at["artists"]


def test_the_requeue_budget_reaches_the_engine_policy() -> None:
    assert BatchConfig().runtime_policy().max_requeues == 60
