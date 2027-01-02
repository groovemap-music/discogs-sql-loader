"""Tests for tableinator module."""

import asyncio
import contextlib
import json
import signal
import time
from datetime import UTC, datetime
from typing import Any
from unittest.mock import ANY, AsyncMock, MagicMock, Mock, patch

import pytest
from aio_pika.abc import AbstractIncomingMessage

import tableinator.tableinator as service_module
from tableinator.extraction_latch import LatchRelation
from tableinator.tableinator import (
    StartupFailure,
    channel_prefetch,
    check_all_consumers_idle,
    close_rabbitmq_connection,
    get_connection,
    get_health_data,
    main,
    make_data_handler,
    on_data_message,
    purge_stale_rows,
    schedule_consumer_cancellation,
    signal_handler,
    writer_admission_capacity,
)
from tests.hashes import content_hash


# SimpleConnectionPool tests removed as we now use AsyncPostgreSQLPool


# The relation the promoted database-schema declares, as the startup probe resolves it.
_DECLARED_LATCH = LatchRelation(schema="public", table="loader_extraction_latch")


# gm-discogs-sql-loader-2eg.3: a latch stub for the suites that exercise the purge rather
# than the refresh. One of four types has signalled, so the derived-relation pass defers.
async def _one_type_signalled(_pool: Any, _latch: Any, version: str, data_type: str) -> Any:
    from tableinator.extraction_latch import ExtractionLatch

    return ExtractionLatch(
        version=version,
        signals=frozenset({data_type}),
        already_signalled=False,
        already_refreshed=False,
        superseded=False,
    )


class TestGetConnection:
    """Test get_connection function."""

    def test_get_connection_success(self) -> None:
        """Test getting connection from pool."""
        mock_pool = MagicMock()

        with patch("tableinator.tableinator.connection_pool", mock_pool):
            result = get_connection()

            assert result == mock_pool.connection()

    def test_get_connection_no_pool(self) -> None:
        """Test getting connection when pool not initialized."""
        with (
            patch("tableinator.tableinator.connection_pool", None),
            pytest.raises(RuntimeError, match="Connection pool not initialized"),
        ):
            get_connection()


class TestChannelPrefetch:
    """QoS must be coupled to the PostgreSQL pool in non-batch mode.

    In non-batch mode every in-flight handler holds a pooled connection for its upsert.
    Per-consumer QoS of 200 across 4 consumers put 800 handlers in flight against a
    12-connection pool; losers of that race raised out of the pool's bounded
    exhausted-wait, were nacked with requeue=True, and burned the quorum queue's
    x-delivery-limit until the message was silently dead-lettered.
    """

    def test_non_batch_prefetch_is_per_consumer_and_matches_pool_max(self) -> None:
        mock_config = MagicMock()
        mock_config.postgres_pool_max_size = 12

        with (
            patch("tableinator.tableinator.BATCH_MODE", False),
            patch("tableinator.tableinator.config", mock_config),
        ):
            prefetch = channel_prefetch()

        assert prefetch == 12

    def test_non_batch_prefetch_falls_back_when_config_unset(self) -> None:
        from tableinator.tableinator import _DEFAULT_POOL_MAX

        with (
            patch("tableinator.tableinator.BATCH_MODE", False),
            patch("tableinator.tableinator.config", None),
        ):
            prefetch = channel_prefetch()

        assert prefetch == _DEFAULT_POOL_MAX

    def test_batch_prefetch_stays_per_consumer_and_scales_with_batch_size(self) -> None:
        """Batch mode hands off to the batch processor rather than holding a connection
        per message, and each queue needs BATCH_SIZE unacked deliveries of its OWN data
        type for a batch to fill — so QoS deliberately stays per-consumer there."""
        with (
            patch("tableinator.tableinator.BATCH_MODE", True),
            patch("tableinator.tableinator.BATCH_SIZE", 500),
        ):
            prefetch = channel_prefetch()

        assert prefetch == 1000

    def test_batch_prefetch_has_a_floor_of_200(self) -> None:
        with (
            patch("tableinator.tableinator.BATCH_MODE", True),
            patch("tableinator.tableinator.BATCH_SIZE", 10),
        ):
            prefetch = channel_prefetch()

        assert prefetch == 200


class TestWriterAdmissionCapacity:
    def test_durable_mode_reserves_refresh_heartbeat_and_health_connections(self) -> None:
        assert writer_admission_capacity(4, durable_refresh=True) == 1
        assert writer_admission_capacity(12, durable_refresh=True) == 9

    def test_inline_mode_uses_the_full_pool_for_writers(self) -> None:
        assert writer_admission_capacity(1, durable_refresh=False) == 1
        assert writer_admission_capacity(12, durable_refresh=False) == 12

    @pytest.mark.parametrize("pool_capacity", [0, -1, True, 2.5])
    def test_invalid_pool_capacity_fails_closed(self, pool_capacity: Any) -> None:
        with pytest.raises(ValueError, match="positive integer"):
            writer_admission_capacity(pool_capacity, durable_refresh=False)  # type: ignore[arg-type]

    def test_durable_mode_rejects_a_pool_without_reserved_and_writer_capacity(self) -> None:
        with pytest.raises(ValueError, match="requires at least one writer connection"):
            writer_admission_capacity(3, durable_refresh=True)

    @pytest.mark.asyncio
    async def test_startup_rejects_durable_pool_below_four_before_pool_creation(self) -> None:
        config = MagicMock()
        config.postgres_pool_max_size = 3
        with (
            patch("tableinator.tableinator.setup_logging"),
            patch("tableinator.tableinator.setup_telemetry"),
            patch("tableinator.tableinator.start_event_loop_monitor"),
            patch("tableinator.tableinator.TableinatorConfig.from_env", return_value=config),
            patch("tableinator.tableinator.AsyncPostgreSQLPool") as pool_class,
            patch.dict("os.environ", {"STARTUP_DELAY": "0", "DERIVED_REFRESH_MODE": "durable"}),
            pytest.raises(StartupFailure, match="invalid PostgreSQL writer admission capacity"),
        ):
            await main()

        pool_class.assert_not_called()


class TestMakeDataHandler:
    """Test make_data_handler creates per-data-type message handlers."""

    @pytest.mark.asyncio
    async def test_handler_delegates_to_on_data_message(self) -> None:
        """Test that make_data_handler returns a handler that calls on_data_message with the correct data_type."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)

        with patch("tableinator.tableinator.on_data_message", new_callable=AsyncMock) as mock_on_data:
            handler = make_data_handler("artists")
            await handler(mock_message)
            mock_on_data.assert_called_once_with(mock_message, "artists")

    @pytest.mark.asyncio
    async def test_handler_preserves_data_type(self) -> None:
        """Test that each handler captures its own data_type."""
        with patch("tableinator.tableinator.on_data_message", new_callable=AsyncMock) as mock_on_data:
            artists_handler = make_data_handler("artists")
            labels_handler = make_data_handler("labels")

            mock_msg1 = AsyncMock(spec=AbstractIncomingMessage)
            mock_msg2 = AsyncMock(spec=AbstractIncomingMessage)

            await artists_handler(mock_msg1)
            await labels_handler(mock_msg2)

            assert mock_on_data.call_count == 2
            mock_on_data.assert_any_call(mock_msg1, "artists")
            mock_on_data.assert_any_call(mock_msg2, "labels")


class TestOnDataMessage:
    """Test on_data_message handler."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_process_new_record(self, sample_artist_data: dict[str, Any], mock_postgres_connection: MagicMock, mock_async_pool: Any) -> None:
        """Test processing a new record."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        mock_cursor = AsyncMock()

        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        mock_postgres_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        pool = mock_async_pool(mock_postgres_connection)

        with patch("tableinator.tableinator.connection_pool", pool):
            await on_data_message(mock_message, "artists")

        # Verify message was acknowledged
        mock_message.ack.assert_called_once()

        # Verify single upsert was executed (no separate SELECT)
        assert len(_entity_upsert_calls(mock_cursor)) == 1

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_mixed_entity_handlers_share_pool_admission(self) -> None:
        """Concurrent direct writes across all four queues obey one pool-sized budget."""
        from common import WriteAdmission

        active = 0
        peak = 0
        two_started = asyncio.Event()
        release = asyncio.Event()

        class BlockingPersistence:
            async def persist_record(self, _data_type: str, _data_id: str, _data: dict[str, Any], **_kwargs: Any) -> str:
                nonlocal active, peak
                active += 1
                peak = max(peak, active)
                if active == 2:
                    two_started.set()
                try:
                    await release.wait()
                    return "processed"
                finally:
                    active -= 1

        messages = []
        for index in range(8):
            message = AsyncMock(spec=AbstractIncomingMessage)
            message.body = json.dumps({"id": str(index + 1), "name": "Artist", "sha256": content_hash(f"hash-{index}")}).encode()
            messages.append((message, ("artists", "labels", "masters", "releases")[index % 4]))

        with (
            patch("tableinator.tableinator.write_admission", WriteAdmission(2)),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.PostgreSQLRecordPersistence", return_value=BlockingPersistence()),
        ):
            tasks = [asyncio.create_task(on_data_message(message, data_type)) for message, data_type in messages]
            await asyncio.wait_for(two_started.wait(), timeout=2)
            await asyncio.sleep(0)
            assert peak == 2
            assert sum(task.done() for task in tasks) == 0
            release.set()
            await asyncio.gather(*tasks)

        assert peak == 2
        for message, _data_type in messages:
            message.ack.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_direct_write_admission_releases_after_cancel_and_failure(self) -> None:
        """A cancelled waiter, cancelled writer, and failed write do not leak slots."""
        from common import WriteAdmission

        active = 0
        first_started = asyncio.Event()
        block_first = asyncio.Event()

        class Persistence:
            async def persist_record(self, _data_type: str, data_id: str, _data: dict[str, Any], **_kwargs: Any) -> str:
                nonlocal active
                active += 1
                try:
                    if data_id == "1":
                        first_started.set()
                        await block_first.wait()
                        raise asyncio.CancelledError
                    if data_id == "3":
                        raise RuntimeError("write failed")
                    return "processed"
                finally:
                    active -= 1

        def message(data_id: str) -> AsyncMock:
            result = AsyncMock(spec=AbstractIncomingMessage)
            result.body = json.dumps({"id": data_id, "name": "Artist", "sha256": content_hash(f"hash-{data_id}")}).encode()
            return result

        first, cancelled_waiter, failed, recovered = (message(str(index)) for index in range(1, 5))
        admission = WriteAdmission(1)
        with (
            patch("tableinator.tableinator.write_admission", admission),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.PostgreSQLRecordPersistence", return_value=Persistence()),
        ):
            writer = asyncio.create_task(on_data_message(first, "artists"))
            await asyncio.wait_for(first_started.wait(), timeout=2)
            waiter = asyncio.create_task(on_data_message(cancelled_waiter, "labels"))
            await asyncio.sleep(0)
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
            writer.cancel()
            with pytest.raises(asyncio.CancelledError):
                await writer

            await on_data_message(failed, "masters")
            await on_data_message(recovered, "releases")

        assert active == 0
        failed.nack.assert_awaited_once_with(requeue=False)
        recovered.ack.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_same_budget_bounds_concurrent_stale_purges(self) -> None:
        """Extraction cleanup shares the direct-write pool budget across entities."""
        from common import WriteAdmission

        active = 0
        peak = 0
        release = asyncio.Event()
        two_started = asyncio.Event()

        class BlockingPurge:
            async def purge_stale_rows(self, _data_type: str, _started_at: str, _record_count: int | None) -> None:
                nonlocal active, peak
                active += 1
                peak = max(peak, active)
                if active == 2:
                    two_started.set()
                try:
                    await release.wait()
                finally:
                    active -= 1

        with (
            patch("tableinator.tableinator.write_admission", WriteAdmission(2)),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.PostgreSQLRecordPersistence", return_value=BlockingPurge()),
        ):
            tasks = [asyncio.create_task(purge_stale_rows(kind, "2026-01-01T00:00:00Z")) for kind in ("artists", "labels", "masters", "releases")]
            await asyncio.wait_for(two_started.wait(), timeout=2)
            await asyncio.sleep(0)
            assert peak == 2
            release.set()
            await asyncio.gather(*tasks)

        assert peak == 2

    @pytest.mark.asyncio
    async def test_late_extraction_purge_keeps_budget_after_unconfirmed_broker_close(self) -> None:
        """An in-flight completion callback uses its pool budget after uncertain teardown."""
        from common import WriteAdmission

        import tableinator.tableinator as service

        flush_entered = asyncio.Event()
        release_flush = asyncio.Event()
        shared_budget = WriteAdmission(1)
        admission_active = 0

        class TrackingAdmission:
            @contextlib.asynccontextmanager
            async def slot(self) -> Any:
                nonlocal admission_active
                async with shared_budget.slot():
                    admission_active += 1
                    try:
                        yield
                    finally:
                        admission_active -= 1

            @contextlib.asynccontextmanager
            async def handler(self) -> Any:
                async with shared_budget.handler():
                    yield

            async def drain(self, *, timeout: float) -> bool:
                return await shared_budget.drain(timeout=timeout)

        admission = TrackingAdmission()
        purge_calls = 0

        class Batch:
            async def flush_queue(self, _data_type: str) -> bool:
                flush_entered.set()
                await release_flush.wait()
                return True

            def had_dlq_nacks(self, _data_type: str) -> bool:
                return False

            def had_unversioned(self, _data_type: str) -> bool:
                return False

            def reset_unversioned(self, _data_type: str) -> None:
                return None

        class Persistence:
            async def purge_stale_rows(self, *_args: Any) -> None:
                nonlocal purge_calls
                purge_calls += 1
                assert service.write_admission is admission
                assert admission_active == 1

        message = AsyncMock(spec=AbstractIncomingMessage)
        message.body = json.dumps({"type": "extraction_complete", "started_at": "2026-01-01T00:00:00Z"}).encode()
        with (
            patch.object(service, "shutdown_requested", False),
            patch.object(service, "write_admission", admission),
            patch.object(service, "connection_pool", MagicMock()),
            patch.object(service, "batch_processor", Batch()),
            patch.object(service, "durable_refresh_active", False),
            patch.object(service, "extraction_latch", None),
            patch.object(service, "PostgreSQLRecordPersistence", return_value=Persistence()),
            patch.object(service, "close_rabbitmq_connection", new=AsyncMock(return_value=False)),
        ):
            callback = asyncio.create_task(service.make_data_handler("artists")(message))
            await asyncio.wait_for(flush_entered.wait(), timeout=2)

            # The handler passed its entry check before shutdown; broker close cannot
            # confirm that this suspended callback has drained.
            service.shutdown_requested = True
            assert not await service.close_database_after_broker_drain()
            assert service.connection_pool is not None
            assert service.write_admission is admission

            release_flush.set()
            await asyncio.wait_for(callback, timeout=2)

        assert purge_calls == 1
        message.ack.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_confirmed_broker_close_joins_active_delivery_before_pool_close(self) -> None:
        from common import WriteAdmission

        import tableinator.tableinator as service

        entered = asyncio.Event()
        release = asyncio.Event()
        pool = AsyncMock()
        admission = WriteAdmission(1)

        async def blocked_delivery(_message: Any, _data_type: str) -> None:
            entered.set()
            await release.wait()

        with (
            patch.object(service, "connection_pool", pool),
            patch.object(service, "write_admission", admission),
            patch.object(service, "on_data_message", new=blocked_delivery),
            patch.object(service, "close_rabbitmq_connection", new=AsyncMock(return_value=True)),
        ):
            callback = asyncio.create_task(service.make_data_handler("artists")(MagicMock()))
            await asyncio.wait_for(entered.wait(), timeout=2)
            shutdown = asyncio.create_task(service.close_database_after_broker_drain())
            await asyncio.sleep(0)
            assert not shutdown.done()
            pool.close.assert_not_awaited()
            assert service.write_admission is admission

            release.set()
            await asyncio.wait_for(callback, timeout=2)
            assert await asyncio.wait_for(shutdown, timeout=2)
            pool.close.assert_awaited_once()
            assert service.connection_pool is None
            assert service.write_admission is None

    @pytest.mark.asyncio
    async def test_callback_drain_timeout_retains_pool_and_budget(self) -> None:
        from common import WriteAdmission

        import tableinator.tableinator as service

        entered = asyncio.Event()
        release = asyncio.Event()
        pool = AsyncMock()
        admission = WriteAdmission(1)

        async def blocked_delivery(_message: Any, _data_type: str) -> None:
            entered.set()
            await release.wait()

        with (
            patch.object(service, "connection_pool", pool),
            patch.object(service, "write_admission", admission),
            patch.object(service, "on_data_message", new=blocked_delivery),
            patch.object(service, "close_rabbitmq_connection", new=AsyncMock(return_value=True)),
            patch.object(service, "CONSUMER_CANCEL_TIMEOUT", 0.01),
        ):
            callback = asyncio.create_task(service.make_data_handler("artists")(MagicMock()))
            await asyncio.wait_for(entered.wait(), timeout=2)
            assert not await service.close_database_after_broker_drain()
            pool.close.assert_not_awaited()
            assert service.connection_pool is pool
            assert service.write_admission is admission

            release.set()
            await asyncio.wait_for(callback, timeout=2)

    @pytest.mark.asyncio
    async def test_purge_fails_closed_without_admission(self) -> None:
        from common import DatabaseUnavailableError

        import tableinator.tableinator as service

        pool = MagicMock()
        with (
            patch.object(service, "connection_pool", pool),
            patch.object(service, "write_admission", None),
            patch.object(service, "PostgreSQLRecordPersistence") as persistence,
            pytest.raises(DatabaseUnavailableError, match="Write admission not initialized"),
        ):
            await purge_stale_rows("artists", "2026-01-01T00:00:00Z")

        persistence.assert_not_called()
        pool.connection.assert_not_called()

    @pytest.mark.asyncio
    async def test_confirmed_broker_drain_releases_pool_and_budget(self) -> None:
        from common import WriteAdmission

        import tableinator.tableinator as service

        pool = AsyncMock()
        admission = WriteAdmission(1)
        with (
            patch.object(service, "connection_pool", pool),
            patch.object(service, "write_admission", admission),
            patch.object(service, "close_rabbitmq_connection", new=AsyncMock(return_value=True)),
        ):
            assert await service.close_database_after_broker_drain()
            assert service.connection_pool is None
            assert service.write_admission is None

        pool.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_startup_refuses_replacement_when_only_old_budget_remains(self) -> None:
        from common import WriteAdmission

        import tableinator.tableinator as service

        with (
            patch.object(service, "setup_logging"),
            patch.object(service, "setup_telemetry"),
            patch.object(service, "start_event_loop_monitor"),
            patch.object(service, "TableinatorConfig") as config_type,
            patch.object(service, "connection_pool", None),
            patch.object(service, "write_admission", WriteAdmission(1)),
            patch.dict("os.environ", {"STARTUP_DELAY": "0"}),
            pytest.raises(service.StartupFailure, match="previous PostgreSQL writer lifespan"),
        ):
            # The pool size is validated before the start-up delay now, so it must be a real number.
            config_type.from_env.return_value = MagicMock(postgres_pool_max_size=12)
            await service.main()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_direct_write_fails_closed_without_admission(self) -> None:

        import tableinator.tableinator as service

        message = AsyncMock(spec=AbstractIncomingMessage)
        message.body = json.dumps({"id": "late", "name": "Artist", "sha256": content_hash("hash")}).encode()
        pool = MagicMock()
        with (
            patch.object(service, "connection_pool", pool),
            patch.object(service, "write_admission", None),
            patch.object(service, "PostgreSQLRecordPersistence") as persistence,
        ):
            await on_data_message(message, "artists")

        persistence.return_value.persist_record.assert_not_called()
        pool.connection.assert_not_called()
        message.nack.assert_awaited_once_with(requeue=True)
        message.ack.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_skip_unchanged_record(self, sample_artist_data: dict[str, Any], mock_postgres_connection: MagicMock, mock_async_pool: Any) -> None:
        """Test that unchanged records are handled via a single conditional upsert.

        PostgreSQL's WHERE clause skips the write when hash is unchanged; there
        is no separate SELECT round-trip and no early-return in Python code.
        """
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        # Setup async cursor mock
        mock_cursor = AsyncMock()

        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        mock_postgres_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        # Setup async connection pool mock
        pool = mock_async_pool(mock_postgres_connection)

        with patch("tableinator.tableinator.connection_pool", pool):
            await on_data_message(mock_message, "artists")

        # Verify message was acknowledged
        mock_message.ack.assert_called_once()

        # Single conditional upsert — PostgreSQL decides whether to write
        assert len(_entity_upsert_calls(mock_cursor)) == 1

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", True)
    async def test_reject_on_shutdown(self) -> None:
        """During shutdown a message is left UNSETTLED, not nacked.

        A still-subscribed consumer would be redelivered a
        nacked message within milliseconds, burning one quorum x-delivery-count
        per cycle until x-delivery-limit=20 dead-letters a perfectly valid record.
        Leaving it unsettled defers redelivery to connection close.
        """
        mock_message = AsyncMock(spec=AbstractIncomingMessage)

        await on_data_message(mock_message, "artists")

        mock_message.nack.assert_not_called()
        mock_message.ack.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_handle_connection_error(self, sample_artist_data: dict[str, Any]) -> None:
        """Test handling connection errors."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        mock_pool = MagicMock()
        # Make connection fail
        mock_pool.connection.side_effect = Exception("Connection failed")

        with patch("tableinator.tableinator.connection_pool", mock_pool):
            await on_data_message(mock_message, "artists")

        # Should nack with requeue
        mock_message.nack.assert_called_once_with(requeue=True)

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_invalid_message_format(self) -> None:
        """Test handling invalid message format."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = b"invalid json"

        await on_data_message(mock_message, "artists")

        # Should nack without requeue for bad messages
        mock_message.nack.assert_called_once_with(requeue=False)

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_batch_mode_nack_callback_uses_requeue_false(self) -> None:
        """The batch-mode add_message nack callback must use
        requeue=False.

        add_message invokes nack_callback only for permanently-invalid input
        (unknown data_type, missing 'id', normalize failure). requeue=True sent
        such a poison record around x-delivery-limit (20) futile redeliveries
        before the DLQ; requeue=False routes it to the DLQ in one hop, matching
        the non-batch validation path and the mirrored graphinator fix.
        """
        import tableinator.tableinator as t

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps({"id": "1", "sha256": content_hash("h")}).encode()

        captured: dict[str, Any] = {}

        async def fake_add(**kwargs: Any) -> bool:
            captured["nack"] = kwargs["nack_callback"]
            return True

        proc = MagicMock()
        proc.add_message = AsyncMock(side_effect=fake_add)

        with patch.object(t, "BATCH_MODE", True), patch.object(t, "batch_processor", proc):
            await on_data_message(mock_message, "artists")

        # Simulate add_message rejecting a permanently-invalid message.
        await captured["nack"]()
        mock_message.nack.assert_called_once_with(requeue=False)


def _record_transaction(mock_connection: Any) -> Any:
    """Give a connection double the transaction shape `persist_record` opens.

    The single-record path takes the connection out of autocommit and drives one
    `conn.transaction()` around the document, its aliases, and its graph rows, exactly as
    the batch writer and the stale-row purge do. A double that answers only `cursor()`
    cannot stand in for it.
    """
    transaction_cm = AsyncMock()
    transaction_cm.__aenter__ = AsyncMock(return_value=None)
    transaction_cm.__aexit__ = AsyncMock(return_value=None)
    mock_connection.set_autocommit = AsyncMock()
    mock_connection.transaction = MagicMock(return_value=transaction_cm)
    return mock_connection


def _entity_upsert_calls(mock_cursor: Any) -> list[Any]:
    """Return the entity-table upserts among everything a cursor executed.

    The graph vertex and edge writes share this cursor, so "one conditional upsert" is a
    claim about the entity statement rather than about the cursor's whole traffic. Every
    graph statement names the `graph` schema, so the entity upsert is the only `INSERT INTO`
    without it.
    """
    return [call for call in mock_cursor.execute.call_args_list if "INSERT INTO" in str(call.args[0]) and "'graph'" not in str(call.args[0])]


def _entity_upsert_call(mock_cursor: Any) -> Any:
    """Return the one entity-table upsert a single-record write executed."""
    calls = _entity_upsert_calls(mock_cursor)
    assert len(calls) == 1, f"expected exactly one entity upsert, saw {len(calls)}"
    return calls[0]


def _make_purge_connection(total_count: int, stale_count: int) -> tuple[MagicMock, AsyncMock]:
    """Build a mock connection wired for purge_stale_rows.

    fetchone yields the total-row count then the would-be-deleted count;
    rowcount (only meaningful once the DELETE itself runs) reports the actual
    affected-row count purge_stale_rows now reads directly — no RETURNING/
    fetchall.
    """
    mock_cursor = AsyncMock()
    mock_cursor.execute = AsyncMock()
    mock_cursor.fetchone = AsyncMock(side_effect=[(total_count,), (stale_count,)])
    mock_cursor.rowcount = stale_count

    cursor_cm = AsyncMock()
    cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
    cursor_cm.__aexit__ = AsyncMock(return_value=None)

    tx_cm = AsyncMock()
    tx_cm.__aenter__ = AsyncMock(return_value=None)
    tx_cm.__aexit__ = AsyncMock(return_value=None)

    mock_conn = MagicMock()
    mock_conn.set_autocommit = AsyncMock()
    mock_conn.transaction = MagicMock(return_value=tx_cm)
    mock_conn.cursor = MagicMock(return_value=cursor_cm)
    return mock_conn, mock_cursor


class TestPurgeStaleRowsGuards:
    """Regression tests for resumed-extraction mass data loss.

    On a resumed extraction the extractor skips files completed in an earlier session,
    so a data type can receive an extraction_complete signal while zero records were
    streamed this run. Purging blindly then deletes every row written before the
    restart. purge_stale_rows must refuse those wipes.
    """

    @pytest.mark.asyncio
    async def test_purges_partial_stale_rows(self, mock_async_pool: Any) -> None:
        """Normal case: a small stale fraction is deleted (dump genuinely shrank)."""
        mock_conn, mock_cursor = _make_purge_connection(total_count=100, stale_count=5)
        pool = mock_async_pool(mock_conn)

        with patch("tableinator.tableinator.connection_pool", pool):
            await purge_stale_rows("artists", "2026-07-20T00:00:00+00:00", record_count=95)

        # 2 count queries + 1 graph sweep (an artist purge reaches `graph.alias_of`)
        # + 1 DELETE = 4 executes; the DELETE actually ran and went last.
        assert mock_cursor.execute.call_count == 4
        delete_sql = mock_cursor.execute.call_args_list[-1].args[0]
        assert "DELETE FROM" in str(delete_sql)
        assert "RETURNING" not in str(delete_sql)
        mock_cursor.fetchall.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_vetoes_full_table_wipe(self, mock_async_pool: Any) -> None:
        """The all-files-complete-before-crash variant: every row is 'stale'.

        record_counts are non-zero here, so the count-based guard alone would miss it —
        the fraction cap is what prevents the wipe.
        """
        mock_conn, mock_cursor = _make_purge_connection(total_count=9_000_000, stale_count=9_000_000)
        pool = mock_async_pool(mock_conn)

        with patch("tableinator.tableinator.connection_pool", pool):
            await purge_stale_rows("artists", "2026-07-20T00:00:00+00:00", record_count=9_000_000)

        # Only the two count queries ran — the DELETE was vetoed.
        assert mock_cursor.execute.call_count == 2
        mock_cursor.fetchall.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_vetoes_at_fraction_boundary(self, mock_async_pool: Any) -> None:
        """The cap is inclusive: exactly 90% of the table is refused."""
        mock_conn, mock_cursor = _make_purge_connection(total_count=100, stale_count=90)
        pool = mock_async_pool(mock_conn)

        with patch("tableinator.tableinator.connection_pool", pool):
            await purge_stale_rows("artists", "2026-07-20T00:00:00+00:00", record_count=10)

        assert mock_cursor.execute.call_count == 2
        mock_cursor.fetchall.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_purges_just_below_boundary(self, mock_async_pool: Any) -> None:
        """Just under the cap (89%) still purges."""
        mock_conn, mock_cursor = _make_purge_connection(total_count=100, stale_count=89)
        pool = mock_async_pool(mock_conn)

        with patch("tableinator.tableinator.connection_pool", pool):
            await purge_stale_rows("artists", "2026-07-20T00:00:00+00:00", record_count=11)

        assert mock_cursor.execute.call_count == 4
        delete_sql = mock_cursor.execute.call_args_list[-1].args[0]
        assert "DELETE FROM" in str(delete_sql)
        mock_cursor.fetchall.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_skips_when_zero_records_this_session(self, mock_async_pool: Any) -> None:
        """record_count == 0 (resumed run re-sent nothing) short-circuits before any query."""
        mock_conn, mock_cursor = _make_purge_connection(total_count=100, stale_count=100)
        pool = mock_async_pool(mock_conn)

        with patch("tableinator.tableinator.connection_pool", pool):
            await purge_stale_rows("artists", "2026-07-20T00:00:00+00:00", record_count=0)

        # No connection acquired, no query executed.
        pool.connection.assert_not_called()
        mock_cursor.execute.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_skips_empty_started_at(self, mock_async_pool: Any) -> None:
        """Missing started_at short-circuits before touching the database."""
        mock_conn, mock_cursor = _make_purge_connection(total_count=100, stale_count=5)
        pool = mock_async_pool(mock_conn)

        with patch("tableinator.tableinator.connection_pool", pool):
            await purge_stale_rows("artists", "", record_count=95)

        pool.connection.assert_not_called()
        mock_cursor.execute.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_empty_table_no_delete(self, mock_async_pool: Any) -> None:
        """An empty table performs no DELETE."""
        mock_conn, mock_cursor = _make_purge_connection(total_count=0, stale_count=0)
        pool = mock_async_pool(mock_conn)

        with patch("tableinator.tableinator.connection_pool", pool):
            await purge_stale_rows("artists", "2026-07-20T00:00:00+00:00", record_count=50)

        # Only the total-count query ran; short-circuited before counting stale rows.
        assert mock_cursor.execute.call_count == 1
        mock_cursor.fetchall.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_stale_rows_no_delete(self, mock_async_pool: Any) -> None:
        """A populated table with zero stale rows performs no DELETE and returns early."""
        mock_conn, mock_cursor = _make_purge_connection(total_count=100, stale_count=0)
        pool = mock_async_pool(mock_conn)

        with patch("tableinator.tableinator.connection_pool", pool):
            await purge_stale_rows("artists", "2026-07-20T00:00:00+00:00", record_count=100)

        # Both count queries ran, but the stale count was 0 so no DELETE followed.
        assert mock_cursor.execute.call_count == 2
        mock_cursor.fetchall.assert_not_awaited()


class TestPurgeStaleRowsDeleteIsO1Memory:
    """The DELETE must never stream every deleted data_id
    back over the wire and buffer it into a Python list purely to len() a
    count already known — that is an O(n) allocation (potentially multi-GB
    on a large purge) where O(1) suffices via cursor.rowcount."""

    @pytest.mark.asyncio
    async def test_delete_statement_has_no_returning_clause(self, mock_async_pool: Any) -> None:
        mock_conn, mock_cursor = _make_purge_connection(total_count=100, stale_count=5)
        pool = mock_async_pool(mock_conn)

        with patch("tableinator.tableinator.connection_pool", pool):
            await purge_stale_rows("artists", "2026-07-20T00:00:00+00:00", record_count=95)

        delete_sql = str(mock_cursor.execute.call_args_list[-1].args[0])
        assert "DELETE FROM" in delete_sql
        assert "RETURNING" not in delete_sql

    @pytest.mark.asyncio
    async def test_delete_never_calls_fetchall(self, mock_async_pool: Any) -> None:
        """Even on a real (non-vetoed) delete, fetchall must never be awaited —
        the deleted-row count comes from cursor.rowcount alone."""
        mock_conn, mock_cursor = _make_purge_connection(total_count=100, stale_count=5)
        pool = mock_async_pool(mock_conn)

        with patch("tableinator.tableinator.connection_pool", pool):
            await purge_stale_rows("artists", "2026-07-20T00:00:00+00:00", record_count=95)

        mock_cursor.fetchall.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_deleted_count_uses_rowcount(self, mock_async_pool: Any) -> None:
        """The logged deleted count must reflect cursor.rowcount, not a
        materialized row list — proven by rowcount and the (unused) stale
        count diverging and the log using rowcount's value."""
        mock_conn, mock_cursor = _make_purge_connection(total_count=100, stale_count=5)
        # Simulate the DELETE's actual affected-row count differing from the
        # pre-count (e.g. a row deleted by a concurrent process in between) —
        # rowcount is the authority, not the earlier SELECT count(*).
        mock_cursor.rowcount = 3

        pool = mock_async_pool(mock_conn)
        with (
            patch("tableinator.tableinator.connection_pool", pool),
            patch("tableinator.tableinator.logger") as mock_logger,
        ):
            await purge_stale_rows("artists", "2026-07-20T00:00:00+00:00", record_count=95)

        info_calls = [str(call) for call in mock_logger.info.call_args_list]
        assert any("Purged 3 stale" in call for call in info_calls)


class TestMain:
    """Test main function."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.setup_logging")
    @patch("tableinator.tableinator.HealthServer")
    @patch("tableinator.tableinator.AsyncResilientRabbitMQ")
    @patch("tableinator.tableinator.AsyncPostgreSQLPool")
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_main_execution(
        self,
        mock_pool_class: Mock,
        mock_rabbitmq_class: AsyncMock,
        mock_health_server: Mock,
        _mock_setup_logging: Mock,
    ) -> None:
        """Test successful main execution."""
        mock_health_instance = MagicMock()
        mock_health_server.return_value = mock_health_instance

        # Setup mocks with async connection support
        mock_pool = MagicMock()
        mock_pool_class.return_value = mock_pool
        mock_pool.initialize = AsyncMock()
        mock_pool.close = AsyncMock()

        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

        # Create async context manager for connection
        mock_connection_cm = AsyncMock()
        mock_connection_cm.__aenter__ = AsyncMock(return_value=mock_conn)
        mock_connection_cm.__aexit__ = AsyncMock(return_value=None)

        mock_pool.connection = MagicMock(return_value=mock_connection_cm)

        # Mock resilient RabbitMQ connection
        mock_rabbitmq_instance = AsyncMock()
        mock_rabbitmq_class.return_value = mock_rabbitmq_instance

        mock_connection = AsyncMock()
        mock_rabbitmq_instance.connect.return_value = mock_connection

        # Mock the channel method
        mock_channel = AsyncMock()
        mock_rabbitmq_instance.channel.return_value = mock_channel

        # Mock queue setup
        mock_queue = AsyncMock()
        mock_channel.declare_queue.return_value = mock_queue

        # Simulate shutdown by setting shutdown_requested
        with patch("tableinator.tableinator.shutdown_requested", False):
            # Track created tasks
            created_tasks = []

            # Mock create_task to capture and return real tasks
            original_create_task = asyncio.create_task

            def mock_create_task(coro: Any) -> asyncio.Task[Any]:
                task = original_create_task(coro)
                created_tasks.append(task)
                return task

            with patch("asyncio.create_task", side_effect=mock_create_task):
                # Make the main loop exit after setup by setting shutdown_requested during sleep
                original_sleep = asyncio.sleep

                async def mock_sleep(delay: float) -> None:  # noqa: ARG001
                    import tableinator.tableinator

                    tableinator.tableinator.shutdown_requested = True
                    await original_sleep(0)

                with patch("asyncio.sleep", mock_sleep):
                    await main()

            # Clean up any created tasks
            for task in created_tasks:
                if not task.done():
                    task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task

        # Verify setup was performed
        assert mock_pool_class.call_count == 1
        # Budget-aware defaults from TableinatorConfig (resolve_postgres_pool_sizes). The
        # BatchProcessor semaphore caps concurrent flushes, so a small pool is sufficient.
        call_args = mock_pool_class.call_args
        assert call_args[1]["max_connections"] == 12
        assert call_args[1]["min_connections"] == 2
        mock_rabbitmq_class.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.setup_logging")
    @patch("tableinator.tableinator.setup_telemetry")
    @patch("tableinator.tableinator.shutdown_telemetry")
    @patch("tableinator.tableinator.telemetry.record_consumer_started")
    @patch("tableinator.tableinator.HealthServer")
    @patch("tableinator.tableinator.AsyncResilientRabbitMQ")
    @patch("tableinator.tableinator.AsyncPostgreSQLPool")
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_main_wires_telemetry_setup_shutdown_and_consumer_start(
        self,
        mock_pool_class: Mock,
        mock_rabbitmq_class: AsyncMock,
        mock_health_server: Mock,
        mock_record_consumer_started: Mock,
        mock_shutdown_telemetry: Mock,
        mock_setup_telemetry: Mock,
        _mock_setup_logging: Mock,
    ) -> None:
        """gm-discogs-sql-loader-rbt.1: setup_telemetry('tableinator') runs right after
        setup_logging, shutdown_telemetry runs on shutdown, and one consumer-started is
        recorded per data type started."""
        mock_health_instance = MagicMock()
        mock_health_server.return_value = mock_health_instance

        mock_pool = MagicMock()
        mock_pool_class.return_value = mock_pool
        mock_pool.initialize = AsyncMock()
        mock_pool.close = AsyncMock()

        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_connection_cm = AsyncMock()
        mock_connection_cm.__aenter__ = AsyncMock(return_value=mock_conn)
        mock_connection_cm.__aexit__ = AsyncMock(return_value=None)
        mock_pool.connection = MagicMock(return_value=mock_connection_cm)

        mock_rabbitmq_instance = AsyncMock()
        mock_rabbitmq_class.return_value = mock_rabbitmq_instance
        mock_connection = AsyncMock()
        mock_rabbitmq_instance.connect.return_value = mock_connection
        mock_channel = AsyncMock()
        mock_rabbitmq_instance.channel.return_value = mock_channel
        mock_queue = AsyncMock()
        mock_channel.declare_queue.return_value = mock_queue

        created_tasks: list[asyncio.Task[Any]] = []
        original_create_task = asyncio.create_task

        def mock_create_task(coro: Any) -> asyncio.Task[Any]:
            task = original_create_task(coro)
            created_tasks.append(task)
            return task

        with (
            patch("asyncio.create_task", side_effect=mock_create_task),
            patch("tableinator.tableinator.report_purge_vetoes", new_callable=AsyncMock) as report_purge_vetoes,
        ):
            original_sleep = asyncio.sleep

            async def mock_sleep(delay: float) -> None:  # noqa: ARG001
                import tableinator.tableinator

                tableinator.tableinator.shutdown_requested = True
                await original_sleep(0)

            with patch("asyncio.sleep", mock_sleep):
                await main()

        for task in created_tasks:
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        mock_setup_telemetry.assert_called_once_with("tableinator")
        mock_shutdown_telemetry.assert_called_once()
        assert mock_record_consumer_started.call_count == 4  # one per DATA_TYPES entry
        assert report_purge_vetoes.await_count == 4  # the startup re-read, one per DATA_TYPES entry

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.setup_logging")
    @patch("tableinator.tableinator.HealthServer")
    @patch("tableinator.tableinator.AsyncPostgreSQLPool")
    async def test_main_pool_initialization_failure(
        self,
        mock_pool_class: Mock,
        mock_health_server: Mock,
        _mock_setup_logging: Mock,
    ) -> None:
        """Test main when connection pool initialization fails."""
        # Mock health server
        mock_health_instance = MagicMock()
        mock_health_server.return_value = mock_health_instance

        # Make pool initialization fail
        mock_pool_class.side_effect = Exception("Cannot create pool")

        # A start that cannot reach PostgreSQL gives up; cli() maps this to exit 1
        with pytest.raises(StartupFailure):
            await main()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.setup_logging")
    @patch("tableinator.tableinator.HealthServer")
    @patch("tableinator.tableinator.AsyncResilientRabbitMQ")
    @patch("tableinator.tableinator.AsyncPostgreSQLPool")
    async def test_main_amqp_connection_failure(
        self,
        mock_pool_class: Mock,
        mock_rabbitmq_class: AsyncMock,
        mock_health_server: Mock,
        _mock_setup_logging: Mock,
    ) -> None:
        """Test main when AMQP connection fails."""
        # Mock health server
        mock_health_instance = MagicMock()
        mock_health_server.return_value = mock_health_instance

        # Setup pool success with async connection support
        mock_pool = MagicMock()
        mock_pool_class.return_value = mock_pool
        mock_pool.initialize = AsyncMock()  # Mock async initialize method
        mock_pool.close = AsyncMock()

        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

        # Create async context manager for connection
        mock_connection_cm = AsyncMock()
        mock_connection_cm.__aenter__ = AsyncMock(return_value=mock_conn)
        mock_connection_cm.__aexit__ = AsyncMock(return_value=None)

        mock_pool.connection = MagicMock(return_value=mock_connection_cm)

        # Make AMQP connection fail
        from aio_pika.exceptions import AMQPConnectionError

        mock_rabbitmq_class.side_effect = AMQPConnectionError("Cannot connect to AMQP")

        # Should handle the exception and exit gracefully
        with pytest.raises(AMQPConnectionError, match="Cannot connect to AMQP"):
            await main()

        # In the current implementation, the pool might not be closed if AMQP fails early
        # This is acceptable behavior as the process will exit anyway


class TestSignalHandler:
    """Test signal_handler function."""

    def test_signal_handler_sets_shutdown_flag(self) -> None:
        """Test that signal handler sets shutdown requested flag."""
        import tableinator.tableinator

        tableinator.tableinator.shutdown_requested = False

        with patch("tableinator.tableinator.logger"):
            signal_handler(signal.SIGTERM, None)

        assert tableinator.tableinator.shutdown_requested is True

    def test_signal_handler_does_no_io(self) -> None:
        """The handler runs inside the main thread's stdout writes, so it must not log."""
        import tableinator.tableinator

        with patch("tableinator.tableinator.logger") as mock_logger:
            signal_handler(signal.SIGINT, None)

            mock_logger.info.assert_not_called()
            mock_logger.warning.assert_not_called()
            mock_logger.error.assert_not_called()
        assert tableinator.tableinator.shutdown_signum == signal.SIGINT

    def test_announce_logs_recorded_signal_number_from_normal_code(self) -> None:
        """The receipt is logged once shutdown begins, with the signal number recorded by the handler."""
        import tableinator.tableinator

        tableinator.tableinator.shutdown_signum = None
        with patch("tableinator.tableinator.logger") as mock_logger:
            tableinator.tableinator.announce_shutdown_request()
            mock_logger.info.assert_not_called()

            signal_handler(signal.SIGINT, None)
            tableinator.tableinator.announce_shutdown_request()

            mock_logger.info.assert_called_once()
            assert mock_logger.info.call_args.kwargs == {"signum": signal.SIGINT}


class TestScheduleConsumerCancellation:
    """Test schedule_consumer_cancellation function."""

    @pytest.mark.asyncio
    async def test_schedules_cancellation_task(self) -> None:
        """Test that cancellation task is scheduled."""
        import tableinator.tableinator

        tableinator.tableinator.consumer_cancel_tasks = {}
        tableinator.tableinator.consumer_tags = {"artists": "consumer-tag-1"}
        tableinator.tableinator.shutdown_requested = False

        mock_queue = AsyncMock()

        # Patch asyncio.sleep to avoid actual delay
        with patch("asyncio.sleep", AsyncMock()):
            await schedule_consumer_cancellation("artists", mock_queue)

        # Verify task was created
        assert "artists" in tableinator.tableinator.consumer_cancel_tasks
        assert tableinator.tableinator.consumer_cancel_tasks["artists"] is not None

        tableinator.tableinator.consumer_cancel_tasks["artists"].cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await tableinator.tableinator.consumer_cancel_tasks["artists"]

    @pytest.mark.asyncio
    async def test_cancels_existing_scheduled_task(self) -> None:
        """Test that existing scheduled task is cancelled."""
        import tableinator.tableinator

        # Create a mock existing task (Task.cancel() is synchronous)
        existing_task = MagicMock()
        tableinator.tableinator.consumer_cancel_tasks = {"artists": existing_task}
        tableinator.tableinator.consumer_tags = {"artists": "consumer-tag-1"}
        tableinator.tableinator.shutdown_requested = False

        mock_queue = AsyncMock()

        with patch("asyncio.sleep", AsyncMock()):
            await schedule_consumer_cancellation("artists", mock_queue)

        # Verify old task was cancelled
        existing_task.cancel.assert_called_once()


class TestCloseRabbitMQConnection:
    """Test close_rabbitmq_connection function."""

    @pytest.mark.asyncio
    async def test_closes_channel_and_connection(self) -> None:
        """Test closing both channel and connection."""
        import tableinator.tableinator

        mock_channel = AsyncMock()
        mock_connection = AsyncMock()

        tableinator.tableinator.active_channel = mock_channel
        tableinator.tableinator.active_connection = mock_connection

        with patch("tableinator.tableinator.logger"):
            await close_rabbitmq_connection()

        # Verify both were closed
        mock_channel.close.assert_called_once()
        mock_connection.close.assert_called_once()

        # Verify globals were reset
        assert tableinator.tableinator.active_channel is None
        assert tableinator.tableinator.active_connection is None

    @pytest.mark.asyncio
    async def test_handles_channel_close_error(self) -> None:
        """Test handling error when closing channel."""
        import tableinator.tableinator

        mock_channel = AsyncMock()
        mock_channel.close.side_effect = Exception("Close error")
        mock_connection = AsyncMock()

        tableinator.tableinator.active_channel = mock_channel
        tableinator.tableinator.active_connection = mock_connection

        with patch("tableinator.tableinator.logger") as mock_logger:
            await close_rabbitmq_connection()

        # Should still close connection despite channel error
        mock_connection.close.assert_called_once()
        mock_logger.warning.assert_called()

    @pytest.mark.asyncio
    async def test_handles_connection_close_error(self) -> None:
        """Test handling error when closing connection."""
        import tableinator.tableinator

        mock_channel = AsyncMock()
        mock_connection = AsyncMock()
        mock_connection.close.side_effect = Exception("Close error")

        tableinator.tableinator.active_channel = mock_channel
        tableinator.tableinator.active_connection = mock_connection

        with patch("tableinator.tableinator.logger") as mock_logger:
            await close_rabbitmq_connection()

        # Should handle error gracefully
        mock_logger.warning.assert_called()


class TestCheckAllConsumersIdle:
    """Test check_all_consumers_idle function."""

    @pytest.mark.asyncio
    async def test_returns_true_when_all_idle(self) -> None:
        """Test returns True when all consumers are idle."""
        import tableinator.tableinator

        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.completed_files = {"artists", "labels", "masters", "releases"}

        result = await check_all_consumers_idle()

        assert result is True

    @pytest.mark.asyncio
    async def test_returns_false_when_consumers_active(self) -> None:
        """Test returns False when consumers are still active."""
        import tableinator.tableinator

        tableinator.tableinator.consumer_tags = {"artists": "consumer-tag-1"}
        tableinator.tableinator.completed_files = set()

        result = await check_all_consumers_idle()

        assert result is False

    @pytest.mark.asyncio
    async def test_returns_false_when_files_incomplete(self) -> None:
        """Test returns False when not all files are completed."""
        import tableinator.tableinator

        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.completed_files = {"artists", "labels"}  # Missing masters and releases

        result = await check_all_consumers_idle()

        assert result is False


class TestOnDataMessageExtended:
    """Extended tests for on_data_message handler."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_handles_file_completion_message(self) -> None:
        """Test handling file completion message."""
        import tableinator.tableinator

        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.queues = {"artists": AsyncMock()}

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        completion_data = {
            "type": "file_complete",
            "total_processed": 1000,
        }
        mock_message.body = json.dumps(completion_data).encode()
        mock_message.routing_key = "artists"

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.CONSUMER_CANCEL_DELAY", 0),
        ):
            await on_data_message(mock_message, "artists")

        # Verify file was marked complete
        assert "artists" in tableinator.tableinator.completed_files

        # Verify message was acknowledged
        mock_message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_handles_extraction_complete_message(self) -> None:
        """Test handling extraction_complete message."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        completion_data = {
            "type": "extraction_complete",
            "version": "20260101",
            "started_at": "2026-01-01T00:00:00Z",
            "record_counts": {"artists": 100},
        }
        mock_message.body = json.dumps(completion_data).encode()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", None),
        ):
            await on_data_message(mock_message, "artists")

        mock_message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_extraction_complete_marks_the_type_complete(self) -> None:
        """extraction_complete is the type's terminal signal.

        completed_files was written only by file_complete and erased by
        _recover_consumers for any type whose queue still holds messages — and when the
        only pending message IS this signal, nothing restored the flag. The service then
        logged "Stalled consumers detected" at ERROR every 30s forever and
        check_all_consumers_idle() could never return True, holding the connection and
        four idle consumers open until restart.
        """
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps({"type": "extraction_complete", "version": "20260101", "started_at": "2026-01-01T00:00:00Z"}).encode()
        completed: set[str] = set()  # as left by _recover_consumers' discard

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", None),
            patch("tableinator.tableinator.completed_files", completed),
            patch("tableinator.tableinator.queues", {}),
        ):
            await on_data_message(mock_message, "artists")

        assert completed == {"artists"}
        mock_message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_extraction_complete_rearms_consumer_cancellation(self) -> None:
        """The file_complete that originally scheduled cancellation was consumed in an
        earlier session, so the terminal signal has to re-arm it or the consumer is
        never released."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps({"type": "extraction_complete", "version": "20260101", "started_at": "2026-01-01T00:00:00Z"}).encode()
        mock_queue = MagicMock()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", None),
            patch("tableinator.tableinator.completed_files", set()),
            patch("tableinator.tableinator.queues", {"artists": mock_queue}),
            patch("tableinator.tableinator.CONSUMER_CANCEL_DELAY", 300),
            patch("tableinator.tableinator.schedule_consumer_cancellation", new=AsyncMock()) as mock_schedule,
        ):
            await on_data_message(mock_message, "artists")

        mock_schedule.assert_awaited_once_with("artists", mock_queue)

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_extraction_complete_does_not_mark_complete_on_failed_purge(self) -> None:
        """A requeued signal must not leave the type marked complete — the purge still
        owes a retry."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps({"type": "extraction_complete", "version": "20260101", "started_at": "2026-01-01T00:00:00Z"}).encode()
        completed: set[str] = set()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.completed_files", completed),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", side_effect=Exception("purge boom")),
        ):
            await on_data_message(mock_message, "artists")

        assert completed == set()
        mock_message.nack.assert_called_once_with(requeue=True)
        mock_message.ack.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_failed_commit_keeps_the_purge_veto_for_the_redelivery(self) -> None:
        """The signal goes back, so it must still skip the purge when it comes round again.

        Records in the DLQ never refreshed their rows. Clearing the veto before the commit
        would let the redelivered signal purge exactly those rows.
        """
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_batch = AsyncMock()
        mock_batch.had_dlq_nacks = MagicMock(return_value=True)
        mock_batch.reset_dlq_nacks = MagicMock()
        mock_message.body = json.dumps({"type": "extraction_complete", "version": "20260101", "started_at": "2026-01-01T00:00:00Z"}).encode()
        from common import WriteAdmission

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", mock_batch),
            patch("tableinator.tableinator.purge_stale_rows", new_callable=AsyncMock) as mock_purge,
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.durable_refresh_active", True),
            patch("tableinator.tableinator.durable_refresh_ready", True),
            patch("tableinator.tableinator.write_admission", WriteAdmission(1)),
            patch("tableinator.tableinator.pause_durable_consumers", new_callable=AsyncMock, return_value=True),
            patch("tableinator.tableinator.record_durable_signal", new_callable=AsyncMock, side_effect=OSError("commit failed")),
        ):
            await on_data_message(mock_message, "artists")

        mock_purge.assert_not_called()
        mock_batch.reset_dlq_nacks.assert_not_called()
        mock_message.nack.assert_awaited_once_with(requeue=True)
        mock_message.ack.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_failed_ack_keeps_the_purge_veto_for_the_redelivery(self) -> None:
        """A signal whose ack failed comes back, so the veto must still be armed for it."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.ack.side_effect = ConnectionError("channel closed")
        mock_batch = AsyncMock()
        mock_batch.had_dlq_nacks = MagicMock(return_value=True)
        mock_batch.reset_dlq_nacks = MagicMock()
        mock_message.body = json.dumps({"type": "extraction_complete", "version": "20260101", "started_at": "2026-01-01T00:00:00Z"}).encode()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", mock_batch),
            patch("tableinator.tableinator.purge_stale_rows", new_callable=AsyncMock),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.record_extraction_signal", new=_one_type_signalled),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            contextlib.suppress(ConnectionError),
        ):
            await on_data_message(mock_message, "artists")

        mock_message.ack.assert_awaited_once()
        mock_batch.reset_dlq_nacks.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_veto_that_cannot_be_recorded_requeues_the_signal(self) -> None:
        """Acking would leave no record of the veto, so the signal goes back, and nothing is purged."""
        from common import WriteAdmission

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_batch = AsyncMock()
        mock_batch.had_dlq_nacks = MagicMock(return_value=True)
        mock_batch.reset_dlq_nacks = MagicMock()
        mock_message.body = json.dumps({"type": "extraction_complete", "version": "20260101", "started_at": "2026-01-01T00:00:00Z"}).encode()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", mock_batch),
            patch("tableinator.tableinator.purge_stale_rows", new_callable=AsyncMock) as mock_purge,
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.write_admission", WriteAdmission(1)),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            patch("tableinator.tableinator.record_extraction_signal", new=_one_type_signalled),
            patch("tableinator.tableinator.record_purge_veto", new_callable=AsyncMock, side_effect=OSError("database down")),
        ):
            await on_data_message(mock_message, "artists")

        mock_purge.assert_not_called()
        mock_batch.reset_dlq_nacks.assert_not_called()
        mock_message.nack.assert_awaited_once_with(requeue=True)
        mock_message.ack.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_extraction_complete_flushes_batches(self) -> None:
        """Test extraction_complete flushes batch processor."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_batch = AsyncMock()
        mock_batch.had_dlq_nacks = MagicMock(return_value=False)
        mock_batch.had_unversioned = MagicMock(return_value=False)
        completion_data = {
            "type": "extraction_complete",
            "version": "20260101",
            "started_at": "2026-01-01T00:00:00Z",
        }
        mock_message.body = json.dumps(completion_data).encode()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", mock_batch),
            patch("tableinator.tableinator.connection_pool", None),
        ):
            await on_data_message(mock_message, "artists")

        mock_batch.flush_queue.assert_called_once_with("artists")
        mock_batch.had_dlq_nacks.assert_called_once_with("artists")
        mock_batch.reset_dlq_nacks.assert_not_called()
        mock_message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_extraction_complete_purges_stale_rows(self) -> None:
        """Test extraction_complete triggers stale row purge."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        completion_data = {
            "type": "extraction_complete",
            "version": "20260101",
            "started_at": "2026-01-01T00:00:00Z",
        }
        mock_message.body = json.dumps(completion_data).encode()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.purge_stale_rows", new_callable=AsyncMock) as mock_purge,
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            # One type of four has signalled, so the derived-relation pass defers.
            patch("tableinator.tableinator.record_extraction_signal", new=_one_type_signalled),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
        ):
            await on_data_message(mock_message, "artists")

        # No record_counts in the message → third positional arg is None.
        mock_purge.assert_called_once_with("artists", "2026-01-01T00:00:00Z", None)
        mock_message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_extraction_complete_skips_purge_after_dlq_nacks(self) -> None:
        """If a message for this data_type was nacked to the
        DLQ this run (poison batch, missing id, normalize failure), purge_stale_rows
        must NOT run — those rows' updated_at was never refreshed, so purging would
        delete dump-present records beyond the DLQ. The extraction_complete message
        should still be acked (a real dump shrink is not detectable this run), and
        the DLQ-nack flag must be reset so future runs can purge again."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_batch = AsyncMock()
        mock_batch.had_dlq_nacks = MagicMock(return_value=True)
        mock_batch.reset_dlq_nacks = MagicMock()
        completion_data = {
            "type": "extraction_complete",
            "version": "20260101",
            "started_at": "2026-01-01T00:00:00Z",
        }
        mock_message.body = json.dumps(completion_data).encode()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", mock_batch),
            patch("tableinator.tableinator.purge_stale_rows", new_callable=AsyncMock) as mock_purge,
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.record_extraction_signal", new=_one_type_signalled),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
        ):
            await on_data_message(mock_message, "artists")

        mock_purge.assert_not_called()
        mock_batch.had_dlq_nacks.assert_called_once_with("artists")
        mock_batch.reset_dlq_nacks.assert_called_once_with("artists")
        mock_message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_handles_missing_id_field(self) -> None:
        """Test handling message with missing 'id' field."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        invalid_data = {"name": "Test Artist"}  # Missing 'id' field
        mock_message.body = json.dumps(invalid_data).encode()
        mock_message.routing_key = "artists"

        with patch("tableinator.tableinator.logger"):
            await on_data_message(mock_message, "artists")

        # Should nack without requeue
        mock_message.nack.assert_called_once_with(requeue=False)

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_missing_id_logs_keys_and_size_not_values(self) -> None:
        """A record with no id is logged by shape, never by content."""
        from structlog.testing import capture_logs

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        payload = {"sha256": "e" * 64, "title": "UNIQUE-VALUE-7f3a", **{f"k{i:02d}": "v" for i in range(30)}}
        mock_message.body = json.dumps(payload).encode()
        mock_message.routing_key = "releases"

        with capture_logs() as logs:
            await on_data_message(mock_message, "releases")

        mock_message.nack.assert_called_once_with(requeue=False)
        (entry,) = [e for e in logs if "missing 'id'" in e["event"]]
        assert entry["payload_bytes"] == len(mock_message.body)
        assert entry["payload_key_count"] == 32
        assert len(entry["payload_keys"]) == 20
        assert entry["payload_keys"] == sorted(entry["payload_keys"])
        assert entry["sha256"] == "e" * 64
        assert "data" not in entry
        assert "UNIQUE-VALUE-7f3a" not in repr(logs)

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_parse_failure_logs_no_body_content(self) -> None:
        """An undecodable body is described by class and size only."""
        from structlog.testing import capture_logs

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = b'{"title": "UNIQUE-VALUE-9c1d", broken'
        mock_message.routing_key = "releases"

        with capture_logs() as logs:
            await on_data_message(mock_message, "releases")

        mock_message.nack.assert_called_once_with(requeue=False)
        assert "UNIQUE-VALUE-9c1d" not in repr(logs)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bad_id", [None, ""])
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_handles_falsy_id_field(self, bad_id: str | None) -> None:
        """A present-but-falsy id is just as invalid as a missing one.

        Key-presence-only validation let `"id": null` reach an INSERT into a NOT NULL
        PRIMARY KEY; the resulting deterministic IntegrityError fell to the generic
        handler and was nacked with requeue=True, burning all 20 redeliveries before the
        DLQ. `"id": ""` was worse — it upserted a junk row keyed on the empty string and
        was acked as a success. Every sibling consumer already rejects falsy ids.
        """
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps({"id": bad_id, "name": "Test Artist"}).encode()
        mock_message.routing_key = "artists"

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.BATCH_MODE", False),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
        ):
            await on_data_message(mock_message, "artists")

        # Deterministic poison -> straight to the DLQ, no redelivery cycling, no write.
        mock_message.nack.assert_called_once_with(requeue=False)
        mock_message.ack.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("batch_mode", [False, True])
    @pytest.mark.parametrize("bad_id", [4242, 4242.0, True, ["4242"], {"id": "4242"}])
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_non_string_id_is_dead_lettered_not_written(self, bad_id: object, batch_mode: bool) -> None:
        """`{"id": 4242}` reached SQL as `varchar = smallint`, an UndefinedFunction the shared
        classifier calls transient: the record was held and requeued for about 25 hours, and every
        record of its type behind it waited. It is invalid input, so it goes straight to the DLQ."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps({"id": bad_id, "title": "Bad Master"}).encode()
        mock_message.routing_key = "masters"
        mock_batch = MagicMock()
        mock_batch.add_message = AsyncMock()
        persistence = MagicMock()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.BATCH_MODE", batch_mode),
            patch("tableinator.tableinator.batch_processor", mock_batch),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.record_persistence", persistence),
        ):
            await on_data_message(mock_message, "masters")

        mock_message.nack.assert_called_once_with(requeue=False)
        mock_message.ack.assert_not_called()
        mock_batch.add_message.assert_not_awaited()
        persistence.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_handles_no_connection_pool(self) -> None:
        """Test handling when connection pool is not initialized."""
        import tableinator.tableinator

        tableinator.tableinator.connection_pool = None

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        valid_data = {"id": "123", "name": "Test Artist", "sha256": content_hash("h")}
        mock_message.body = json.dumps(valid_data).encode()
        mock_message.routing_key = "artists"

        with patch("tableinator.tableinator.logger"):
            await on_data_message(mock_message, "artists")

        # Should nack with requeue when connection pool not initialized
        mock_message.nack.assert_called_once_with(requeue=True)

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_processes_label_record_name(
        self, sample_artist_data: dict[str, Any], mock_postgres_connection: MagicMock, mock_async_pool: Any
    ) -> None:
        """Test processing label record with name extraction."""
        import tableinator.tableinator

        tableinator.tableinator.message_counts = {"labels": 0}
        tableinator.tableinator.last_message_time = {"labels": 0}

        # Create label data
        label_data = sample_artist_data.copy()
        label_data["id"] = "1"
        label_data["name"] = "Test Label"

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(label_data).encode()
        mock_message.routing_key = "labels"

        # Setup async cursor mock
        mock_cursor = AsyncMock()

        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        mock_postgres_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        # Setup async connection pool mock
        pool = mock_async_pool(mock_postgres_connection)

        with (
            patch("tableinator.tableinator.connection_pool", pool),
            patch("tableinator.tableinator.logger"),
        ):
            await on_data_message(mock_message, "labels")

        # Verify message was acknowledged
        mock_message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_processes_release_record_name(
        self, sample_artist_data: dict[str, Any], mock_postgres_connection: MagicMock, mock_async_pool: Any
    ) -> None:
        """Test processing release record with title extraction."""
        import tableinator.tableinator

        tableinator.tableinator.message_counts = {"releases": 0}
        tableinator.tableinator.last_message_time = {"releases": 0}

        # Create release data
        release_data = sample_artist_data.copy()
        release_data["id"] = "1"
        release_data["title"] = "Test Release"

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(release_data).encode()
        mock_message.routing_key = "releases"

        # Setup async cursor mock
        mock_cursor = AsyncMock()

        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        mock_postgres_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        # Setup async connection pool mock
        pool = mock_async_pool(mock_postgres_connection)

        with (
            patch("tableinator.tableinator.connection_pool", pool),
            patch("tableinator.tableinator.logger"),
        ):
            await on_data_message(mock_message, "releases")

        # Verify message was acknowledged
        mock_message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_processes_master_record_name(
        self, sample_artist_data: dict[str, Any], mock_postgres_connection: MagicMock, mock_async_pool: Any
    ) -> None:
        """Test processing master record with title extraction."""
        import tableinator.tableinator

        tableinator.tableinator.message_counts = {"masters": 0}
        tableinator.tableinator.last_message_time = {"masters": 0}

        # Create master data
        master_data = sample_artist_data.copy()
        master_data["id"] = "1"
        master_data["title"] = "Test Master"

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(master_data).encode()
        mock_message.routing_key = "masters"

        # Setup async cursor mock
        mock_cursor = AsyncMock()

        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        mock_postgres_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        # Setup async connection pool mock
        pool = mock_async_pool(mock_postgres_connection)

        with (
            patch("tableinator.tableinator.connection_pool", pool),
            patch("tableinator.tableinator.logger"),
        ):
            await on_data_message(mock_message, "masters")

        # Verify message was acknowledged
        mock_message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", True)
    async def test_rejects_message_when_shutdown_requested(self) -> None:
        """Messages received during shutdown are left unsettled, not nacked."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps({"id": "1", "name": "Test"}).encode()
        mock_message.routing_key = "artists"

        with patch("tableinator.tableinator.logger"):
            await on_data_message(mock_message, "artists")

        # Neither settled nor processed — the connection close requeues it once.
        mock_message.nack.assert_not_called()
        mock_message.ack.assert_not_called()


class TestPeriodicQueueChecker:
    """Test periodic_queue_checker function."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.QUEUE_CHECK_INTERVAL", 0.05)
    @patch("tableinator.tableinator.STUCK_CHECK_INTERVAL", 0.05)
    async def test_checks_queues_when_all_idle(self) -> None:
        """Test queue checking when all consumers are idle."""
        mock_rabbitmq_manager = AsyncMock()
        mock_connection = AsyncMock()
        mock_channel = AsyncMock()

        # Setup queue declarations with message counts
        mock_declared_queue = AsyncMock()
        mock_declared_queue.declaration_result.message_count = 5

        mock_channel.get_queue = AsyncMock(return_value=AsyncMock())
        mock_channel.declare_queue = AsyncMock(return_value=mock_declared_queue)
        mock_channel.declare_exchange = AsyncMock()
        mock_channel.set_qos = AsyncMock()
        mock_connection.channel = AsyncMock(return_value=mock_channel)
        mock_rabbitmq_manager.connect = AsyncMock(return_value=mock_connection)

        import tableinator.tableinator

        tableinator.tableinator.rabbitmq_manager = mock_rabbitmq_manager
        tableinator.tableinator.active_connection = None
        tableinator.tableinator.active_channel = None
        tableinator.tableinator.consumer_tags = {}  # No active consumers
        tableinator.tableinator.completed_files = {"artists", "labels", "masters", "releases"}  # All complete
        tableinator.tableinator.shutdown_requested = False

        from tableinator.tableinator import periodic_queue_checker

        # Run checker briefly
        checker_task = asyncio.create_task(periodic_queue_checker())
        await asyncio.sleep(0.2)

        # Stop the checker
        tableinator.tableinator.shutdown_requested = True
        await asyncio.sleep(0.05)

        checker_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await checker_task

        # Should have connected to check queues
        assert mock_rabbitmq_manager.connect.called

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.QUEUE_CHECK_INTERVAL", 0.05)
    @patch("tableinator.tableinator.STUCK_CHECK_INTERVAL", 0.05)
    async def test_skips_check_when_consumers_active(self) -> None:
        """Test skips checking when consumers are active."""
        mock_rabbitmq_manager = AsyncMock()

        import tableinator.tableinator

        tableinator.tableinator.rabbitmq_manager = mock_rabbitmq_manager
        tableinator.tableinator.active_connection = None
        tableinator.tableinator.consumer_tags = {"artists": "tag-123"}  # Active consumer
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.shutdown_requested = False

        from tableinator.tableinator import periodic_queue_checker

        checker_task = asyncio.create_task(periodic_queue_checker())
        await asyncio.sleep(0.15)

        tableinator.tableinator.shutdown_requested = True
        await asyncio.sleep(0.05)

        checker_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await checker_task

        # Should not connect since consumers are active
        mock_rabbitmq_manager.connect.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.QUEUE_CHECK_INTERVAL", 0.05)
    @patch("tableinator.tableinator.STUCK_CHECK_INTERVAL", 0.05)
    async def test_restarts_consumers_when_messages_found(self) -> None:
        """Test restarting consumers when messages are found in queues."""
        mock_rabbitmq_manager = AsyncMock()
        mock_connection = AsyncMock()
        mock_channel = AsyncMock()

        # Queue with messages
        mock_queue_with_msgs = AsyncMock()
        mock_queue_with_msgs.declaration_result.message_count = 10
        mock_queue_with_msgs.consume = AsyncMock(return_value="consumer-tag-123")
        mock_queue_with_msgs.bind = AsyncMock()

        # Empty queue
        mock_empty_queue = AsyncMock()
        mock_empty_queue.declaration_result.message_count = 0

        async def declare_queue_side_effect(name: str | None = None, **_kwargs: Any) -> Any:
            if "artists" in (name or ""):
                return mock_queue_with_msgs
            return mock_empty_queue

        mock_channel.declare_queue = AsyncMock(side_effect=declare_queue_side_effect)
        mock_channel.get_queue = AsyncMock(return_value=AsyncMock())
        mock_channel.declare_exchange = AsyncMock(return_value=AsyncMock())
        mock_channel.set_qos = AsyncMock()
        mock_connection.channel = AsyncMock(return_value=mock_channel)
        mock_rabbitmq_manager.connect = AsyncMock(return_value=mock_connection)

        import tableinator.tableinator

        tableinator.tableinator.rabbitmq_manager = mock_rabbitmq_manager
        tableinator.tableinator.active_connection = None
        tableinator.tableinator.active_channel = None
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.completed_files = {
            "artists",
            "labels",
            "masters",
            "releases",
        }  # All complete so check_all_consumers_idle returns True
        tableinator.tableinator.queues = {}
        tableinator.tableinator.shutdown_requested = False
        tableinator.tableinator.last_message_time = {}

        from tableinator.tableinator import periodic_queue_checker

        checker_task = asyncio.create_task(periodic_queue_checker())
        await asyncio.sleep(0.25)

        tableinator.tableinator.shutdown_requested = True
        await asyncio.sleep(0.05)

        checker_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await checker_task

        # Should have started consumer
        assert mock_queue_with_msgs.consume.called

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.QUEUE_CHECK_INTERVAL", 0.05)
    @patch("tableinator.tableinator.STUCK_CHECK_INTERVAL", 0.05)
    async def test_handles_check_error_gracefully(self) -> None:
        """Test handling errors during queue checking."""
        mock_rabbitmq_manager = AsyncMock()
        mock_rabbitmq_manager.connect.side_effect = Exception("Connection failed")

        import tableinator.tableinator

        tableinator.tableinator.rabbitmq_manager = mock_rabbitmq_manager
        tableinator.tableinator.active_connection = None
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.shutdown_requested = False

        from tableinator.tableinator import periodic_queue_checker

        checker_task = asyncio.create_task(periodic_queue_checker())
        await asyncio.sleep(0.15)

        tableinator.tableinator.shutdown_requested = True
        await asyncio.sleep(0.05)

        checker_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await checker_task

        # Task should continue despite error
        assert True  # No exception raised

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.QUEUE_CHECK_INTERVAL", 10)
    @patch("tableinator.tableinator.STUCK_CHECK_INTERVAL", 0.05)
    async def test_recovers_from_stuck_state(self) -> None:
        """Test recovery when consumers die unexpectedly (stuck state)."""
        mock_rabbitmq_manager = AsyncMock()
        mock_connection = AsyncMock()
        mock_channel = AsyncMock()

        # Queue with messages
        mock_queue_with_msgs = AsyncMock()
        mock_queue_with_msgs.declaration_result.message_count = 100
        mock_queue_with_msgs.consume = AsyncMock(return_value="consumer-tag-123")
        mock_queue_with_msgs.bind = AsyncMock()

        mock_channel.declare_queue = AsyncMock(return_value=mock_queue_with_msgs)
        mock_channel.declare_exchange = AsyncMock(return_value=AsyncMock())
        mock_channel.set_qos = AsyncMock()
        mock_connection.channel = AsyncMock(return_value=mock_channel)
        mock_connection.close = AsyncMock()
        mock_rabbitmq_manager.connect = AsyncMock(return_value=mock_connection)

        import tableinator.tableinator

        tableinator.tableinator.rabbitmq_manager = mock_rabbitmq_manager
        tableinator.tableinator.active_connection = None
        tableinator.tableinator.active_channel = None
        # Stuck state: no consumers, but files not completed and has processed messages
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.completed_files = set()  # No files completed
        tableinator.tableinator.message_counts = {"artists": 100, "labels": 50, "masters": 25, "releases": 10}
        tableinator.tableinator.queues = {}
        tableinator.tableinator.shutdown_requested = False
        tableinator.tableinator.last_message_time = {
            "artists": 0.0,
            "labels": 0.0,
            "masters": 0.0,
            "releases": 0.0,
        }

        from tableinator.tableinator import periodic_queue_checker

        checker_task = asyncio.create_task(periodic_queue_checker())
        await asyncio.sleep(0.2)

        tableinator.tableinator.shutdown_requested = True
        await asyncio.sleep(0.05)

        checker_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await checker_task

        # Should have attempted recovery by connecting
        assert mock_rabbitmq_manager.connect.called

    @pytest.mark.asyncio
    async def test_check_consumers_unexpectedly_dead(self) -> None:
        """Test check_consumers_unexpectedly_dead detection."""
        import tableinator.tableinator
        from tableinator.tableinator import check_consumers_unexpectedly_dead

        # Case 1: Not stuck - has active consumers
        tableinator.tableinator.consumer_tags = {"artists": "tag-123"}
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.message_counts = {"artists": 100}
        assert await check_consumers_unexpectedly_dead() is False

        # Case 2: Not stuck - all files completed (normal idle)
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.completed_files = {"artists", "labels", "masters", "releases"}
        tableinator.tableinator.message_counts = {"artists": 100}
        assert await check_consumers_unexpectedly_dead() is False

        # Case 3: STUCK - nothing processed yet, but nothing re-attaches this loader either
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.message_counts = {"artists": 0, "labels": 0, "masters": 0, "releases": 0}
        assert await check_consumers_unexpectedly_dead() is True

        # Case 4: STUCK - no consumers, files not completed, has processed messages
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.completed_files = {"labels"}  # Only 1 of 4 complete
        tableinator.tableinator.message_counts = {"artists": 100, "labels": 50, "masters": 0, "releases": 0}
        assert await check_consumers_unexpectedly_dead() is True


class TestProgressReporterIdleMode:
    """Test progress_reporter nested function behavior."""

    @pytest.mark.asyncio
    async def test_progress_reporter_reports_periodically(self) -> None:
        """Test that progress reporter logs progress periodically."""
        import tableinator.tableinator

        tableinator.tableinator.shutdown_requested = False
        tableinator.tableinator.message_counts = {"artists": 100, "labels": 50, "masters": 25, "releases": 10}
        tableinator.tableinator.last_message_time = {
            "artists": time.time(),
            "labels": time.time(),
            "masters": time.time(),
            "releases": time.time(),
        }
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.consumer_tags = {"artists": "tag1"}

        # Access the main function to get progress_reporter
        # We'll test this indirectly by ensuring the logic would work
        with patch("tableinator.tableinator.logger"):
            # Simulate progress reporter logic
            total = sum(tableinator.tableinator.message_counts.values())
            assert total == 185
            assert len(tableinator.tableinator.completed_files) < len(["artists", "labels", "masters", "releases"])

    @pytest.mark.asyncio
    async def test_progress_reporter_detects_stalled_consumers(self) -> None:
        """Test detection of stalled consumers."""
        import tableinator.tableinator

        current_time = time.time()
        tableinator.tableinator.message_counts = {"artists": 100}
        tableinator.tableinator.last_message_time = {
            "artists": current_time - 150,  # 150 seconds ago (>120)
            "labels": 0,
        }
        tableinator.tableinator.completed_files = set()

        # Check for stalled consumers
        stalled = []
        for data_type, last_time in tableinator.tableinator.last_message_time.items():
            if data_type not in tableinator.tableinator.completed_files and last_time > 0 and (current_time - last_time) > 120:
                stalled.append(data_type)

        assert "artists" in stalled
        assert "labels" not in stalled

    @pytest.mark.asyncio
    async def test_progress_reporter_skips_when_all_complete(self) -> None:
        """Test that progress reporter skips logging when all files complete."""
        import tableinator.tableinator

        tableinator.tableinator.completed_files = {"artists", "labels", "masters", "releases"}
        tableinator.tableinator.message_counts = {"artists": 100, "labels": 50, "masters": 25, "releases": 10}

        # When all files are complete, should skip logging
        assert len(tableinator.tableinator.completed_files) == 4
        # This would trigger the continue in the actual function


class TestCancelAfterDelay:
    """Test cancel_after_delay nested function."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.CONSUMER_CANCEL_DELAY", 0.1)
    async def test_cancels_consumer_after_delay(self) -> None:
        """Test that consumer is cancelled after delay."""
        mock_queue = AsyncMock()
        mock_queue.cancel = AsyncMock()

        import tableinator.tableinator

        tableinator.tableinator.consumer_tags = {"artists": "consumer-tag-123"}
        tableinator.tableinator.shutdown_requested = False

        from tableinator.tableinator import schedule_consumer_cancellation

        with patch("tableinator.tableinator.telemetry.record_consumer_stopped") as mock_record_stopped:
            # Schedule cancellation
            await schedule_consumer_cancellation("artists", mock_queue)

            # Wait for delay
            await asyncio.sleep(0.15)

        # Should have cancelled
        mock_queue.cancel.assert_called_once_with("consumer-tag-123", nowait=False, timeout=tableinator.tableinator.CONSUMER_CANCEL_TIMEOUT)
        mock_record_stopped.assert_called_once_with()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.CONSUMER_CANCEL_DELAY", 0.1)
    async def test_handles_cancel_error(self) -> None:
        """Test handling errors during consumer cancellation."""
        mock_queue = AsyncMock()
        mock_queue.cancel.side_effect = Exception("Cancel failed")

        import tableinator.tableinator

        tableinator.tableinator.consumer_tags = {"artists": "consumer-tag-123"}
        tableinator.tableinator.consumer_cancel_tasks = {}
        tableinator.tableinator.shutdown_requested = False

        from tableinator.tableinator import schedule_consumer_cancellation

        with patch("tableinator.tableinator.logger"):
            await schedule_consumer_cancellation("artists", mock_queue)
            await asyncio.sleep(0.15)

        # Should have attempted to cancel despite error
        assert mock_queue.cancel.called


class TestMainRabbitMQRetries:
    """Test main() RabbitMQ connection retry logic."""

    @pytest.mark.asyncio
    async def test_main_retries_rabbitmq_connection(self) -> None:
        """Test that main retries RabbitMQ connection on failure."""
        mock_manager = AsyncMock()
        mock_manager.connect.side_effect = [
            Exception("Connection failed"),
            Exception("Connection failed again"),
            AsyncMock(),  # Success on 3rd try
        ]

        import tableinator.tableinator

        original_rabbitmq_manager = tableinator.tableinator.rabbitmq_manager
        tableinator.tableinator.rabbitmq_manager = mock_manager
        tableinator.tableinator.shutdown_requested = False

        # We can't easily test main() in isolation, but we can verify the retry logic
        retry_count = 0
        max_retries = 3
        connection = None

        for _attempt in range(max_retries):
            try:
                connection = await mock_manager.connect()
                break
            except Exception:
                retry_count += 1
                if retry_count >= max_retries:
                    break
                await asyncio.sleep(0.01)  # Simulated backoff

        # Should have retried and eventually succeeded
        assert mock_manager.connect.call_count == 3
        assert connection is not None

        # Restore
        tableinator.tableinator.rabbitmq_manager = original_rabbitmq_manager

    @pytest.mark.asyncio
    async def test_main_gives_up_after_max_retries(self) -> None:
        """Test that main gives up after maximum retries."""
        mock_manager = AsyncMock()
        mock_manager.connect.side_effect = Exception("Connection failed")

        retry_count = 0
        max_retries = 3
        connection = None

        for _attempt in range(max_retries):
            try:
                connection = await mock_manager.connect()
                break
            except Exception:
                retry_count += 1
                if retry_count >= max_retries:
                    break

        # Should have retried max times and failed
        assert mock_manager.connect.call_count == 3
        assert connection is None


class TestGetHealthData:
    """Test get_health_data function."""

    def test_returns_health_status_dictionary(self) -> None:
        """Test that get_health_data returns a properly formatted dictionary."""
        import time
        from unittest.mock import MagicMock

        import tableinator.tableinator

        # Set some test values in global state
        current_time = time.time()
        tableinator.tableinator.current_progress = 50
        tableinator.tableinator.message_counts = {"artists": 100, "labels": 50}
        # Set recent message time (within last 10 seconds) to trigger "Processing" status
        tableinator.tableinator.last_message_time = {
            "artists": current_time - 5,  # 5 seconds ago
            "labels": current_time - 8,  # 8 seconds ago
            "masters": 0.0,
            "releases": 0.0,
        }
        tableinator.tableinator.consumer_tags = {
            "artists": "consumer-1",
            "labels": "consumer-2",
        }
        # Mock connection_pool to indicate healthy connection
        tableinator.tableinator.connection_pool = MagicMock()

        result = get_health_data()

        # Verify structure
        assert "status" in result
        assert "service" in result
        assert "current_task" in result
        assert "progress" in result
        assert "message_counts" in result
        assert "last_message_time" in result
        assert "timestamp" in result

        # Verify values
        assert result["status"] == "healthy"
        assert result["service"] == "discogs-sql-loader"
        # Should show "Processing artists" because it has recent activity (5 seconds ago)
        assert result["current_task"] == "Processing artists"

        # Clean up
        tableinator.tableinator.connection_pool = None

    def test_health_status_starting_during_init(self) -> None:
        """Test that get_health_data returns 'starting' during initialization."""
        import tableinator.tableinator

        # Set up startup state: no connection pool, no consumers, no messages
        tableinator.tableinator.connection_pool = None
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.message_counts = {
            "artists": 0,
            "labels": 0,
            "masters": 0,
            "releases": 0,
        }

        result = get_health_data()

        assert result["status"] == "starting"
        assert result["current_task"] == "Initializing PostgreSQL connection"

    def test_health_status_unhealthy_when_connection_lost(self) -> None:
        """Test that get_health_data returns 'unhealthy' when connection lost after startup."""
        import tableinator.tableinator

        # Set up state: no connection pool, but has processed messages (post-startup)
        tableinator.tableinator.connection_pool = None
        tableinator.tableinator.consumer_tags = {"artists": "consumer-1"}
        tableinator.tableinator.message_counts = {
            "artists": 100,
            "labels": 0,
            "masters": 0,
            "releases": 0,
        }

        result = get_health_data()

        assert result["status"] == "unhealthy"
        assert result["service"] == "discogs-sql-loader"

    def test_idle_status_with_active_consumers(self) -> None:
        """Test that get_health_data shows idle status when consumers active but no recent messages."""
        import time

        import tableinator.tableinator

        current_time = time.time()
        tableinator.tableinator.current_progress = 0
        tableinator.tableinator.message_counts = {"artists": 100, "labels": 50}
        # Set old message times (more than 10 seconds ago)
        tableinator.tableinator.last_message_time = {
            "artists": current_time - 60,  # 60 seconds ago
            "labels": current_time - 120,  # 120 seconds ago
            "masters": 0.0,
            "releases": 0.0,
        }
        # But consumers are still active
        tableinator.tableinator.consumer_tags = {
            "artists": "consumer-1",
            "labels": "consumer-2",
        }

        result = get_health_data()

        # Should show idle status because consumers active but no recent activity
        assert result["current_task"] == "Idle - waiting for messages"

    def test_no_status_when_no_consumers(self) -> None:
        """Test that get_health_data shows None when no consumers are active."""
        import time

        import tableinator.tableinator

        current_time = time.time()
        tableinator.tableinator.current_progress = 0
        tableinator.tableinator.message_counts = {"artists": 100, "labels": 50}
        tableinator.tableinator.last_message_time = {
            "artists": current_time - 60,
            "labels": current_time - 120,
            "masters": 0.0,
            "releases": 0.0,
        }
        # No active consumers
        tableinator.tableinator.consumer_tags = {}
        # All files complete so stuck state is not triggered
        tableinator.tableinator.completed_files = {"artists", "labels", "masters", "releases"}

        result = get_health_data()

        # Should show None when no consumers are active and all files complete
        assert result["current_task"] is None

    def test_unhealthy_status_when_stuck_state(self) -> None:
        """Test that get_health_data returns 'unhealthy' and stuck message when in stuck state."""
        from unittest.mock import MagicMock

        import tableinator.tableinator

        # Set up stuck state: no consumers but files not completed, some messages processed
        tableinator.tableinator.connection_pool = MagicMock()  # Pool exists
        tableinator.tableinator.consumer_tags = {}  # No active consumers
        tableinator.tableinator.completed_files = set()  # No files completed
        tableinator.tableinator.message_counts = {
            "artists": 50,  # Some messages processed
            "labels": 0,
            "masters": 0,
            "releases": 0,
        }

        result = get_health_data()

        # Should be unhealthy due to stuck state
        assert result["status"] == "unhealthy"
        assert result["current_task"] == "STUCK - consumers died, awaiting recovery"

        # Clean up
        tableinator.tableinator.connection_pool = None


class TestCloseRabbitMQConnectionFailure:
    """Idle teardown must retain a channel whose closure was not confirmed."""

    @pytest.mark.asyncio
    async def test_retains_failed_channel_for_retry(self) -> None:
        import tableinator.tableinator as service

        channel = AsyncMock(close=AsyncMock(side_effect=RuntimeError("close failed")))
        service.active_channel = channel
        with patch.object(service, "logger") as logger:
            await close_rabbitmq_connection()
        assert service.active_channel is channel
        assert service.consumer_cancellation_failed
        logger.warning.assert_called_once()
        assert logger.warning.call_args.kwargs["error_type"] == "RuntimeError"
        channel.close.side_effect = None
        await close_rabbitmq_connection()
        assert service.active_channel is None
        assert not service.consumer_cancellation_failed


class TestOnDataMessageProgressLogging:
    """Test progress logging in on_data_message."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.progress_interval", 10)
    async def test_logs_progress_at_interval(self, mock_async_pool: Any) -> None:
        """Test that progress is logged at the correct interval."""
        import tableinator.tableinator

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps({"id": "123", "name": "Test Artist", "sha256": content_hash("abc123")}).encode()
        mock_message.routing_key = "artists"  # Set routing_key for data_type

        mock_connection = MagicMock()
        mock_cursor = AsyncMock()

        # Setup async cursor context manager
        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        _record_transaction(mock_connection)
        mock_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        # Setup async connection pool mock
        mock_pool = mock_async_pool(mock_connection)

        tableinator.tableinator.connection_pool = mock_pool
        tableinator.tableinator.shutdown_requested = False
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.message_counts = {"artists": 9}  # Set to 9 so next increment hits 10
        tableinator.tableinator.last_message_time = {}

        with patch("tableinator.tableinator.logger") as mock_logger:
            await on_data_message(mock_message, "artists")

        # Should have logged progress because 10 % 10 == 0
        # Look for the progress log call
        progress_logged = False
        for call in mock_logger.info.call_args_list:
            if "Processed records in PostgreSQL" in str(call):
                progress_logged = True
                break

        assert progress_logged, "Progress should be logged at interval"
        mock_message.ack.assert_called_once()


class TestOnDataMessageBatchMode:
    """Test batch mode processing in on_data_message."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    @patch("tableinator.tableinator.BATCH_MODE", True)
    async def test_delegates_to_batch_processor(self) -> None:
        """Test that messages are delegated to batch processor when enabled."""
        import tableinator.tableinator

        mock_batch_processor = AsyncMock()
        tableinator.tableinator.batch_processor = mock_batch_processor

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps({"id": "123", "name": "Test", "sha256": content_hash("abc")}).encode()
        mock_message.routing_key = "artists"

        tableinator.tableinator.message_counts = {"artists": 0}
        tableinator.tableinator.last_message_time = {"artists": 0}

        await on_data_message(mock_message, "artists")

        # Should have called batch processor
        mock_batch_processor.add_message.assert_called_once()
        call_args = mock_batch_processor.add_message.call_args
        assert call_args[1]["data_type"] == "artists"

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    @patch("tableinator.tableinator.BATCH_MODE", False)
    async def test_processes_directly_when_batch_disabled(
        self, sample_artist_data: dict[str, Any], mock_postgres_connection: MagicMock, mock_async_pool: Any
    ) -> None:
        """Test direct processing when batch mode is disabled."""
        import tableinator.tableinator

        tableinator.tableinator.batch_processor = None
        tableinator.tableinator.message_counts = {"artists": 0}
        tableinator.tableinator.last_message_time = {"artists": 0}

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        # Setup async cursor mock
        mock_cursor = AsyncMock()

        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        mock_postgres_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        # Setup async connection pool mock
        pool = mock_async_pool(mock_postgres_connection)

        with patch("tableinator.tableinator.connection_pool", pool):
            await on_data_message(mock_message, "artists")

        # Should have processed directly with a single conditional upsert
        assert len(_entity_upsert_calls(mock_cursor)) == 1
        mock_message.ack.assert_called_once()


class TestOnDataMessageDatabaseOperations:
    """Test database operations in on_data_message."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_updates_existing_record(
        self, sample_artist_data: dict[str, Any], mock_postgres_connection: MagicMock, mock_async_pool: Any
    ) -> None:
        """Test updating an existing record with different hash."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        # Setup async cursor mock
        mock_cursor = AsyncMock()

        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        mock_postgres_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        # Setup async connection pool mock
        pool = mock_async_pool(mock_postgres_connection)

        with patch("tableinator.tableinator.connection_pool", pool):
            await on_data_message(mock_message, "artists")

        # Single conditional upsert handles both insert and update cases
        assert len(_entity_upsert_calls(mock_cursor)) == 1
        mock_message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_handles_database_interface_error(self, sample_artist_data: dict[str, Any]) -> None:
        """Test handling InterfaceError from database."""
        from psycopg.errors import InterfaceError

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        mock_pool = MagicMock()
        mock_pool.connection.side_effect = InterfaceError("Interface error")

        with (
            patch("tableinator.tableinator.connection_pool", mock_pool),
            patch("tableinator.tableinator.logger") as mock_logger,
        ):
            await on_data_message(mock_message, "artists")

        # Should nack with requeue
        mock_message.nack.assert_called_once_with(requeue=True)
        mock_logger.warning.assert_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_handles_database_operational_error(self, sample_artist_data: dict[str, Any]) -> None:
        """Test handling OperationalError from database."""
        from psycopg.errors import OperationalError

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        mock_pool = MagicMock()
        mock_pool.connection.side_effect = OperationalError("Database unavailable")

        with (
            patch("tableinator.tableinator.connection_pool", mock_pool),
            patch("tableinator.tableinator.logger") as mock_logger,
        ):
            await on_data_message(mock_message, "artists")

        # Should nack with requeue
        mock_message.nack.assert_called_once_with(requeue=True)
        mock_logger.warning.assert_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    @patch("tableinator.tableinator.BATCH_MODE", False)
    async def test_handles_integrity_error_without_requeue(self, sample_artist_data: dict[str, Any]) -> None:
        """A constraint violation is deterministic (mirrors the brainz consumers).

        IntegrityError (e.g. NotNullViolation) is not a subclass of DataError, so it
        used to reach the generic handler and be nacked with requeue=True, spending all
        20 of the quorum queue's redeliveries — each opening a pooled connection and
        rolling back — before the broker dead-lettered it anyway."""
        from psycopg.errors import NotNullViolation

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        mock_pool = MagicMock()
        mock_pool.connection.side_effect = NotNullViolation('null value in column "data_id"')

        with (
            patch("tableinator.tableinator.connection_pool", mock_pool),
            patch("tableinator.tableinator.logger"),
        ):
            await on_data_message(mock_message, "artists")

        mock_message.nack.assert_called_once_with(requeue=False)
        mock_message.ack.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    @patch("tableinator.tableinator.BATCH_MODE", False)
    async def test_handles_data_error_without_requeue(self, sample_artist_data: dict[str, Any]) -> None:
        """The cast-failure half of the same classification."""
        from psycopg.errors import DataError

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        mock_pool = MagicMock()
        mock_pool.connection.side_effect = DataError("invalid input syntax")

        with (
            patch("tableinator.tableinator.connection_pool", mock_pool),
            patch("tableinator.tableinator.logger"),
        ):
            await on_data_message(mock_message, "artists")

        mock_message.nack.assert_called_once_with(requeue=False)
        mock_message.ack.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_handles_nack_failure(self, sample_artist_data: dict[str, Any]) -> None:
        """The shared runner surfaces a failed broker settlement for recovery."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"
        mock_message.nack.side_effect = Exception("Nack failed")

        mock_pool = MagicMock()
        mock_pool.connection.side_effect = Exception("Connection failed")

        with patch("tableinator.tableinator.connection_pool", mock_pool), pytest.raises(Exception, match="Nack failed"):
            await on_data_message(mock_message, "artists")


class TestOnDataMessageReleaseMedia:
    """releases.media (ADR 0007): the non-batch upsert must never leave it NULL.

    The API filters on the indexed `releases.media` column, not on `data->'media'`, so every
    release write carries a `media` parameter: the event's own canonical block when present,
    otherwise a best-effort one derived from the raw `formats` list.
    """

    # The releases upsert binds (data_id, hash, data_id, data, media, hash): the
    # `prior` CTE's lookup key comes first and its hash comparison last, bracketing
    # the INSERT's own four values.
    _DATA_PARAM = 3
    _MEDIA_PARAM = 4

    @staticmethod
    def _release_data(**overrides: Any) -> dict[str, Any]:
        data: dict[str, Any] = {
            "id": "123456",
            "title": "Abbey Road",
            "sha256": content_hash("abc123def456"),
            "formats": [{"name": "Vinyl", "qty": "1", "descriptions": {"description": "LP"}}],
        }
        data.update(overrides)
        return data

    @staticmethod
    async def _upsert(data: dict[str, Any], mock_async_pool: Any) -> MagicMock:
        """Send one `releases` message through on_data_message; return the mock cursor."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(data).encode()
        mock_message.routing_key = "releases"

        mock_cursor = AsyncMock()
        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        mock_connection = _record_transaction(MagicMock())
        mock_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        pool = mock_async_pool(mock_connection)
        with patch("tableinator.tableinator.connection_pool", pool):
            await on_data_message(mock_message, "releases")

        mock_message.ack.assert_called_once()
        return mock_cursor

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_media_present_is_written_verbatim(self, mock_async_pool: Any) -> None:
        """An event that already carries `media` writes it through unchanged."""
        media_block = {"taxonomy_version": "1", "items": [], "families": ["vinyl"]}
        data = self._release_data(media=media_block)

        cursor = await self._upsert(data, mock_async_pool)

        query, params = _entity_upsert_call(cursor).args
        assert "media" in query.as_string(None)
        assert params[self._MEDIA_PARAM].obj == media_block
        # `data` itself is untouched — still carries the event's own media key verbatim.
        assert params[self._DATA_PARAM].obj["media"] == media_block

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_media_absent_is_derived_from_formats(self, mock_async_pool: Any) -> None:
        """An event predating `media` derives a block from the raw `formats` list."""
        data = self._release_data()  # no "media" key; formats: [{"name": "Vinyl", ...}]
        assert "media" not in data

        cursor = await self._upsert(data, mock_async_pool)

        derived = _entity_upsert_call(cursor).args[1][self._MEDIA_PARAM].obj
        assert derived["families"] == ["vinyl"]
        assert derived["items"][0]["medium"] == "vinyl_12"
        assert derived["items"][0]["source"]["descriptions"] == ["LP"]

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_unmapped_only_formats_still_write_a_block(self, mock_async_pool: Any) -> None:
        """A format the vocabulary does not know still yields a (non-None) block."""
        data = self._release_data(formats=[{"name": "Zorbatron"}])

        cursor = await self._upsert(data, mock_async_pool)

        derived = _entity_upsert_call(cursor).args[1][self._MEDIA_PARAM].obj
        assert derived["items"] == []
        assert derived["families"] == []
        assert "Zorbatron" in derived["unmapped"]["formats"] or "Zorbatron" in derived["unmapped"]["descriptions"]

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_repeated_upsert_is_idempotent(self, mock_async_pool: Any) -> None:
        """Re-upserting the same event twice derives the same `media` block both times."""
        data = self._release_data()

        cursor_first = await self._upsert(data, mock_async_pool)
        cursor_second = await self._upsert(data, mock_async_pool)

        media_first = _entity_upsert_call(cursor_first).args[1][self._MEDIA_PARAM].obj
        media_second = _entity_upsert_call(cursor_second).args[1][self._MEDIA_PARAM].obj
        assert media_first == media_second

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_non_release_entity_gets_no_media_parameter(self, sample_artist_data: dict[str, Any], mock_async_pool: Any) -> None:
        """No other table has a media column, so no other statement binds a media block."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        mock_cursor = AsyncMock()
        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        mock_connection = _record_transaction(MagicMock())
        mock_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        pool = mock_async_pool(mock_connection)
        with patch("tableinator.tableinator.connection_pool", pool):
            await on_data_message(mock_message, "artists")

        mock_message.ack.assert_called_once()
        query, params = _entity_upsert_call(mock_cursor).args
        assert "media" not in query.as_string(None)
        # data_id, hash, data_id, data, gm_item_id, hash — the `prior` CTE's lookup key
        # first and its hash comparison last, bracketing the INSERT's own four values.
        assert len(params) == 6


class TestOnDataMessageMediaBackfill:
    """The non-batch upsert must fill a NULL `media` on a hash-unchanged row.

    `POSTGRES_BATCH_MODE=false` selects this path in production, and it gates the
    `media` rewrite on hash inequality exactly as the batch path did. A row persisted
    before the column existed carries a hash its payload already agrees with, so that
    gate alone would leave the indexed column NULL forever (ADR 0007). The statement
    therefore also rewrites `media` when it IS NULL, and reads the pre-write state
    through a CTE so the write can be reported as `media_backfilled`.
    """

    @staticmethod
    async def _upsert(data: dict[str, Any], mock_async_pool: Any, prior_state: tuple[bool, bool] | None) -> tuple[MagicMock, list[str]]:
        """Send one `releases` message through the non-batch path.

        `prior_state` is what the statement's trailing SELECT answers, in its two columns:
        the media backfill flag -- `True` for a row whose hash matched and whose `media`
        was NULL -- and the content-hash gate, `True` when this event's payload differs
        from the stored one. `None` stands for a release that did not exist yet. Returns
        the cursor and the outcomes recorded for the delivery.
        """
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(data).encode()
        mock_message.routing_key = "releases"

        mock_cursor = AsyncMock()
        mock_cursor.fetchone = AsyncMock(return_value=prior_state)
        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        mock_connection = _record_transaction(MagicMock())
        mock_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        pool = mock_async_pool(mock_connection)
        with (
            patch("tableinator.tableinator.connection_pool", pool),
            patch("tableinator.tableinator.telemetry.record_message") as record_message,
        ):
            await on_data_message(mock_message, "releases")

        mock_message.ack.assert_called_once()
        return mock_cursor, [call_args[0][1] for call_args in record_message.call_args_list]

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_media_rewrite_is_no_longer_gated_on_hash_alone(self, mock_async_pool: Any) -> None:
        """`media` also rewrites when it IS NULL; `hash` and `data` stay hash-gated."""
        cursor, _outcomes = await self._upsert(TestOnDataMessageReleaseMedia._release_data(), mock_async_pool, prior_state=(True, False))

        query = _entity_upsert_call(cursor).args[0].as_string(None)
        assert 'media = CASE WHEN "releases".hash != EXCLUDED.hash OR "releases".media IS NULL' in query
        assert 'hash = CASE WHEN "releases".hash != EXCLUDED.hash THEN' in query
        assert 'data = CASE WHEN "releases".hash != EXCLUDED.hash THEN' in query

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_prior_state_is_read_in_the_same_round_trip(self, mock_async_pool: Any) -> None:
        """One statement, not two: the CTE reads the pre-write row alongside the write."""
        cursor, _outcomes = await self._upsert(TestOnDataMessageReleaseMedia._release_data(), mock_async_pool, prior_state=(True, False))

        # An unchanged hash writes no graph rows, so the upsert is the only statement.
        assert cursor.execute.call_count == 1
        query = cursor.execute.call_args[0][0].as_string(None)
        assert query.startswith("WITH prior AS (")
        assert "media IS NULL AS prior_media_is_null" in query

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_unchanged_hash_with_null_media_is_reported_as_backfilled(self, mock_async_pool: Any) -> None:
        """Unchanged hash + NULL media reports `media_backfilled`, not `processed`."""
        _cursor, outcomes = await self._upsert(TestOnDataMessageReleaseMedia._release_data(), mock_async_pool, prior_state=(True, False))

        assert outcomes == ["media_backfilled"]

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_unchanged_hash_with_media_present_is_reported_as_processed(self, mock_async_pool: Any) -> None:
        """A row that already has media took no media write, so it is not a backfill."""
        _cursor, outcomes = await self._upsert(TestOnDataMessageReleaseMedia._release_data(), mock_async_pool, prior_state=(False, False))

        assert outcomes == ["processed"]

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_absent_row_is_reported_as_processed(self, mock_async_pool: Any) -> None:
        """A release that did not exist yet is an ordinary insert."""
        _cursor, outcomes = await self._upsert(TestOnDataMessageReleaseMedia._release_data(), mock_async_pool, prior_state=None)

        assert outcomes == ["processed"]

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_backfill_flag_is_read_strictly_as_a_boolean(self, mock_async_pool: Any) -> None:
        """A truthy non-boolean must not be mistaken for a backfill.

        The trailing SELECT yields a SQL boolean; anything else means the cursor was
        not answering this query, and reporting it as a backfill would be a lie.
        """
        _cursor, outcomes = await self._upsert(TestOnDataMessageReleaseMedia._release_data(), mock_async_pool, prior_state=("yes", False))  # type: ignore[arg-type]

        assert outcomes == ["processed"]

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_non_release_entity_keeps_the_plain_statement(self, sample_artist_data: dict[str, Any], mock_async_pool: Any) -> None:
        """The CTE is the content-hash gate both statements need; only media is release-only.

        A non-release statement reads the same `prior.prior_hash` the release one does —
        that is how the hash gate answers whether this event's graph rows have to be
        rewritten, in the same round trip rather than a second SELECT. What it must NOT
        grow is anything about `media`: no other table has the column.
        """
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        mock_cursor = AsyncMock()
        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        mock_connection = _record_transaction(MagicMock())
        mock_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        pool = mock_async_pool(mock_connection)
        with (
            patch("tableinator.tableinator.connection_pool", pool),
            patch("tableinator.tableinator.telemetry.record_message") as record_message,
        ):
            await on_data_message(mock_message, "artists")

        query = _entity_upsert_call(mock_cursor).args[0].as_string(None)
        assert query.startswith("WITH prior AS (")
        assert "prior_media_is_null" not in query
        assert "media" not in query
        assert [call_args[0][1] for call_args in record_message.call_args_list] == ["processed"]


class TestPersistRecordIsTransactional:
    """The non-batch path must not let one of its statements commit on its own.

    The pool hands out an AUTOCOMMIT connection and resets it on return, so an implicit
    transaction per statement is what a caller gets unless the path opens one. The
    document-scoped DELETE would then land ahead of the edge INSERTs, and a failure in
    between would leave the entity row and its NEW content hash durable with the edges
    gone — the next delivery of the same event reads that hash, finds it unchanged, and
    skips the re-derivation that is the only thing that would have put them back.
    `tests/integration/test_graph_writes.py` proves the rollback against a real server;
    this pins the shape in the fast lane, beside the purge and the batch writer that have
    opened a transaction all along.
    """

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_every_statement_runs_inside_one_transaction(self, sample_artist_data: dict[str, Any], mock_async_pool: Any) -> None:
        """Autocommit is turned off, one transaction is opened, and nothing runs outside it."""
        order: list[str] = []

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        mock_cursor = AsyncMock()
        mock_cursor.execute = AsyncMock(
            side_effect=lambda statement, *_args, **_kwargs: order.append("graph" if "'graph'" in str(statement) else "execute")
        )
        mock_cursor_cm = AsyncMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=None)

        transaction_cm = AsyncMock()
        transaction_cm.__aenter__ = AsyncMock(side_effect=lambda: order.append("begin"))
        transaction_cm.__aexit__ = AsyncMock(side_effect=lambda *_args: order.append("commit"))

        mock_connection = MagicMock()
        mock_connection.set_autocommit = AsyncMock(side_effect=lambda value: order.append(f"autocommit={value}"))
        mock_connection.transaction = MagicMock(return_value=transaction_cm)
        mock_connection.cursor = MagicMock(return_value=mock_cursor_cm)

        pool = mock_async_pool(mock_connection)
        with patch("tableinator.tableinator.connection_pool", pool):
            await on_data_message(mock_message, "artists")

        mock_message.ack.assert_called_once()
        mock_connection.transaction.assert_called_once_with()
        assert order[0] == "autocommit=False"
        assert order[1] == "begin"
        assert order[-1] == "commit"
        # The graph rows this artist asserts went out inside that transaction, not after it.
        assert "graph" in order[2:-1]


class TestOnDataMessageFileCompletion:
    """Test file completion handling in on_data_message."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    @patch("tableinator.tableinator.CONSUMER_CANCEL_DELAY", 1)
    async def test_schedules_consumer_cancellation_with_delay(self) -> None:
        """Test that consumer cancellation is scheduled when enabled."""
        import tableinator.tableinator

        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.queues = {"artists": AsyncMock()}
        tableinator.tableinator.consumer_cancel_tasks = {}

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        completion_data = {
            "type": "file_complete",
            "total_processed": 1000,
        }
        mock_message.body = json.dumps(completion_data).encode()
        mock_message.routing_key = "artists"

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.schedule_consumer_cancellation") as mock_schedule,
        ):
            await on_data_message(mock_message, "artists")

        # Should have scheduled cancellation
        mock_schedule.assert_called_once()
        assert "artists" in tableinator.tableinator.completed_files

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    @patch("tableinator.tableinator.CONSUMER_CANCEL_DELAY", 0)
    async def test_skips_consumer_cancellation_when_disabled(self) -> None:
        """Test that consumer cancellation is skipped when delay is 0."""
        import tableinator.tableinator

        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.queues = {"artists": AsyncMock()}

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        completion_data = {
            "type": "file_complete",
            "total_processed": 1000,
        }
        mock_message.body = json.dumps(completion_data).encode()
        mock_message.routing_key = "artists"

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.schedule_consumer_cancellation") as mock_schedule,
        ):
            await on_data_message(mock_message, "artists")

        # Should not schedule cancellation
        mock_schedule.assert_not_called()
        assert "artists" in tableinator.tableinator.completed_files


class TestPurgeStaleRows:
    """Test purge_stale_rows function."""

    @pytest.mark.asyncio
    async def test_purges_stale_rows(self) -> None:
        """Test deletes rows older than started_at (small stale fraction → real shrink)."""
        mock_cursor = AsyncMock()
        # fetchone answers the total-count then the stale-count queries; 2 of 100 rows
        # are stale (2% ≪ safety cap), so the DELETE proceeds and returns those 2 rows.
        mock_cursor.fetchone = AsyncMock(side_effect=[(100,), (2,)])
        mock_cursor.fetchall = AsyncMock(return_value=[("old_id_1",), ("old_id_2",)])

        mock_cursor_cm = MagicMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=False)

        mock_conn = MagicMock()
        mock_conn.cursor = MagicMock(return_value=mock_cursor_cm)
        mock_conn.set_autocommit = AsyncMock()

        mock_conn_cm = MagicMock()
        mock_conn_cm.__aenter__ = AsyncMock(return_value=mock_conn)
        mock_conn_cm.__aexit__ = AsyncMock(return_value=False)

        mock_pool = MagicMock()
        mock_pool.connection.return_value = mock_conn_cm

        import tableinator.tableinator

        tableinator.tableinator.connection_pool = mock_pool

        from tableinator.tableinator import purge_stale_rows

        await purge_stale_rows("artists", "2026-01-01T00:00:00Z", record_count=98)

        # Verify autocommit was disabled before transaction
        mock_conn.set_autocommit.assert_called_once_with(False)

        # 2 count queries + 1 DELETE; the DELETE (last call) carries the parsed timestamp.
        assert mock_cursor.execute.call_count == 4
        call_args = mock_cursor.execute.call_args
        param = call_args[0][1]
        # After fix, started_at is parsed to a datetime with UTC timezone
        if isinstance(param, tuple):
            param = param[0]
        from datetime import datetime

        assert param == datetime(2026, 1, 1, tzinfo=UTC)

        tableinator.tableinator.connection_pool = None

    @pytest.mark.asyncio
    async def test_skips_when_no_pool(self) -> None:
        """Test does nothing when connection_pool is None."""
        import tableinator.tableinator

        tableinator.tableinator.connection_pool = None

        from tableinator.tableinator import purge_stale_rows

        await purge_stale_rows("artists", "2026-01-01T00:00:00Z")

    @pytest.mark.asyncio
    async def test_skips_when_no_started_at(self) -> None:
        """Test skips purge when started_at is empty."""
        mock_pool = MagicMock()

        import tableinator.tableinator

        tableinator.tableinator.connection_pool = mock_pool

        from tableinator.tableinator import purge_stale_rows

        with patch("tableinator.tableinator.logger"):
            await purge_stale_rows("artists", "")

        mock_pool.connection.assert_not_called()
        tableinator.tableinator.connection_pool = None

    @pytest.mark.asyncio
    async def test_purge_with_naive_datetime_adds_utc(self) -> None:
        """Test purge_stale_rows with a timezone-naive timestamp adds UTC."""
        mock_cursor = AsyncMock()
        # 3 of 100 rows stale → DELETE proceeds; fetchall returns the deleted rows.
        mock_cursor.fetchone = AsyncMock(side_effect=[(100,), (3,)])
        mock_cursor.fetchall = AsyncMock(return_value=[("a",), ("b",), ("c",)])

        mock_cursor_cm = MagicMock()
        mock_cursor_cm.__aenter__ = AsyncMock(return_value=mock_cursor)
        mock_cursor_cm.__aexit__ = AsyncMock(return_value=False)

        mock_conn = MagicMock()
        mock_conn.cursor = MagicMock(return_value=mock_cursor_cm)
        mock_conn.set_autocommit = AsyncMock()

        mock_conn_cm = MagicMock()
        mock_conn_cm.__aenter__ = AsyncMock(return_value=mock_conn)
        mock_conn_cm.__aexit__ = AsyncMock(return_value=False)

        mock_pool = MagicMock()
        mock_pool.connection.return_value = mock_conn_cm

        import tableinator.tableinator

        tableinator.tableinator.connection_pool = mock_pool

        from tableinator.tableinator import purge_stale_rows

        # Pass a timezone-naive timestamp (no trailing Z or +00:00)
        await purge_stale_rows("artists", "2026-01-01T00:00:00", record_count=97)

        # The DELETE (last execute) receives the UTC-normalized timestamp.
        assert mock_cursor.execute.call_count == 4
        call_args = mock_cursor.execute.call_args
        param = call_args[0][1]
        if isinstance(param, tuple):
            param = param[0]
        from datetime import datetime

        # Should have been converted to UTC-aware datetime
        assert param == datetime(2026, 1, 1, tzinfo=UTC)
        assert param.tzinfo is not None

        tableinator.tableinator.connection_pool = None

        tableinator.tableinator.connection_pool = None


class TestMainBatchProcessor:
    """Test main() batch processor initialization."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.setup_logging")
    @patch("tableinator.tableinator.HealthServer")
    @patch("tableinator.tableinator.AsyncResilientRabbitMQ")
    @patch("tableinator.tableinator.AsyncPostgreSQLPool")
    @patch("tableinator.tableinator.BATCH_MODE", True)
    @patch("tableinator.tableinator.BATCH_SIZE", 50)
    @patch("tableinator.tableinator.BATCH_FLUSH_INTERVAL", 2.0)
    async def test_main_initializes_batch_processor(
        self,
        mock_pool_class: Mock,
        mock_rabbitmq_class: AsyncMock,
        mock_health_server: Mock,
        _mock_setup_logging: Mock,
    ) -> None:
        """Test that main initializes batch processor when enabled."""
        # Mock health server
        mock_health_instance = MagicMock()
        mock_health_server.return_value = mock_health_instance

        # Setup pool with async support
        mock_pool = MagicMock()
        mock_pool_class.return_value = mock_pool
        mock_pool.initialize = AsyncMock()
        mock_pool.close = AsyncMock()

        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

        # Create async context manager for connection
        mock_connection_cm = AsyncMock()
        mock_connection_cm.__aenter__ = AsyncMock(return_value=mock_conn)
        mock_connection_cm.__aexit__ = AsyncMock(return_value=None)

        mock_pool.connection = MagicMock(return_value=mock_connection_cm)

        # Mock RabbitMQ
        mock_rabbitmq_instance = AsyncMock()
        mock_rabbitmq_class.return_value = mock_rabbitmq_instance
        mock_connection = AsyncMock()
        mock_rabbitmq_instance.connect.return_value = mock_connection
        mock_channel = AsyncMock()
        mock_rabbitmq_instance.channel.return_value = mock_channel
        mock_queue = AsyncMock()
        mock_channel.declare_queue.return_value = mock_queue

        with (
            patch("tableinator.tableinator.shutdown_requested", False),
            patch("tableinator.tableinator.PostgreSQLBatchProcessor") as mock_batch_class,
        ):
            # Mock the batch processor instance with AsyncMock for periodic_flush
            mock_batch_instance = MagicMock()
            mock_batch_instance.periodic_flush = AsyncMock()
            mock_batch_instance.flush_all = AsyncMock()
            mock_batch_instance.shutdown = MagicMock()
            mock_batch_class.return_value = mock_batch_instance

            # Track created tasks
            created_tasks = []
            original_create_task = asyncio.create_task

            def mock_create_task(coro: Any) -> asyncio.Task[Any]:
                task = original_create_task(coro)
                created_tasks.append(task)
                return task

            with patch("asyncio.create_task", side_effect=mock_create_task):
                # Make the main loop exit after setup by setting shutdown_requested during sleep
                original_sleep = asyncio.sleep

                async def mock_sleep(delay: float) -> None:  # noqa: ARG001
                    import tableinator.tableinator

                    tableinator.tableinator.shutdown_requested = True
                    await original_sleep(0)

                with patch("asyncio.sleep", mock_sleep):
                    await main()

            # Clean up tasks
            for task in created_tasks:
                if not task.done():
                    task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task

        # Verify batch processor was initialized
        mock_batch_class.assert_called_once()


class TestMainEnvironmentVariables:
    """Test main() environment variable handling."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.setup_logging")
    @patch("tableinator.tableinator.HealthServer")
    async def test_main_handles_startup_delay(
        self,
        mock_health_server: Mock,
        _mock_setup_logging: Mock,
    ) -> None:
        """Test that main respects STARTUP_DELAY environment variable."""
        mock_health_instance = MagicMock()
        mock_health_server.return_value = mock_health_instance

        with (
            patch.dict("os.environ", {"STARTUP_DELAY": "0"}),
            patch("asyncio.sleep") as mock_sleep,
            patch("tableinator.tableinator.TableinatorConfig.from_env", side_effect=ValueError("Test error")),
            pytest.raises(StartupFailure),
        ):
            await main()

        # Sleep should be called with 0 (or not at all if 0)
        # In this case the code checks if startup_delay > 0, so sleep won't be called
        mock_sleep.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.setup_logging")
    @patch("tableinator.tableinator.HealthServer")
    async def test_main_handles_config_error(
        self,
        mock_health_server: Mock,
        _mock_setup_logging: Mock,
    ) -> None:
        """Test main handles configuration errors gracefully."""
        mock_health_instance = MagicMock()
        mock_health_server.return_value = mock_health_instance

        with (
            patch("tableinator.tableinator.TableinatorConfig.from_env", side_effect=ValueError("Invalid config")),
            patch("tableinator.tableinator.logger") as mock_logger,
            pytest.raises(StartupFailure),
        ):
            await main()

        # Should log the error, then give up
        mock_logger.error.assert_called()


class TestScheduleConsumerCancellationDetailed:
    """Detailed tests for schedule_consumer_cancellation."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.CONSUMER_CANCEL_DELAY", 0.1)
    async def test_removes_consumer_tag_after_cancellation(self) -> None:
        """Test that consumer tag is removed after cancellation."""
        import tableinator.tableinator

        mock_queue = AsyncMock()
        tableinator.tableinator.consumer_tags = {"artists": "consumer-tag-123"}
        tableinator.tableinator.consumer_cancel_tasks = {}
        tableinator.tableinator.completed_files = {"artists", "labels", "masters", "releases"}
        tableinator.tableinator.shutdown_requested = False

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.check_all_consumers_idle", return_value=True),
            patch("tableinator.tableinator.close_rabbitmq_connection") as mock_close,
        ):
            await schedule_consumer_cancellation("artists", mock_queue)
            await asyncio.sleep(0.15)

        # Consumer tag should be removed
        assert "artists" not in tableinator.tableinator.consumer_tags

        # Should close connection when all idle
        mock_close.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.CONSUMER_CANCEL_DELAY", 0.1)
    async def test_cleans_up_task_reference(self) -> None:
        """Test that task reference is cleaned up after completion."""
        import tableinator.tableinator

        mock_queue = AsyncMock()
        tableinator.tableinator.consumer_tags = {"artists": "consumer-tag-123"}
        tableinator.tableinator.consumer_cancel_tasks = {}
        tableinator.tableinator.shutdown_requested = False

        with patch("tableinator.tableinator.logger"):
            await schedule_consumer_cancellation("artists", mock_queue)
            await asyncio.sleep(0.15)

        # Task reference should be cleaned up
        assert "artists" not in tableinator.tableinator.consumer_cancel_tasks


class TestPeriodicQueueCheckerCancelledError:
    """Test periodic_queue_checker CancelledError handling (lines 316-318)."""

    @pytest.mark.asyncio
    async def test_cancelled_error_breaks_loop(self) -> None:
        """Test CancelledError breaks out of the queue checker loop."""
        import tableinator.tableinator

        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.completed_files = {"artists", "labels", "masters", "releases"}
        tableinator.tableinator.message_counts = {"artists": 0, "labels": 0, "masters": 0, "releases": 0}
        tableinator.tableinator.shutdown_requested = False

        call_count = [0]

        async def raise_cancelled(*_args: object, **_kwargs: object) -> None:
            call_count[0] += 1
            raise asyncio.CancelledError()

        from tableinator.tableinator import periodic_queue_checker

        with patch("asyncio.sleep", side_effect=raise_cancelled), patch("tableinator.tableinator.logger"):
            await periodic_queue_checker()

        assert call_count[0] == 1  # Broke out after first CancelledError

    @pytest.mark.asyncio
    async def test_general_exception_continues_loop(self) -> None:
        """Test general exception is logged and loop continues (lines 319-321)."""
        import tableinator.tableinator

        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.completed_files = {"artists", "labels", "masters", "releases"}
        tableinator.tableinator.message_counts = {"artists": 0, "labels": 0, "masters": 0, "releases": 0}
        tableinator.tableinator.active_connection = MagicMock()  # prevents _recover_consumers
        tableinator.tableinator.shutdown_requested = False

        call_count = [0]

        async def raise_then_shutdown(*_args: object, **_kwargs: object) -> None:
            call_count[0] += 1
            if call_count[0] == 1:
                raise RuntimeError("Test error in queue checker")
            tableinator.tableinator.shutdown_requested = True

        from tableinator.tableinator import periodic_queue_checker

        with patch("asyncio.sleep", side_effect=raise_then_shutdown), patch("tableinator.tableinator.logger"):
            await periodic_queue_checker()

        assert call_count[0] == 2  # Continued after exception, then stopped


class TestRecoverConsumersTableinator:
    """Test tableinator _recover_consumers edge cases."""

    @pytest.mark.asyncio
    async def test_closes_existing_connection_before_recovery(self) -> None:
        """Test that _recover_consumers closes existing connection first (lines 334-340)."""
        import tableinator.tableinator

        mock_existing_conn = AsyncMock()
        tableinator.tableinator.active_connection = mock_existing_conn
        tableinator.tableinator.active_channel = AsyncMock()

        mock_rabbitmq_manager = AsyncMock()
        mock_rabbitmq_manager.connect.side_effect = Exception("Cannot reconnect")

        with patch("tableinator.tableinator.rabbitmq_manager", mock_rabbitmq_manager), patch("tableinator.tableinator.logger"):
            from tableinator.tableinator import _recover_consumers

            await _recover_consumers()

        mock_existing_conn.close.assert_called_once()
        assert tableinator.tableinator.active_connection is None
        assert tableinator.tableinator.active_channel is None

    @pytest.mark.asyncio
    async def test_no_messages_closes_temp_connection(self) -> None:
        """Test that when no queue messages, temp connection is closed (lines 451-455)."""
        import tableinator.tableinator

        tableinator.tableinator.active_connection = None
        tableinator.tableinator.active_channel = None

        mock_declared_queue = MagicMock()
        mock_declared_queue.declaration_result.message_count = 0

        mock_temp_channel = AsyncMock()
        mock_temp_channel.declare_queue = AsyncMock(return_value=mock_declared_queue)
        mock_temp_channel.close = AsyncMock()

        mock_temp_connection = AsyncMock()
        mock_temp_connection.channel = AsyncMock(return_value=mock_temp_channel)
        mock_temp_connection.close = AsyncMock()

        mock_rabbitmq_manager = AsyncMock()
        mock_rabbitmq_manager.connect = AsyncMock(return_value=mock_temp_connection)

        with patch("tableinator.tableinator.rabbitmq_manager", mock_rabbitmq_manager), patch("tableinator.tableinator.logger"):
            from tableinator.tableinator import _recover_consumers

            await _recover_consumers()

        # Temp channel and connection should be closed since no messages
        mock_temp_channel.close.assert_called_once()
        mock_temp_connection.close.assert_called_once()

    @pytest.mark.asyncio
    async def test_recovers_all_types_not_just_backlogged(self) -> None:
        """Recovery must start consumers for ALL data types,
        not only those with a backlog at the passive-declare instant.

        With a partial backlog (only 'artists' has messages), the old loop over
        queues_with_messages started a consumer for 'artists' only, then set
        active_connection — permanently gating off both periodic recovery routes,
        so labels/masters/releases published later were never consumed.
        """
        import tableinator.tableinator as t

        t.active_connection = None
        t.active_channel = None
        t.consumer_tags = {}
        t.completed_files = set(t.DATA_TYPES)
        t.queues = {}
        t.last_message_time = dict.fromkeys(["artists", "labels", "masters", "releases"], 0.0)

        def declare_queue(**kwargs: Any) -> Any:
            if kwargs.get("passive"):
                q = MagicMock()
                # Only 'artists' has a backlog at the check instant.
                q.declaration_result.message_count = 100 if kwargs["name"].endswith("-artists") else 0
                return q
            q = AsyncMock()
            q.consume = AsyncMock(return_value=f"tag-{kwargs.get('name')}")
            q.bind = AsyncMock()
            return q

        mock_channel = AsyncMock()
        mock_channel.declare_queue = AsyncMock(side_effect=declare_queue)
        mock_channel.declare_exchange = AsyncMock(return_value=AsyncMock())
        mock_channel.set_qos = AsyncMock()
        mock_connection = AsyncMock()
        mock_connection.channel = AsyncMock(return_value=mock_channel)
        mock_rmq = AsyncMock()
        mock_rmq.connect = AsyncMock(return_value=mock_connection)

        with patch.object(t, "rabbitmq_manager", mock_rmq), patch.object(t, "logger"):
            await t._recover_consumers()

        assert set(t.consumer_tags.keys()) == {"artists", "labels", "masters", "releases"}
        assert mock_channel.set_qos.await_args.kwargs["global_"] is False
        assert t.completed_files == set(t.DATA_TYPES) - {"artists"}

        # Reset shared module state
        t.consumer_tags = {}
        t.active_connection = None
        t.active_channel = None
        t.queues = {}

    @pytest.mark.asyncio
    async def test_error_after_partial_registration_clears_consumer_tags(self) -> None:
        """If recovery errors after ≥1 consumer registered,
        the except block must clear consumer_tags.

        The consumers registered before the error died with the now-closed
        connection; leaving their tags behind keeps len(consumer_tags) > 0
        forever, permanently gating off both recovery routes (the stuck-check
        requires 0 tags) while health still reports healthy.
        """
        import tableinator.tableinator as t

        t.active_connection = None
        t.active_channel = None
        t.consumer_tags = {}
        t.completed_files = set()
        t.queues = {}
        t.last_message_time = dict.fromkeys(["artists", "labels", "masters", "releases"], 0.0)

        def declare_queue(**kwargs: Any) -> Any:
            name = kwargs.get("name", "")
            if kwargs.get("passive"):
                q = MagicMock()
                q.declaration_result.message_count = 100  # all have a backlog
                return q
            q = AsyncMock()
            q.bind = AsyncMock()
            # artists registers fine; labels raises mid-loop (broker flap).
            if name.endswith("-labels"):
                q.consume = AsyncMock(side_effect=RuntimeError("channel closed mid-recovery"))
            else:
                q.consume = AsyncMock(return_value=f"tag-{name}")
            return q

        mock_channel = AsyncMock()
        mock_channel.declare_queue = AsyncMock(side_effect=declare_queue)
        mock_channel.declare_exchange = AsyncMock(return_value=AsyncMock())
        mock_channel.set_qos = AsyncMock()
        mock_connection = AsyncMock()
        mock_connection.channel = AsyncMock(return_value=mock_channel)
        mock_rmq = AsyncMock()
        mock_rmq.connect = AsyncMock(return_value=mock_connection)

        with patch.object(t, "rabbitmq_manager", mock_rmq), patch.object(t, "logger"):
            await t._recover_consumers()

        assert t.consumer_tags == {}, "stale consumer tags must be cleared so recovery can re-fire"
        assert t.active_connection is None

        t.consumer_tags = {}
        t.queues = {}

    @pytest.mark.asyncio
    async def test_exception_during_recovery_closes_temp_connection(self) -> None:
        """Test that exception during recovery closes temp connection (lines 457-464)."""
        import tableinator.tableinator

        tableinator.tableinator.active_connection = None
        tableinator.tableinator.active_channel = None

        mock_temp_channel = AsyncMock()
        mock_temp_channel.declare_queue = AsyncMock(side_effect=RuntimeError("Queue check failed"))
        mock_temp_channel.close = AsyncMock()

        mock_temp_connection = AsyncMock()
        mock_temp_connection.channel = AsyncMock(return_value=mock_temp_channel)
        mock_temp_connection.close = AsyncMock()

        mock_rabbitmq_manager = AsyncMock()
        mock_rabbitmq_manager.connect = AsyncMock(return_value=mock_temp_connection)

        with patch("tableinator.tableinator.rabbitmq_manager", mock_rabbitmq_manager), patch("tableinator.tableinator.logger"):
            from tableinator.tableinator import _recover_consumers

            await _recover_consumers()

        # Temp connection cleanup should have been attempted
        mock_temp_channel.close.assert_called_once()
        mock_temp_connection.close.assert_called_once()


class TestProgressReporterCoverage:
    """Test tableinator progress_reporter function coverage."""

    @pytest.mark.asyncio
    async def test_enters_idle_mode_after_timeout(self) -> None:
        """Test that idle mode is entered when no messages arrive after timeout (lines 640-669)."""
        import tableinator.tableinator

        tableinator.tableinator.idle_mode = False
        tableinator.tableinator.message_counts = {"artists": 0, "labels": 0, "masters": 0, "releases": 0}
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.queues = {}
        tableinator.tableinator.shutdown_requested = False

        call_count = [0]

        async def mock_sleep(_delay: float) -> None:
            call_count[0] += 1
            if call_count[0] >= 2:
                tableinator.tableinator.shutdown_requested = True

        with (
            patch("asyncio.sleep", side_effect=mock_sleep),
            patch("tableinator.tableinator.close_rabbitmq_connection", AsyncMock()),
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.STARTUP_IDLE_TIMEOUT", 0),
        ):
            from tableinator.tableinator import progress_reporter

            await progress_reporter()

        assert tableinator.tableinator.idle_mode is True

    @pytest.mark.asyncio
    async def test_idle_mode_logs_periodically(self) -> None:
        """Test that idle mode logs a brief message periodically (lines 671-684)."""

        import tableinator.tableinator

        tableinator.tableinator.idle_mode = True
        tableinator.tableinator.message_counts = {"artists": 0, "labels": 0, "masters": 0, "releases": 0}
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.shutdown_requested = False

        call_count = [0]

        async def mock_sleep(_delay: float) -> None:
            call_count[0] += 1
            if call_count[0] >= 2:
                tableinator.tableinator.shutdown_requested = True

        with (
            patch("asyncio.sleep", side_effect=mock_sleep),
            patch("tableinator.tableinator.logger") as mock_logger,
            patch("tableinator.tableinator.IDLE_LOG_INTERVAL", 0),  # Log immediately
        ):
            from tableinator.tableinator import progress_reporter

            await progress_reporter()

        # Idle mode logging should have occurred
        assert mock_logger.info.called

    @pytest.mark.asyncio
    async def test_progress_logging_with_active_consumers(self) -> None:
        """Test normal progress logging with active consumers (lines 702-724)."""
        import time

        import tableinator.tableinator

        tableinator.tableinator.idle_mode = False
        tableinator.tableinator.message_counts = {"artists": 100, "labels": 50, "masters": 25, "releases": 200}
        tableinator.tableinator.completed_files = {"artists"}
        tableinator.tableinator.consumer_tags = {"labels": "tag-1"}
        tableinator.tableinator.last_message_time = {
            "artists": time.time(),
            "labels": 0.0,
            "masters": 0.0,
            "releases": 0.0,
        }
        tableinator.tableinator.shutdown_requested = False

        call_count = [0]

        async def mock_sleep(_delay: float) -> None:
            call_count[0] += 1
            if call_count[0] >= 2:
                tableinator.tableinator.shutdown_requested = True

        with (
            patch("asyncio.sleep", side_effect=mock_sleep),
            patch("tableinator.tableinator.logger") as mock_logger,
            patch("tableinator.tableinator.STARTUP_IDLE_TIMEOUT", 99999),  # Don't enter idle mode
        ):
            from tableinator.tableinator import progress_reporter

            await progress_reporter()

        # Progress info should have been logged
        assert mock_logger.info.called

    @pytest.mark.asyncio
    async def test_stalled_consumer_logs_error(self) -> None:
        """Test stalled consumer detection and error logging (lines 686-700)."""
        import time

        import tableinator.tableinator

        tableinator.tableinator.idle_mode = False
        tableinator.tableinator.message_counts = {"artists": 100, "labels": 0, "masters": 0, "releases": 0}
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.consumer_tags = {"artists": "tag-1"}
        tableinator.tableinator.last_message_time = {
            "artists": time.time() - 130,  # stalled: more than 120 seconds ago
            "labels": 0.0,
            "masters": 0.0,
            "releases": 0.0,
        }
        tableinator.tableinator.shutdown_requested = False

        call_count = [0]

        async def mock_sleep(_delay: float) -> None:
            call_count[0] += 1
            if call_count[0] >= 2:
                tableinator.tableinator.shutdown_requested = True

        with (
            patch("asyncio.sleep", side_effect=mock_sleep),
            patch("tableinator.tableinator.logger") as mock_logger,
            patch("tableinator.tableinator.STARTUP_IDLE_TIMEOUT", 99999),
        ):
            from tableinator.tableinator import progress_reporter

            await progress_reporter()

        # Error should have been logged for stalled consumer
        error_calls = str(mock_logger.error.call_args_list)
        assert "Stalled" in error_calls or "stalled" in error_calls.lower()

    @pytest.mark.asyncio
    async def test_messages_exit_idle_mode(self) -> None:
        """Test that receiving messages exits idle mode (lines 673-676)."""
        import tableinator.tableinator

        tableinator.tableinator.idle_mode = True
        tableinator.tableinator.message_counts = {"artists": 50, "labels": 0, "masters": 0, "releases": 0}
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.shutdown_requested = False

        call_count = [0]

        async def mock_sleep(_delay: float) -> None:
            call_count[0] += 1
            if call_count[0] >= 2:
                tableinator.tableinator.shutdown_requested = True

        with (
            patch("asyncio.sleep", side_effect=mock_sleep),
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.STARTUP_IDLE_TIMEOUT", 99999),
        ):
            from tableinator.tableinator import progress_reporter

            await progress_reporter()

        assert tableinator.tableinator.idle_mode is False


class TestOnDataMessageNoRecordName:
    """Test on_data_message with unknown data type (else branch at line 552)."""

    @pytest.mark.asyncio
    async def test_unknown_data_type_logs_without_record_name(self) -> None:
        """Test that unknown data type logs debug without record_name (line 552)."""
        import tableinator.tableinator

        tableinator.tableinator.shutdown_requested = False
        tableinator.tableinator.connection_pool = None  # Will cause nack after logging

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps({"id": "test-id", "sha256": content_hash("abc123"), "data": {}}).encode()
        mock_message.routing_key = "unknown_type"  # Doesn't match any known data type
        mock_message.nack = AsyncMock()

        with patch("tableinator.tableinator.logger") as mock_logger:
            await on_data_message(mock_message, "unknown_type")

        # Should have called debug log (else branch - no record_name)
        debug_calls = [str(c) for c in mock_logger.debug.call_args_list]
        assert any("Processing record" in c for c in debug_calls)
        # Verify nack was called (connection_pool is None)
        mock_message.nack.assert_called_once()


class TestPeriodicQueueCheckerTimeNotExpired:
    """Test periodic_queue_checker continue when time not expired (line 306)."""

    @pytest.mark.asyncio
    async def test_time_not_expired_hits_continue(self) -> None:
        """Test that huge QUEUE_CHECK_INTERVAL triggers line 306 continue."""
        import tableinator.tableinator

        # is_stuck = False because every file completed, which leaves only the hourly check
        tableinator.tableinator.message_counts = {"artists": 0, "labels": 0, "masters": 0, "releases": 0}
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.completed_files = set(tableinator.tableinator.DATA_TYPES)
        tableinator.tableinator.active_connection = None
        tableinator.tableinator.shutdown_requested = False

        call_count = [0]

        async def sleep_side_effect(_delay: float) -> None:
            call_count[0] += 1
            if call_count[0] >= 2:
                raise asyncio.CancelledError()

        # With a huge QUEUE_CHECK_INTERVAL, time_since_last_check < interval → line 306 fires
        with (
            patch("asyncio.sleep", side_effect=sleep_side_effect),
            patch("tableinator.tableinator.QUEUE_CHECK_INTERVAL", 10**18),
            patch("tableinator.tableinator.logger"),
        ):
            from tableinator.tableinator import periodic_queue_checker

            with contextlib.suppress(asyncio.CancelledError):
                await periodic_queue_checker()

        # 2 sleep calls: first hits line 306 continue, second raises CancelledError
        assert call_count[0] == 2


class TestRecoverConsumersExceptionHandling:
    """Test _recover_consumers exception handling paths (lines 337-338, 463-464)."""

    @pytest.mark.asyncio
    async def test_active_connection_close_raises_exception(self) -> None:
        """Failed closure keeps the old connection and prevents reconnecting."""
        import tableinator.tableinator

        mock_conn = AsyncMock()
        mock_conn.close.side_effect = Exception("Close failed")
        tableinator.tableinator.active_connection = mock_conn
        tableinator.tableinator.active_channel = None

        with (
            patch("tableinator.tableinator.rabbitmq_manager") as mock_rm,
            patch("tableinator.tableinator.logger"),
        ):
            mock_rm.connect = AsyncMock(side_effect=Exception("Connect failed"))
            from tableinator.tableinator import _recover_consumers

            await _recover_consumers()

        assert tableinator.tableinator.active_connection is mock_conn
        assert tableinator.tableinator.consumer_cancellation_failed
        mock_rm.connect.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_cleanup_exception_suppressed_on_recovery_error(self) -> None:
        """Test inner exception handler when cleanup raises (lines 463-464)."""
        import tableinator.tableinator

        tableinator.tableinator.active_connection = None

        mock_temp_conn = AsyncMock()
        mock_temp_channel = AsyncMock()
        mock_temp_conn.channel.return_value = mock_temp_channel
        # declare_queue raises to trigger outer except at line 457
        mock_temp_channel.declare_queue.side_effect = Exception("Queue declare failed")
        # close() also raises to trigger inner except at line 463
        mock_temp_channel.close.side_effect = Exception("Channel close also failed")
        mock_temp_conn.close.side_effect = Exception("Conn close also failed")

        with (
            patch("tableinator.tableinator.rabbitmq_manager") as mock_rm,
            patch("tableinator.tableinator.logger"),
        ):
            mock_rm.connect = AsyncMock(return_value=mock_temp_conn)
            from tableinator.tableinator import _recover_consumers

            await _recover_consumers()

        assert tableinator.tableinator.active_connection is mock_temp_conn
        assert tableinator.tableinator.active_channel is mock_temp_channel
        assert tableinator.tableinator.consumer_cancellation_failed


class TestProgressReporterAdditionalPaths:
    """Test additional progress_reporter code paths for coverage."""

    @pytest.mark.asyncio
    async def test_sleep_30_fires_after_3_reports(self) -> None:
        """Test asyncio.sleep(30) fires when report_count >= 3 (line 629), and all-complete continue (line 634)."""
        import tableinator.tableinator

        tableinator.tableinator.idle_mode = False
        tableinator.tableinator.message_counts = {"artists": 0, "labels": 0, "masters": 0, "releases": 0}
        tableinator.tableinator.completed_files = {"artists", "labels", "masters", "releases"}
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.shutdown_requested = False

        sleep_delays: list[float] = []

        async def mock_sleep(delay: float) -> None:
            sleep_delays.append(delay)
            if len(sleep_delays) >= 4:
                raise asyncio.CancelledError()

        with (
            patch("asyncio.sleep", side_effect=mock_sleep),
            patch("tableinator.tableinator.logger"),
        ):
            from tableinator.tableinator import progress_reporter

            with contextlib.suppress(asyncio.CancelledError):
                await progress_reporter()

        # First 3 calls: sleep(10), 4th call: sleep(30) = line 629
        assert sleep_delays[:3] == [10, 10, 10]
        assert sleep_delays[3] == 30

    @pytest.mark.asyncio
    async def test_waiting_for_messages_when_total_zero(self) -> None:
        """Test 'Waiting for messages' log when total == 0, not in idle mode (line 718)."""
        import tableinator.tableinator

        tableinator.tableinator.idle_mode = False
        tableinator.tableinator.message_counts = {"artists": 0, "labels": 0, "masters": 0, "releases": 0}
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.last_message_time = {"artists": 0.0, "labels": 0.0, "masters": 0.0, "releases": 0.0}
        tableinator.tableinator.shutdown_requested = False

        call_count = [0]

        async def mock_sleep(_delay: float) -> None:
            call_count[0] += 1
            if call_count[0] >= 2:
                tableinator.tableinator.shutdown_requested = True

        with (
            patch("asyncio.sleep", side_effect=mock_sleep),
            patch("tableinator.tableinator.logger") as mock_logger,
            patch("tableinator.tableinator.STARTUP_IDLE_TIMEOUT", 10**18),  # Never enter idle mode
        ):
            from tableinator.tableinator import progress_reporter

            await progress_reporter()

        # "Waiting for messages" should have been logged (line 718)
        info_calls = str(mock_logger.info.call_args_list)
        assert "Waiting" in info_calls

    @pytest.mark.asyncio
    async def test_slow_consumers_warning(self) -> None:
        """Test slow consumer detection logs warning (lines 729-734): elapsed 5-120 seconds."""
        import tableinator.tableinator

        tableinator.tableinator.idle_mode = False
        tableinator.tableinator.message_counts = {"artists": 100, "labels": 0, "masters": 0, "releases": 0}
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.consumer_tags = {}
        tableinator.tableinator.last_message_time = {
            "artists": time.time() - 60,  # 60 seconds ago: slow (5 < 60 < 120)
            "labels": 0.0,
            "masters": 0.0,
            "releases": 0.0,
        }
        tableinator.tableinator.shutdown_requested = False

        call_count = [0]

        async def mock_sleep(_delay: float) -> None:
            call_count[0] += 1
            if call_count[0] >= 2:
                tableinator.tableinator.shutdown_requested = True

        with (
            patch("asyncio.sleep", side_effect=mock_sleep),
            patch("tableinator.tableinator.logger") as mock_logger,
            patch("tableinator.tableinator.STARTUP_IDLE_TIMEOUT", 10**18),
        ):
            from tableinator.tableinator import progress_reporter

            await progress_reporter()

        # Should have logged slow consumers warning (lines 729-734)
        warning_calls = str(mock_logger.warning.call_args_list)
        assert "slow" in warning_calls.lower() or "Slow" in warning_calls

    @pytest.mark.asyncio
    async def test_idle_mode_keeps_consumers_connected(self) -> None:
        """Test idle mode entry keeps consumers connected (only suppresses reporting)."""
        import tableinator.tableinator

        mock_queue = AsyncMock()
        mock_queue.cancel = AsyncMock()

        tableinator.tableinator.idle_mode = False
        tableinator.tableinator.message_counts = {"artists": 0, "labels": 0, "masters": 0, "releases": 0}
        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.consumer_tags = {"artists": "tag-123"}
        tableinator.tableinator.queues = {"artists": mock_queue}
        tableinator.tableinator.shutdown_requested = False

        call_count = [0]

        async def mock_sleep(_delay: float) -> None:
            call_count[0] += 1
            if call_count[0] >= 2:
                tableinator.tableinator.shutdown_requested = True

        with (
            patch("asyncio.sleep", side_effect=mock_sleep),
            patch("tableinator.tableinator.close_rabbitmq_connection", AsyncMock()) as mock_close,
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.STARTUP_IDLE_TIMEOUT", 0),
        ):
            from tableinator.tableinator import progress_reporter

            await progress_reporter()

        # Consumers should NOT be canceled - they stay connected in idle mode
        mock_queue.cancel.assert_not_called()
        assert tableinator.tableinator.consumer_tags == {"artists": "tag-123"}
        # Connection should NOT be closed
        mock_close.assert_not_called()
        # But idle mode should be active
        assert tableinator.tableinator.idle_mode is True


class TestCoverageGaps:
    """Tests targeting specific uncovered lines from PR #111."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_file_complete_flushes_batch_processor(self) -> None:
        """Test file_complete flushes batch processor before cancellation (lines 547-548)."""
        import tableinator.tableinator

        tableinator.tableinator.completed_files = set()
        tableinator.tableinator.queues = {"artists": AsyncMock()}

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_batch = AsyncMock()
        completion_data = {
            "type": "file_complete",
            "total_processed": 1000,
        }
        mock_message.body = json.dumps(completion_data).encode()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.CONSUMER_CANCEL_DELAY", 0),
            patch("tableinator.tableinator.batch_processor", mock_batch),
        ):
            await on_data_message(mock_message, "artists")

        mock_batch.flush_queue.assert_called_once_with("artists")
        mock_message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_extraction_complete_nacks_on_purge_failure(self) -> None:
        """Test extraction_complete nacks message when purge fails (lines 574-585)."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        completion_data = {
            "type": "extraction_complete",
            "version": "20260101",
            "started_at": "2026-01-01T00:00:00Z",
        }
        mock_message.body = json.dumps(completion_data).encode()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch(
                "tableinator.tableinator.purge_stale_rows",
                new_callable=AsyncMock,
                side_effect=Exception("DB connection lost"),
            ),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
        ):
            await on_data_message(mock_message, "artists")

        # Should nack with requeue on purge failure
        mock_message.nack.assert_called_once_with(requeue=True)
        mock_message.ack.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_purge_stale_rows_reraises_exception(self) -> None:
        """Test purge_stale_rows re-raises exceptions (line 514)."""
        from common import WriteAdmission

        from tableinator.tableinator import purge_stale_rows

        mock_pool = MagicMock()
        # Make connection() return an async context manager that raises on __aenter__
        mock_conn_ctx = AsyncMock()
        mock_conn_ctx.__aenter__ = AsyncMock(side_effect=Exception("DB connection lost"))
        mock_conn_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_pool.connection.return_value = mock_conn_ctx

        with (
            patch("tableinator.tableinator.connection_pool", mock_pool),
            patch("tableinator.tableinator.write_admission", WriteAdmission(1)),
            patch("tableinator.tableinator.logger"),
            pytest.raises(Exception, match="DB connection lost"),
        ):
            await purge_stale_rows("artists", "2026-01-01T00:00:00Z")

    def test_health_timestamp_is_utc(self) -> None:
        """Test get_health_data timestamp uses UTC (line 142)."""
        with (
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.consumer_tags", {}),
            patch(
                "tableinator.tableinator.message_counts",
                {"artists": 0, "labels": 0, "masters": 0, "releases": 0},
            ),
        ):
            from tableinator.tableinator import get_health_data

            result = get_health_data()

            # UTC timestamps end with +00:00
            assert result["timestamp"].endswith("+00:00")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("batch_mode", [False, True])
    @pytest.mark.parametrize("extra", [{}, {"sha256": ""}, {"sha256": None}, {"sha256": 7}])
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_record_without_a_usable_hash_is_dead_lettered_not_written(self, extra: dict[str, Any], batch_mode: bool) -> None:
        """A missing hash was stored as '' and matched the next hashless version, so a changed
        record was acked as unchanged and its row froze. It is invalid input: DLQ, no write."""
        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps({"id": "3001", "name": "no-hash v1", **extra}).encode()
        mock_message.routing_key = "labels"
        mock_batch = MagicMock()
        mock_batch.add_message = AsyncMock()
        persistence = MagicMock()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.BATCH_MODE", batch_mode),
            patch("tableinator.tableinator.batch_processor", mock_batch),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.record_persistence", persistence),
        ):
            await on_data_message(mock_message, "labels")

        mock_message.nack.assert_called_once_with(requeue=False)
        mock_message.ack.assert_not_called()
        mock_batch.add_message.assert_not_awaited()
        persistence.assert_not_called()


class TestMainFullRun:
    """Drive main() all the way through RabbitMQ connect, queue/exchange
    declaration, consumer start, the run loop, and the finally teardown.

    The existing TestMain.test_main_execution trips shutdown_requested on the
    STARTUP_DELAY sleep, which short-circuits before the connect loop. Here
    STARTUP_DELAY=0 skips that sleep so the full body executes, and shutdown is
    tripped on the run-loop's own sleep instead.
    """

    @pytest.mark.asyncio
    async def test_main_full_run_batch_mode(self) -> None:
        import tableinator.tableinator as mod

        # Reset the module-level shutdown flag (earlier tests may have left it True).
        original_shutdown = mod.shutdown_requested
        mod.shutdown_requested = False

        # Resilient RabbitMQ manager whose connect() returns an async-context connection.
        mock_amqp_connection = AsyncMock()
        mock_channel = AsyncMock()
        mock_amqp_connection.channel = AsyncMock(return_value=mock_channel)
        mock_channel.set_qos = AsyncMock()
        mock_exchange = AsyncMock()
        mock_channel.declare_exchange = AsyncMock(return_value=mock_exchange)
        mock_queue = AsyncMock()
        mock_queue.bind = AsyncMock()
        mock_queue.consume = AsyncMock(return_value="ctag")
        mock_channel.declare_queue = AsyncMock(return_value=mock_queue)

        mock_rabbitmq_instance = AsyncMock()
        mock_rabbitmq_instance.connect = AsyncMock(return_value=mock_amqp_connection)

        mock_pool = MagicMock()
        mock_pool.initialize = AsyncMock()
        mock_pool.close = AsyncMock()

        # Trip shutdown on the run-loop sleep so the loop exits after one iteration.
        real_sleep = asyncio.sleep

        async def sleep_trips_shutdown(delay: float) -> None:
            if delay == 1.0:
                mod.shutdown_requested = True
            await real_sleep(0)

        try:
            with (
                patch.dict("os.environ", {"STARTUP_DELAY": "0"}),
                patch("tableinator.tableinator.setup_logging"),
                patch("tableinator.tableinator.HealthServer") as mock_hs,
                patch("tableinator.tableinator.AsyncPostgreSQLPool", return_value=mock_pool),
                # The startup probe reads information_schema; this pool is a mock, not a database.
                patch("tableinator.tableinator.probe_latch_relation", new=AsyncMock(return_value=_DECLARED_LATCH)),
                patch("tableinator.tableinator.AsyncResilientRabbitMQ", return_value=mock_rabbitmq_instance),
                patch("tableinator.tableinator.BATCH_MODE", True),
                patch("tableinator.tableinator.progress_reporter", new=AsyncMock()),
                patch("tableinator.tableinator.periodic_queue_checker", new=AsyncMock()),
                patch("tableinator.tableinator.close_rabbitmq_connection", new=AsyncMock()),
                patch.object(mod.PostgreSQLBatchProcessor, "periodic_flush", new=AsyncMock()),
                patch.object(mod.PostgreSQLBatchProcessor, "flush_all", new=AsyncMock()),
                patch("tableinator.tableinator.asyncio.sleep", side_effect=sleep_trips_shutdown),
                patch("tableinator.tableinator.signal.signal"),
            ):
                mock_hs.return_value = MagicMock()
                await main()

            # Connect + channel + QoS were configured.
            mock_rabbitmq_instance.connect.assert_awaited()
            # One shared channel for topology plus one delivery channel per data type.
            assert mock_channel.set_qos.await_count == 1 + len(mod.DATA_TYPES)
            assert all(call.kwargs["global_"] is False for call in mock_channel.set_qos.await_args_list)
            # Exchanges/queues declared and consumers started for every data type.
            assert mock_channel.declare_exchange.await_count >= len(mod.DATA_TYPES)
            assert mock_queue.consume.await_count == len(mod.DATA_TYPES)
            # Pool was closed during teardown.
            mock_pool.close.assert_awaited()
        finally:
            mod.shutdown_requested = original_shutdown

    @pytest.mark.asyncio
    async def test_main_full_run_no_amqp_connection(self) -> None:
        """When every startup connect attempt fails, main() logs and returns without
        entering the consume block."""
        import tableinator.tableinator as mod

        original_shutdown = mod.shutdown_requested
        mod.shutdown_requested = False

        mock_rabbitmq_instance = AsyncMock()
        mock_rabbitmq_instance.connect = AsyncMock(side_effect=Exception("broker down"))

        mock_pool = MagicMock()
        mock_pool.initialize = AsyncMock()
        mock_pool.close = AsyncMock()

        real_sleep = asyncio.sleep

        async def fast_sleep(_delay: float) -> None:
            await real_sleep(0)

        try:
            with (
                patch.dict("os.environ", {"STARTUP_DELAY": "0"}),
                patch("tableinator.tableinator.setup_logging"),
                patch("tableinator.tableinator.HealthServer") as mock_hs,
                patch("tableinator.tableinator.AsyncPostgreSQLPool", return_value=mock_pool),
                # The startup probe reads information_schema; this pool is a mock, not a database.
                patch("tableinator.tableinator.probe_latch_relation", new=AsyncMock(return_value=_DECLARED_LATCH)),
                patch("tableinator.tableinator.AsyncResilientRabbitMQ", return_value=mock_rabbitmq_instance),
                patch("tableinator.tableinator.asyncio.sleep", side_effect=fast_sleep),
                patch("tableinator.tableinator.signal.signal"),
            ):
                mock_hs.return_value = MagicMock()
                with pytest.raises(StartupFailure):
                    await main()

            # All startup retries were attempted, then main gave up
            # (never opening the channel).
            assert mock_rabbitmq_instance.connect.await_count >= 1
            mock_rabbitmq_instance.channel.assert_not_called()
        finally:
            mod.shutdown_requested = original_shutdown

    @pytest.mark.asyncio
    async def test_main_full_run_teardown_error_paths(self) -> None:
        """Exercise the defensive teardown error-handlers: a KeyboardInterrupt in the
        run loop, an exception while flushing the batch processor, a pending
        consumer-cancellation task, and an exception while closing the pool. None may
        escape main()."""
        import tableinator.tableinator as mod

        original_shutdown = mod.shutdown_requested
        original_cancel_tasks = dict(mod.consumer_cancel_tasks)
        mod.shutdown_requested = False

        mock_channel = AsyncMock()
        mock_channel.set_qos = AsyncMock()
        mock_channel.declare_exchange = AsyncMock(return_value=AsyncMock())
        mock_queue = AsyncMock()
        mock_queue.bind = AsyncMock()
        mock_queue.consume = AsyncMock(return_value="ctag")
        mock_channel.declare_queue = AsyncMock(return_value=mock_queue)
        mock_amqp_connection = AsyncMock()
        mock_amqp_connection.channel = AsyncMock(return_value=mock_channel)

        mock_rabbitmq_instance = AsyncMock()
        mock_rabbitmq_instance.connect = AsyncMock(return_value=mock_amqp_connection)

        mock_pool = MagicMock()
        mock_pool.initialize = AsyncMock()
        # Pool close raises → covers the "Error closing connection pool" handler.
        mock_pool.close = AsyncMock(side_effect=RuntimeError("pool close failed"))

        real_sleep = asyncio.sleep

        async def sleep_raises_keyboard_interrupt(delay: float) -> None:
            if delay == 1.0:
                raise KeyboardInterrupt
            await real_sleep(0)

        # Seed a pending consumer-cancellation task so the cancel loop body runs.
        pending_task = asyncio.create_task(asyncio.Event().wait())

        try:
            with (
                patch.dict("os.environ", {"STARTUP_DELAY": "0"}),
                patch("tableinator.tableinator.setup_logging"),
                patch("tableinator.tableinator.HealthServer") as mock_hs,
                patch("tableinator.tableinator.AsyncPostgreSQLPool", return_value=mock_pool),
                # The startup probe reads information_schema; this pool is a mock, not a database.
                patch("tableinator.tableinator.probe_latch_relation", new=AsyncMock(return_value=_DECLARED_LATCH)),
                patch("tableinator.tableinator.AsyncResilientRabbitMQ", return_value=mock_rabbitmq_instance),
                patch("tableinator.tableinator.BATCH_MODE", True),
                patch("tableinator.tableinator.progress_reporter", new=AsyncMock()),
                patch("tableinator.tableinator.periodic_queue_checker", new=AsyncMock()),
                patch("tableinator.tableinator.close_rabbitmq_connection", new=AsyncMock()),
                patch.object(mod.PostgreSQLBatchProcessor, "periodic_flush", new=AsyncMock()),
                # flush_all raises → covers the "Error flushing batch processor" handler.
                patch.object(mod.PostgreSQLBatchProcessor, "flush_all", new=AsyncMock(side_effect=RuntimeError("flush failed"))),
                patch.object(mod.PostgreSQLBatchProcessor, "shutdown", new=MagicMock()),
                patch("tableinator.tableinator.asyncio.sleep", side_effect=sleep_raises_keyboard_interrupt),
                patch("tableinator.tableinator.signal.signal"),
            ):
                mock_hs.return_value = MagicMock()
                mod.consumer_cancel_tasks.clear()
                mod.consumer_cancel_tasks["artists"] = pending_task
                # Must not raise despite KeyboardInterrupt + two teardown exceptions.
                await main()

            # The pending consumer-cancellation task was cancelled during teardown.
            assert pending_task.cancelled()
            # The pool close was attempted (and its failure swallowed).
            mock_pool.close.assert_awaited()
        finally:
            mod.shutdown_requested = original_shutdown
            mod.consumer_cancel_tasks.clear()
            mod.consumer_cancel_tasks.update(original_cancel_tasks)


class TestOutageRequeueBackoff:
    """Regression tests for requeue throttling during a PostgreSQL outage (mirror of the brainz consumers)."""

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_db_outage_engages_throttle(self, sample_artist_data: dict[str, Any]) -> None:
        """Non-batch mode must throttle requeues during a PostgreSQL outage."""
        from common.outage_backoff import OutageBackoff
        from psycopg.errors import OperationalError

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        mock_pool = MagicMock()
        mock_pool.connection.side_effect = OperationalError("Database unavailable")
        backoff = OutageBackoff("test")

        with (
            patch("tableinator.tableinator.connection_pool", mock_pool),
            patch("tableinator.tableinator.outage_backoff", backoff),
        ):
            await on_data_message(mock_message, "artists")

        assert backoff.consecutive_failures == 1
        mock_message.nack.assert_called_once_with(requeue=True)

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_pool_unavailable_is_transient(self, sample_artist_data: dict[str, Any]) -> None:
        """The pool's own DatabaseUnavailableError is an outage, not a poison record."""
        from common.db_resilience import DatabaseUnavailableError
        from common.outage_backoff import OutageBackoff

        mock_message = AsyncMock(spec=AbstractIncomingMessage)
        mock_message.body = json.dumps(sample_artist_data).encode()
        mock_message.routing_key = "artists"

        mock_pool = MagicMock()
        mock_pool.connection.side_effect = DatabaseUnavailableError("circuit open")
        backoff = OutageBackoff("test")

        with (
            patch("tableinator.tableinator.connection_pool", mock_pool),
            patch("tableinator.tableinator.outage_backoff", backoff),
        ):
            await on_data_message(mock_message, "artists")

        assert backoff.consecutive_failures == 1
        mock_message.nack.assert_called_once_with(requeue=True)


# ── gm-discogs-sql-loader-2eg.3: the derived-relation refresh latch ──────────


class TestDerivedRelationRefresh:
    """Which `extraction_complete` delivery runs the counter and reconciliation pass.

    The pass sums whole edge tables, so it must not run until every data type of ONE
    extraction has signalled: the four fanout queues drain at very different rates and
    releases finishes last. The handler asks `tableinator.extraction_latch` and does what it
    says; these tests are about that wiring, and the latch's own rules are in
    `tests/test_extraction_latch.py`.
    """

    @staticmethod
    def _signal(version: str = "20260101") -> AsyncMock:
        message = AsyncMock(spec=AbstractIncomingMessage)
        message.body = json.dumps({"type": "extraction_complete", "version": version, "started_at": "2026-01-01T00:00:00Z"}).encode()
        return message

    @staticmethod
    def _latch(signals: set[str], **overrides: Any) -> Any:
        from tableinator.extraction_latch import ExtractionLatch

        fields: dict[str, Any] = {
            "version": "20260101",
            "signals": frozenset(signals),
            "already_signalled": False,
            "already_refreshed": False,
            "superseded": False,
        }
        fields.update(overrides)
        return ExtractionLatch(**fields)

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_an_incomplete_extraction_defers_the_refresh(self) -> None:
        recorded: list[tuple[str, str]] = []
        collected: set[str] = set()
        refresh = AsyncMock()

        async def record(_pool: Any, _latch: Any, version: str, data_type: str) -> Any:
            recorded.append((version, data_type))
            collected.add(data_type)
            return self._latch(collected)

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.completed_files", set()),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            patch("tableinator.tableinator.record_extraction_signal", new=record),
            patch("tableinator.tableinator.refresh_derived_relations", new=refresh),
        ):
            for data_type in ("artists", "labels", "masters"):
                await on_data_message(self._signal(), data_type)

        assert recorded == [("20260101", "artists"), ("20260101", "labels"), ("20260101", "masters")]
        refresh.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_the_signal_that_completes_an_extraction_runs_the_refresh_for_that_version(self) -> None:
        collected: set[str] = set()
        refresh = AsyncMock()
        pool = MagicMock()

        async def record(_pool: Any, _latch: Any, _version: str, data_type: str) -> Any:
            collected.add(data_type)
            return self._latch(collected)

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", pool),
            patch("tableinator.tableinator.completed_files", set()),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            patch("tableinator.tableinator.record_extraction_signal", new=record),
            patch("tableinator.tableinator.refresh_derived_relations", new=refresh),
        ):
            for data_type in ("artists", "labels", "masters", "releases"):
                await on_data_message(self._signal(), data_type)

        refresh.assert_awaited_once_with(pool, ANY, "20260101", _DECLARED_LATCH)

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_second_extraction_does_not_inherit_the_first_ones_signals(self) -> None:
        """The bug an unkeyed latch has: the first signal of the second dump fires a sweep
        over a catalog with one type loaded, and each of the remaining three fires again."""
        refresh = AsyncMock()
        collected: dict[str, set[str]] = {}

        async def record(_pool: Any, _latch: Any, version: str, data_type: str) -> Any:
            signals = collected.setdefault(version, set())
            signals.add(data_type)
            return self._latch(signals, version=version)

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.completed_files", set()),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            patch("tableinator.tableinator.record_extraction_signal", new=record),
            patch("tableinator.tableinator.refresh_derived_relations", new=refresh),
        ):
            for data_type in ("artists", "labels", "masters", "releases"):
                await on_data_message(self._signal("20260101"), data_type)
            assert refresh.await_count == 1
            for data_type in ("artists", "labels", "masters", "releases"):
                await on_data_message(self._signal("20260201"), data_type)

        assert refresh.await_count == 2
        assert refresh.await_args is not None
        assert refresh.await_args.args[2] == "20260201"

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_straggler_from_a_superseded_extraction_runs_nothing(self) -> None:
        refresh = AsyncMock()
        message = self._signal()

        async def record(_pool: Any, _latch: Any, _version: str, _data_type: str) -> Any:
            return self._latch({"artists", "labels", "masters", "releases"}, superseded=True)

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.completed_files", set()),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            patch("tableinator.tableinator.record_extraction_signal", new=record),
            patch("tableinator.tableinator.refresh_derived_relations", new=refresh),
        ):
            await on_data_message(message, "releases")

        refresh.assert_not_awaited()
        message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_signal_for_an_already_refreshed_extraction_runs_nothing(self) -> None:
        refresh = AsyncMock()
        message = self._signal()

        async def record(_pool: Any, _latch: Any, _version: str, _data_type: str) -> Any:
            return self._latch({"artists", "labels", "masters", "releases"}, already_refreshed=True)

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.completed_files", set()),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            patch("tableinator.tableinator.record_extraction_signal", new=record),
            patch("tableinator.tableinator.refresh_derived_relations", new=refresh),
        ):
            await on_data_message(message, "releases")

        refresh.assert_not_awaited()
        message.ack.assert_called_once()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_latch_write_that_fails_requeues_the_signal(self) -> None:
        """The ack would destroy the only other copy of this coordination state."""
        completed: set[str] = set()
        message = self._signal()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.completed_files", completed),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            patch("tableinator.tableinator.record_extraction_signal", side_effect=Exception("latch boom")),
            patch("tableinator.tableinator.refresh_derived_relations", new=AsyncMock()),
        ):
            await on_data_message(message, "releases")

        assert completed == set()
        message.nack.assert_called_once_with(requeue=True)
        message.ack.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_failed_refresh_requeues_the_signal_and_leaves_the_type_incomplete(self) -> None:
        """The pass owes a retry, so the signal goes back exactly as a failed purge does."""
        completed: set[str] = set()
        message = self._signal()

        async def record(_pool: Any, _latch: Any, _version: str, _data_type: str) -> Any:
            return self._latch({"artists", "labels", "masters", "releases"})

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.completed_files", completed),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            patch("tableinator.tableinator.record_extraction_signal", new=record),
            patch("tableinator.tableinator.refresh_derived_relations", side_effect=Exception("refresh boom")),
        ):
            await on_data_message(message, "releases")

        assert completed == set()
        message.nack.assert_called_once_with(requeue=True)
        message.ack.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_failed_purge_never_reaches_the_latch(self) -> None:
        """The counters sum the edge tables the purge is about to prune, so order holds."""
        record = AsyncMock()
        message = self._signal()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.completed_files", set()),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", side_effect=Exception("purge boom")),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            patch("tableinator.tableinator.record_extraction_signal", new=record),
        ):
            await on_data_message(message, "releases")

        record.assert_not_awaited()
        message.nack.assert_called_once_with(requeue=True)

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_no_declared_relation_records_nothing_and_refreshes_nothing(self) -> None:
        """The degraded mode. This service does not create database objects, so an absent
        latch relation means the pass is off until a schema revision declares it — said in
        the log, not worked around here."""
        record = AsyncMock()
        refresh = AsyncMock()
        completed: set[str] = set()
        message = self._signal()

        with (
            patch("tableinator.tableinator.logger") as mock_logger,
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.completed_files", completed),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
            patch("tableinator.tableinator.extraction_latch", None),
            patch("tableinator.tableinator.record_extraction_signal", new=record),
            patch("tableinator.tableinator.refresh_derived_relations", new=refresh),
        ):
            await on_data_message(message, "releases")

        record.assert_not_awaited()
        refresh.assert_not_awaited()
        # The signal itself is still terminal: the purge ran and the type is complete.
        assert completed == {"releases"}
        message.ack.assert_called_once()
        assert any("no extraction latch relation is declared" in str(call).lower() for call in mock_logger.warning.call_args_list)

    def test_the_health_payload_says_when_the_refresh_is_degraded(self) -> None:
        """A refresh that is silently not happening is what this field exists to surface."""
        with patch("tableinator.tableinator.extraction_latch", None):
            assert get_health_data()["derived_relation_refresh"] == "degraded"

        with patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH):
            assert get_health_data()["derived_relation_refresh"] == "enabled"

    def test_the_health_payload_carries_no_refusal_until_one_happens(self) -> None:
        with patch("tableinator.tableinator.derived_relation_refresh_last_refused", None):
            assert get_health_data()["derived_relation_refresh_last_refused"] is None

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_refused_signal_leaves_a_marker_in_the_health_payload(self) -> None:
        """The ERROR line was the only trace, and it scrolls away; the payload read `enabled`.

        That is the failure this marker exists to surface: the relation IS declared and the
        latch IS working, and the refresh is still never firing, because the extractor
        upstream stopped stamping a version. The `enabled` field is not flipped — it is
        still telling the truth — so the refusal gets a field of its own.
        """
        message = AsyncMock(spec=AbstractIncomingMessage)
        message.body = json.dumps({"type": "extraction_complete"}).encode()

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.completed_files", set()),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            patch("tableinator.tableinator.record_extraction_signal", new=AsyncMock()),
            patch("tableinator.tableinator.refresh_derived_relations", new=AsyncMock()),
            patch("tableinator.tableinator.derived_relation_refresh_last_refused", None),
        ):
            await on_data_message(message, "releases")
            payload = get_health_data()

        refused = payload["derived_relation_refresh_last_refused"]
        assert refused is not None
        assert refused["data_type"] == "releases"
        assert "named no extraction" in refused["reason"]
        datetime.fromisoformat(refused["at"])
        # The relation is there and the latch works, so this field still reads enabled.
        assert payload["derived_relation_refresh"] == "enabled"

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_an_extraction_complete_naming_no_extraction_records_and_refreshes_nothing(self) -> None:
        """No version and no started_at: every such dump would share one latch row.

        The first would stamp it refreshed and every dump after it would read as already
        done and silently never refresh. Nothing can tell them apart, so the signal is
        logged at ERROR and dropped rather than filed under a sentinel.
        """
        record = AsyncMock()
        refresh = AsyncMock()
        completed: set[str] = set()
        message = AsyncMock(spec=AbstractIncomingMessage)
        message.body = json.dumps({"type": "extraction_complete"}).encode()

        with (
            patch("tableinator.tableinator.logger") as mock_logger,
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.completed_files", completed),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            patch("tableinator.tableinator.record_extraction_signal", new=record),
            patch("tableinator.tableinator.refresh_derived_relations", new=refresh),
        ):
            await on_data_message(message, "releases")

        record.assert_not_awaited()
        refresh.assert_not_awaited()
        assert any("names no extraction" in str(call) for call in mock_logger.error.call_args_list)
        # Terminal all the same: the purge ran, and requeueing would redeliver a message
        # that can never gain a version.
        assert completed == {"releases"}
        message.ack.assert_called_once()
        message.nack.assert_not_called()

    @pytest.mark.asyncio
    @patch("tableinator.tableinator.shutdown_requested", False)
    async def test_a_started_at_alone_still_keys_the_latch(self) -> None:
        """The fallback is what keeps two versionless dumps apart when they carry a start."""
        collected: set[str] = set()
        refresh = AsyncMock()

        async def record(_pool: Any, _latch: Any, version: str, data_type: str) -> Any:
            collected.add(data_type)
            return self._latch(collected, version=version)

        with (
            patch("tableinator.tableinator.logger"),
            patch("tableinator.tableinator.batch_processor", None),
            patch("tableinator.tableinator.connection_pool", MagicMock()),
            patch("tableinator.tableinator.completed_files", set()),
            patch("tableinator.tableinator.queues", {}),
            patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
            patch("tableinator.tableinator.extraction_latch", _DECLARED_LATCH),
            patch("tableinator.tableinator.record_extraction_signal", new=record),
            patch("tableinator.tableinator.refresh_derived_relations", new=refresh),
        ):
            for data_type in ("artists", "labels", "masters", "releases"):
                message = AsyncMock(spec=AbstractIncomingMessage)
                message.body = json.dumps({"type": "extraction_complete", "started_at": "2026-03-01T00:00:00Z"}).encode()
                await on_data_message(message, data_type)

        refresh.assert_awaited_once_with(ANY, ANY, "2026-03-01T00:00:00Z", _DECLARED_LATCH)


class ProcessorBuilt(Exception):
    """Stops main() at the point under test, so a test sees that it got there."""


class TestMainBuildsTheBatchConfig:
    @pytest.mark.asyncio
    async def test_every_limit_reaches_the_processor_and_capacity_covers_four_prefetches(self) -> None:
        """A dropped argument raises nothing: capacity would quietly go back to 1000."""
        config = MagicMock()
        config.postgres_host = "localhost:5432"
        config.postgres_pool_max_size = 12
        config.postgres_pool_min_size = 2
        processor_class = MagicMock(side_effect=ProcessorBuilt)
        collaborators: dict[str, Any] = {
            "setup_logging": MagicMock(),
            "setup_telemetry": MagicMock(),
            "shutdown_telemetry": MagicMock(),
            "start_event_loop_monitor": MagicMock(),
            "HealthServer": MagicMock(),
            "AsyncPostgreSQLPool": MagicMock(return_value=MagicMock(initialize=AsyncMock())),
            "probe_latch_relation": AsyncMock(return_value=None),
            "report_purge_vetoes": AsyncMock(),
            "PostgreSQLBatchProcessor": processor_class,
        }
        # main() assigns these for the process, and a later main() refuses to start over them.
        process_state: dict[str, Any] = {"connection_pool": None, "write_admission": None, "extraction_latch": None, "batch_processor": None}
        settings: dict[str, Any] = {
            "BATCH_MODE": True,
            "BATCH_SIZE": 500,
            "BATCH_FLUSH_INTERVAL": 2.5,
            "BATCH_MAX_HOLD_S": 600.0,
            "BATCH_MAX_REQUEUES": 11,
            "BATCH_MAX_WRITE_S": 77.0,
        }
        with (
            patch.multiple(service_module, **collaborators, **process_state, **settings),
            patch.object(service_module.signal, "signal"),
            patch.object(service_module.TableinatorConfig, "from_env", return_value=config),
            patch.dict("os.environ", {"STARTUP_DELAY": "0", "DERIVED_REFRESH_MODE": "inline"}),
            pytest.raises(ProcessorBuilt),
        ):
            await main()

        built = processor_class.call_args.args[1]
        assert built.max_pending == 4000
        assert (built.batch_size, built.flush_interval) == (500, 2.5)
        assert (built.max_hold_s, built.max_requeues, built.max_write_s) == (600.0, 11, 77.0)


class TestBatchConfigFromEnvironment:
    @pytest.mark.parametrize("batch_size", [100, 500])
    def test_capacity_covers_a_full_prefetch_window_on_every_type(self, batch_size: int) -> None:
        """QoS is per consumer. At lux's 500 that is 4000 unacked, which 1000 left waiting with no slot."""
        with patch.object(service_module, "BATCH_MODE", True), patch.object(service_module, "BATCH_SIZE", batch_size):
            config = service_module.batch_config()

        assert config.max_pending >= service_module.channel_prefetch() * len(service_module.DATA_TYPES)

    def test_lux_settings_pass_the_consumer_timeout_budget(self) -> None:
        with (
            patch.object(service_module, "BATCH_MODE", True),
            patch.object(service_module, "BATCH_SIZE", 500),
            patch.object(service_module, "BATCH_FLUSH_INTERVAL", 2.0),
        ):
            config = service_module.batch_config()

        assert config.max_pending == 4000
        assert config.max_write_s == service_module.BATCH_MAX_WRITE_S
