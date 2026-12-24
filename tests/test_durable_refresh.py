"""Offline safety checks for the durable acknowledgement boundary."""

import json
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aio_pika.abc import AbstractIncomingMessage

import tableinator.durable_refresh as durable
import tableinator.extraction_latch as latches
import tableinator.tableinator as service
from tableinator.durable_refresh import DurableSignal, ordered_version, probe_durable_schema
from tableinator.tableinator import on_data_message


def test_only_source_ordered_dump_versions_advance_generation() -> None:
    assert ordered_version("20260920") == "20260920"
    for value in (None, "", "unknown", "20260230", "2026-09-20", "2026092", "202609200"):
        with pytest.raises(ValueError):
            ordered_version(value)


@pytest.mark.asyncio
async def test_missing_declared_job_relation_fails_the_startup_probe(mock_postgres_connection: AsyncMock, mock_async_pool: Any) -> None:
    cursor = mock_postgres_connection.cursor.return_value
    cursor.fetchall.return_value = []
    logger = MagicMock()
    assert not await probe_durable_schema(mock_async_pool(mock_postgres_connection), logger)
    # One line for the missing entity tables, one for the missing refresh tables.
    assert logger.error.call_count == 2


def _terminal(version: str | None = "20260920") -> AsyncMock:
    message = AsyncMock(spec=AbstractIncomingMessage)
    message.body = json.dumps({"type": "extraction_complete", "version": version, "started_at": "2026-09-20T00:00:00Z"}).encode()
    return message


@pytest.mark.asyncio
async def test_ack_follows_committed_signal_and_never_inline_refreshes() -> None:
    message = _terminal()
    recorded = AsyncMock(return_value=DurableSignal("20260920", 1, frozenset({"artists"}), False, False, False))
    inline = AsyncMock()
    with (
        patch("tableinator.tableinator.durable_refresh_active", True),
        patch("tableinator.tableinator.durable_refresh_ready", True),
        patch("tableinator.tableinator.connection_pool", MagicMock()),
        patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
        patch("tableinator.tableinator.record_durable_signal", new=recorded),
        patch("tableinator.tableinator.refresh_derived_relations", new=inline),
    ):
        await on_data_message(message, "artists")
    recorded.assert_awaited_once()
    message.ack.assert_awaited_once()
    inline.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("ready,raises", [(False, False), (True, True)])
async def test_missing_schema_or_commit_failure_never_acks(ready: bool, raises: bool) -> None:
    message = _terminal()
    recorded = AsyncMock(side_effect=RuntimeError("commit failed")) if raises else AsyncMock()
    with (
        patch("tableinator.tableinator.durable_refresh_active", True),
        patch("tableinator.tableinator.durable_refresh_ready", ready),
        patch("tableinator.tableinator.connection_pool", MagicMock()),
        patch("tableinator.tableinator.purge_stale_rows", new=AsyncMock()),
        patch("tableinator.tableinator.record_durable_signal", new=recorded),
    ):
        await on_data_message(message, "artists")
    message.ack.assert_not_awaited()
    message.nack.assert_awaited_once_with(requeue=True)
    if ready:
        recorded.assert_awaited_once()
    else:
        recorded.assert_not_awaited()


@pytest.mark.asyncio
async def test_versionless_terminal_is_dead_lettered_before_purge_or_schedule() -> None:
    message = _terminal(None)
    purge = AsyncMock()
    recorded = AsyncMock()
    with (
        patch("tableinator.tableinator.durable_refresh_active", True),
        patch("tableinator.tableinator.durable_refresh_ready", True),
        patch("tableinator.tableinator.connection_pool", MagicMock()),
        patch("tableinator.tableinator.purge_stale_rows", new=purge),
        patch("tableinator.tableinator.record_durable_signal", new=recorded),
    ):
        await on_data_message(message, "artists")
    message.ack.assert_not_awaited()
    message.nack.assert_awaited_once_with(requeue=False)
    purge.assert_not_awaited()
    recorded.assert_not_awaited()


def _delivery_channel(queue: MagicMock) -> MagicMock:
    """A per-type delivery channel whose declared queue is ``queue``."""
    return MagicMock(is_closed=False, declare_queue=AsyncMock(return_value=queue), set_qos=AsyncMock())


@pytest.mark.asyncio
async def test_repeated_commit_failure_pauses_broker_before_nack_then_recovers() -> None:
    """Many DB probes consume no additional x-delivery-count; one recovery commits."""
    message = _terminal()
    queue = MagicMock()
    queue.cancel = AsyncMock()
    queue.consume = AsyncMock(return_value="resumed-tag")
    service.consumer_tags = {"artists": "original-tag"}
    service.queues = {"artists": queue}
    service.delivery_channels = {"artists": _delivery_channel(queue)}
    service.active_connection = MagicMock()
    service.active_channel = MagicMock()
    service.durable_refresh_worker_task = MagicMock()  # Already running.
    committed = DurableSignal("20260920", 1, frozenset({"artists"}), False, False, False)
    recorded = AsyncMock(side_effect=[RuntimeError("DB down"), RuntimeError("still down"), RuntimeError("still down"), committed, committed])

    async def nack_after_cancel(*, requeue: bool) -> None:
        assert requeue
        queue.cancel.assert_awaited_once_with("original-tag", nowait=False, timeout=service.CONSUMER_CANCEL_TIMEOUT)

    message.nack.side_effect = nack_after_cancel
    with (
        patch.object(service, "durable_refresh_active", True),
        patch.object(service, "durable_refresh_ready", True),
        patch.object(service, "connection_pool", MagicMock()),
        patch.object(service, "purge_stale_rows", new=AsyncMock()),
        patch.object(service, "record_durable_signal", new=recorded),
        patch.object(service, "probe_durable_schema", new=AsyncMock(return_value=True)),
        patch.object(service, "reconcile_legacy_latches", new=AsyncMock()),
        patch.object(service, "read_refresh_health", new=AsyncMock(return_value={"status": "enabled"})),
    ):
        await on_data_message(message, "artists")
        message.ack.assert_not_awaited()
        message.nack.assert_awaited_once_with(requeue=True)
        assert service.durable_refresh_paused
        assert service.consumer_tags == {}
        assert not await service.attempt_durable_recovery()
        assert not await service.attempt_durable_recovery()
        message.nack.assert_awaited_once()  # Failed DB probes did not reconsume.
        queue.consume.assert_not_awaited()
        assert await service.attempt_durable_recovery()
        queue.consume.assert_awaited_once()
        assert service.consumer_tags == {"artists": "resumed-tag"}
        assert not service.durable_refresh_paused
        replay = _terminal()
        await on_data_message(replay, "artists")
        replay.ack.assert_awaited_once()
        replay.nack.assert_not_awaited()
    assert recorded.await_count == 5  # Failed delivery, two probes, recovery, broker replay.


@pytest.mark.asyncio
async def test_missing_schema_keeps_startup_consumers_closed_until_probe_recovers() -> None:
    queue = MagicMock()
    queue.consume = AsyncMock(return_value="restored-tag")
    service.queues = {"artists": queue}
    service.delivery_channels = {"artists": _delivery_channel(queue)}
    service.active_connection = MagicMock()
    service.active_channel = MagicMock()
    service.durable_refresh_worker_task = MagicMock()
    service.durable_refresh_paused = True
    service.durable_refresh_resume_types = {"artists"}
    probe = AsyncMock(side_effect=[False, True])
    with (
        patch.object(service, "durable_refresh_active", True),
        patch.object(service, "connection_pool", MagicMock()),
        patch.object(service, "probe_durable_schema", new=probe),
        patch.object(service, "reconcile_legacy_latches", new=AsyncMock()),
        patch.object(service, "read_refresh_health", new=AsyncMock(return_value={"status": "enabled"})),
    ):
        assert not await service.attempt_durable_recovery()
        queue.consume.assert_not_awaited()
        assert not service.durable_refresh_ready
        assert await service.attempt_durable_recovery()
    queue.consume.assert_awaited_once()
    assert service.consumer_tags == {"artists": "restored-tag"}


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_queue", [False, True])
async def test_uncertain_cancellation_forces_broker_reset_before_database_recovery(missing_queue: bool) -> None:
    message = _terminal()
    queue = MagicMock()
    queue.cancel = AsyncMock(side_effect=RuntimeError("broker unavailable"))
    service.consumer_tags = {"artists": "original-tag"}
    service.queues = {} if missing_queue else {"artists": queue}
    connection = MagicMock()
    connection.close = AsyncMock(side_effect=[RuntimeError("connection close failed"), None])
    channel = MagicMock()
    channel.close = AsyncMock(side_effect=RuntimeError("channel close failed"))
    service.active_connection = connection
    service.active_channel = channel
    service.durable_refresh_worker_task = MagicMock()
    committed = DurableSignal("20260920", 1, frozenset({"artists"}), False, False, False)
    recorded = AsyncMock(side_effect=[RuntimeError("DB down"), committed, committed, committed])
    reconnect_attempts = 0

    async def reconnect() -> None:
        nonlocal reconnect_attempts
        reconnect_attempts += 1
        if reconnect_attempts == 1:
            return  # A stale tag must not make this a successful recovery.
        service.active_connection = MagicMock()
        service.active_channel = MagicMock()
        service.consumer_tags["artists"] = "resumed-tag"

    with (
        patch.object(service, "durable_refresh_active", True),
        patch.object(service, "durable_refresh_ready", True),
        patch.object(service, "connection_pool", MagicMock()),
        patch.object(service, "purge_stale_rows", new=AsyncMock()),
        patch.object(service, "record_durable_signal", new=recorded),
        patch.object(service, "probe_durable_schema", new=AsyncMock(return_value=True)),
        patch.object(service, "reconcile_legacy_latches", new=AsyncMock()),
        patch.object(service, "read_refresh_health", new=AsyncMock(return_value={"status": "enabled"})),
        patch.object(service, "_recover_consumers", new=AsyncMock(side_effect=reconnect)) as recover,
    ):
        await on_data_message(message, "artists")
        assert service.durable_refresh_broker_reset_pending
        assert service.consumer_tags == {"artists": "original-tag"}
        assert service.durable_refresh_recovery_signals == {("artists", "20260920")}
        assert not await service.attempt_durable_recovery()
        assert service.durable_refresh_paused
        assert service.durable_refresh_recovery_signals == {("artists", "20260920")}
        assert await service.attempt_durable_recovery()
        assert recover.await_count == 2
        assert service.consumer_tags == {"artists": "resumed-tag"}
        assert not service.durable_refresh_recovery_signals
        replay = _terminal()
        await on_data_message(replay, "artists")
        replay.ack.assert_awaited_once()
    message.ack.assert_not_awaited()
    message.nack.assert_not_awaited()
    assert connection.close.await_count == 2
    assert channel.close.await_count == 1
    assert queue.cancel.await_count == (0 if missing_queue else 1)
    assert not service.durable_refresh_paused


@pytest.mark.asyncio
async def test_partial_resubscription_cancel_failure_requires_broker_reset() -> None:
    artists = MagicMock()
    artists.consume = AsyncMock(return_value="artist-first-tag")
    artists.cancel = AsyncMock(side_effect=RuntimeError("cancel outcome unknown"))
    labels = MagicMock()
    labels.consume = AsyncMock(side_effect=RuntimeError("subscribe failed"))
    service.queues = {"artists": artists, "labels": labels}
    service.delivery_channels = {"artists": _delivery_channel(artists), "labels": _delivery_channel(labels)}
    connection = MagicMock()
    connection.close = AsyncMock()
    service.active_connection = connection
    service.active_channel = MagicMock()
    service.durable_refresh_paused = True
    service.durable_refresh_resume_types = {"artists", "labels"}
    service.durable_refresh_recovery_signals = {("artists", "20260920")}
    service.durable_refresh_worker_task = MagicMock()
    committed = DurableSignal("20260920", 1, frozenset({"artists"}), False, False, False)
    recorded = AsyncMock(return_value=committed)

    async def reconnect() -> None:
        service.active_connection = MagicMock()
        service.active_channel = MagicMock()
        service.consumer_tags.update({"artists": "artist-new-tag", "labels": "label-new-tag"})

    with (
        patch.object(service, "durable_refresh_active", True),
        patch.object(service, "connection_pool", MagicMock()),
        patch.object(service, "probe_durable_schema", new=AsyncMock(return_value=True)),
        patch.object(service, "reconcile_legacy_latches", new=AsyncMock()),
        patch.object(service, "read_refresh_health", new=AsyncMock(return_value={"status": "enabled"})),
        patch.object(service, "record_durable_signal", new=recorded),
        patch.object(service, "purge_stale_rows", new=AsyncMock()),
        patch.object(service, "_recover_consumers", new=AsyncMock(side_effect=reconnect)) as recover,
    ):
        assert not await service.attempt_durable_recovery()
        artists.cancel.assert_awaited_once_with("artist-first-tag", nowait=False, timeout=service.CONSUMER_CANCEL_TIMEOUT)
        connection.close.assert_awaited_once()
        assert service.consumer_tags == {}
        assert service.durable_refresh_paused
        assert service.durable_refresh_recovery_signals == {("artists", "20260920")}
        assert not service.durable_refresh_broker_reset_pending
        assert await service.attempt_durable_recovery()
        recover.assert_awaited_once()
        assert service.consumer_tags == {"artists": "artist-new-tag", "labels": "label-new-tag"}
        replay = _terminal()
        await on_data_message(replay, "artists")
        replay.ack.assert_awaited_once()
    assert recorded.await_count == 3  # First probe, recovery probe, broker replay.


class _ScriptedCursor:
    """Answer each statement with the next scripted rows, recording what ran."""

    rowcount = 1

    def __init__(self, answers: list[list[Any]]) -> None:
        self.answers = answers
        self.executed: list[tuple[str, Any]] = []
        self.rows: list[Any] = []

    async def __aenter__(self) -> _ScriptedCursor:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    async def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append((sql, params))
        self.rows = self.answers.pop(0) if self.answers else []

    async def fetchone(self) -> Any:
        return self.rows[0] if self.rows else None

    async def fetchall(self) -> list[Any]:
        return self.rows


def _scripted_pool(cursor: _ScriptedCursor) -> MagicMock:
    conn = MagicMock()
    conn.set_autocommit = AsyncMock()
    conn.cursor = lambda: cursor
    conn.transaction = MagicMock(return_value=AsyncMock())
    conn.__aenter__ = AsyncMock(return_value=conn)
    conn.__aexit__ = AsyncMock(return_value=None)
    pool = MagicMock()
    pool.connection = lambda: conn
    return pool


def _close_call(version: str) -> tuple[str, dict[str, str]]:
    return latches._CLOSE_SUPERSEDED, {"loader": "discogs", "version": version}


def test_the_close_only_reaches_older_open_latches_of_a_stamped_extraction() -> None:
    statement = latches._CLOSE_SUPERSEDED
    assert "older.loader = refreshed.loader" in statement
    assert "refreshed.refreshed_at IS NOT NULL" in statement
    assert "older.refreshed_at IS NULL" in statement
    assert "older.version < refreshed.version" in statement
    assert "older.version ~ '^[0-9]{8}$' AND refreshed.version ~ '^[0-9]{8}$'" in statement


@pytest.mark.asyncio
async def test_the_commit_fence_closes_superseded_latches_after_completing_its_job() -> None:
    job = durable.ClaimedJob("20261201", 2, MagicMock(), 1, 1)
    lease = ("leased", job.token, 1, datetime.now(UTC) + timedelta(minutes=1))
    cursor = _ScriptedCursor([[(2, "20261201")], [lease], [], [], [("20261101",), ("20261001",)]])

    assert await durable._before_commit(cursor, job) == ["20261001", "20261101"]

    assert cursor.executed[-1] == _close_call("20261201")
    assert cursor.executed[-2][0].startswith("UPDATE public.loader_derived_refresh_job SET state = 'completed'")


@pytest.mark.asyncio
async def test_the_worker_logs_what_its_committed_refresh_closed() -> None:
    job = durable.ClaimedJob("20261201", 2, MagicMock(), 1, 1)
    logger = MagicMock()

    async def passes(*_args: Any, before_commit: Any, **_kwargs: Any) -> dict[str, int]:
        await before_commit(MagicMock())
        return {}

    with (
        patch.object(durable, "claim_due_job", new=AsyncMock(return_value=job)),
        patch.object(durable, "_before_commit", new=AsyncMock(return_value=["20261101"])),
        patch.object(durable, "refresh_derived_relations", new=passes),
    ):
        assert await durable.run_worker_once(MagicMock(), logger, "worker")

    logger.info.assert_called_once_with("🧹 Closed superseded extraction latches", version="20261201", closed=["20261101"])


@pytest.mark.asyncio
async def test_startup_closes_behind_the_cursor_extraction() -> None:
    # Cursor insert, cursor lock, no legacy rows, then the close.
    cursor = _ScriptedCursor([[], [(2, "20261201")], [], [("20261101",)]])
    logger = MagicMock()

    assert await durable.reconcile_legacy_latches(_scripted_pool(cursor), {"artists"}, logger) == ["20261101"]

    assert cursor.executed[-1] == _close_call("20261201")
    logger.info.assert_called_once_with("🧹 Closed superseded extraction latches", version="20261201", closed=["20261101"])


@pytest.mark.asyncio
async def test_startup_closes_nothing_without_a_cursor_extraction() -> None:
    cursor = _ScriptedCursor([[], [(0, None)], []])
    logger = MagicMock()

    assert await durable.reconcile_legacy_latches(_scripted_pool(cursor), {"artists"}, logger) == []

    assert latches._CLOSE_SUPERSEDED not in [statement for statement, _ in cursor.executed]
    logger.info.assert_not_called()


@pytest.mark.asyncio
async def test_a_straggler_signal_closes_behind_the_current_extraction() -> None:
    cursor = _ScriptedCursor([[], [(2, "20261201")], [], [(["artists"], None, None)], [("20261101",)]])

    result = await durable.record_durable_signal(_scripted_pool(cursor), "20261101", "artists", {"artists"})

    assert result.superseded and result.closed == ("20261101",)
    assert cursor.executed[-1] == _close_call("20261201")
