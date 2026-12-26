"""A terminal marker whose purge fails must never hot-loop (gm-discogs-sql-loader-1hjp).

A nack does not spend `x-delivery-limit`, so a marker nacked back onto a queue its consumer
still holds is redelivered at once. The live run that found this logged 2,586 purge failures in
about 20 s for one marker whose `started_at` was `not-a-date`, nothing reached the DLQ, and
`/health` said healthy. A marker that cannot be parsed is now refused to the DLQ; any other
failure stops only that type's consumer before the requeue and resubscribes it after a backoff.
"""

import asyncio
import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from aio_pika.abc import AbstractIncomingMessage

import tableinator.tableinator as service
from tableinator.durable_refresh import DurableSignal
from tableinator.record_persistence import purge_input_defect
from tableinator.tableinator import on_data_message


# The marker the ship-readiness judge published to the labels exchange.
EVIDENCE = {"type": "extraction_complete", "version": "20261201", "started_at": "not-a-date"}
GOOD = {"type": "extraction_complete", "version": "20261201", "started_at": "2026-12-01T00:00:00Z", "record_counts": {"labels": 10}}


def _marker(payload: dict[str, Any]) -> AsyncMock:
    message = AsyncMock(spec=AbstractIncomingMessage)
    message.body = json.dumps(payload).encode()
    return message


class _Broker:
    """One type's queue and its consumer, enough to see whether a nack would hot-loop."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, data_type: str = "labels") -> None:
        self.data_type = data_type
        self.queue = MagicMock()
        self.queue.cancel = AsyncMock()
        self.queue.consume = AsyncMock(return_value="resumed-tag")
        self.channel = MagicMock(is_closed=False, declare_queue=AsyncMock(return_value=self.queue), set_qos=AsyncMock(), close=AsyncMock())
        self.other_queue = MagicMock()
        self.other_queue.cancel = AsyncMock()
        monkeypatch.setattr(service, "consumer_tags", {data_type: "original-tag", "artists": "artists-tag"})
        monkeypatch.setattr(service, "queues", {data_type: self.queue, "artists": self.other_queue})
        monkeypatch.setattr(service, "delivery_channels", {data_type: self.channel})
        monkeypatch.setattr(service, "consumer_cancel_tasks", {})
        monkeypatch.setattr(service, "active_connection", MagicMock())
        monkeypatch.setattr(service, "active_channel", MagicMock())
        monkeypatch.setattr(service, "consumer_cancellation_failed", False)
        monkeypatch.setattr(service, "connection_pool", MagicMock())
        monkeypatch.setattr(service, "batch_processor", None)
        monkeypatch.setattr(service, "extraction_latch", None)
        monkeypatch.setattr(service, "completed_files", {"artists", "labels", "masters", "releases"})
        monkeypatch.setattr(service, "extraction_signalled", set())
        monkeypatch.setattr(service, "derived_relation_refresh_last_refused", None)
        monkeypatch.setattr(service, "CONSUMER_CANCEL_DELAY", 0)

    def nack_only_after_cancel(self, message: AsyncMock) -> None:
        """Fail the test if the marker is requeued while its consumer can still take it back."""

        async def nack(*, requeue: bool) -> None:
            assert requeue
            self.queue.cancel.assert_awaited_with("original-tag", nowait=False, timeout=service.CONSUMER_CANCEL_TIMEOUT)

        message.nack.side_effect = nack


# ── a marker that cannot be parsed is deterministic: refuse it to the DLQ ──────


@pytest.mark.asyncio
@pytest.mark.parametrize("durable", [False, True])
async def test_the_evidence_marker_is_dead_lettered_and_recorded(monkeypatch: pytest.MonkeyPatch, durable: bool) -> None:
    """The judge's exact marker reaches the DLQ once, is recorded, and never runs a purge statement."""
    _Broker(monkeypatch)
    pool = MagicMock()
    monkeypatch.setattr(service, "connection_pool", pool)
    monkeypatch.setattr(service, "durable_refresh_active", durable)
    monkeypatch.setattr(service, "durable_refresh_ready", True)
    recorded = AsyncMock()
    monkeypatch.setattr(service, "record_durable_signal", recorded)
    message = _marker(EVIDENCE)

    await on_data_message(message, "labels")

    message.nack.assert_awaited_once_with(requeue=False)
    message.ack.assert_not_awaited()
    pool.connection.assert_not_called()
    recorded.assert_not_awaited()
    refused = service.derived_relation_refresh_last_refused
    assert refused is not None
    assert refused["data_type"] == "labels"
    assert refused["reason"] == "extraction_complete started_at is not an ISO 8601 timestamp"
    assert service.get_health_data()["derived_relation_refresh_last_refused"] == refused
    # Dead-lettered, not paused: nothing waits to resubscribe.
    assert service.terminal_retry_tasks == {}
    assert service.consumer_tags["labels"] == "original-tag"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        ({"started_at": 20261201}, "extraction_complete started_at is not a string"),
        ({"started_at": "2026-12-01T00:00:00Z", "record_counts": None}, "extraction_complete record_counts is not an object"),
        (
            {"started_at": "2026-12-01T00:00:00Z", "record_counts": {"labels": "many"}},
            "extraction_complete record_counts.labels is not a non-negative integer",
        ),
        (
            {"started_at": "2026-12-01T00:00:00Z", "record_counts": {"labels": -1}},
            "extraction_complete record_counts.labels is not a non-negative integer",
        ),
    ],
)
async def test_every_unparseable_purge_input_is_dead_lettered(monkeypatch: pytest.MonkeyPatch, payload: dict[str, Any], reason: str) -> None:
    _Broker(monkeypatch)
    message = _marker({"type": "extraction_complete", "version": "20261201", **payload})

    await on_data_message(message, "labels")

    message.nack.assert_awaited_once_with(requeue=False)
    assert service.derived_relation_refresh_last_refused is not None
    assert service.derived_relation_refresh_last_refused["reason"] == reason


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"started_at": ""},
        {"started_at": None},
        {"started_at": "2026-12-01T00:00:00"},
        {"started_at": "2026-12-01T00:00:00+02:00", "record_counts": {"labels": 0, "artists": "not this type's"}},
    ],
)
def test_parseable_or_absent_purge_inputs_are_accepted(payload: dict[str, Any]) -> None:
    """A missing started_at already skips the purge on purpose; only a present, bad one is refused."""
    assert purge_input_defect(payload, "labels") is None


# ── any other failure: stop this type's consumer, requeue, resubscribe later ───


@pytest.mark.asyncio
async def test_a_failed_purge_stops_its_consumer_before_requeueing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Before the fix the marker was nacked straight back to a live consumer, with no pause."""
    broker = _Broker(monkeypatch)
    monkeypatch.setattr(service, "purge_stale_rows", AsyncMock(side_effect=ConnectionError("database is down")))
    message = _marker(GOOD)
    broker.nack_only_after_cancel(message)

    await on_data_message(message, "labels")

    message.nack.assert_awaited_once_with(requeue=True)
    message.ack.assert_not_awaited()
    assert "labels" not in service.consumer_tags
    # Only the failing type stops: artists keeps consuming.
    assert service.consumer_tags["artists"] == "artists-tag"
    broker.other_queue.cancel.assert_not_awaited()
    assert service.terminal_retry_pending("labels")
    assert "labels" in service.terminal_retry_tasks
    health = service.get_health_data()
    # One nack is a recoverable blip: the pause is reported, health turns unhealthy at the threshold.
    assert health["status"] != "unhealthy" or service.RETRY_UNHEALTHY_THRESHOLD <= 1
    assert health["terminal_retry"]["labels"]["stage"] == "purge"
    assert health["terminal_retry"]["labels"]["attempts"] == 1
    assert health["terminal_retry"]["labels"]["retry_in_s"] == service.TERMINAL_RETRY_BASE_S
    assert health["terminal_retry"]["labels"]["error_type"] == "ConnectionError"
    # The marker is not dead-lettered: the database may come back.
    assert service.derived_relation_refresh_last_refused is None


@pytest.mark.asyncio
async def test_the_paused_type_resubscribes_after_its_backoff_and_settles(monkeypatch: pytest.MonkeyPatch) -> None:
    broker = _Broker(monkeypatch)
    monkeypatch.setattr(service, "TERMINAL_RETRY_BASE_S", 0.01)
    purge = AsyncMock(side_effect=[ConnectionError("down"), ConnectionError("still down"), None])
    monkeypatch.setattr(service, "purge_stale_rows", purge)

    first = _marker(GOOD)
    broker.nack_only_after_cancel(first)
    await on_data_message(first, "labels")
    resume = service.terminal_retry_tasks["labels"]
    await asyncio.wait_for(resume, timeout=5)
    assert service.consumer_tags["labels"] == "resumed-tag"
    broker.queue.consume.assert_awaited_once()

    # The redelivery fails again: the wait doubles.
    broker.queue.cancel.reset_mock()
    second = _marker(GOOD)

    async def nack_after_resumed_cancel(*, requeue: bool) -> None:
        assert requeue
        broker.queue.cancel.assert_awaited_with("resumed-tag", nowait=False, timeout=service.CONSUMER_CANCEL_TIMEOUT)

    second.nack.side_effect = nack_after_resumed_cancel
    await on_data_message(second, "labels")
    assert service.get_health_data()["terminal_retry"]["labels"]["attempts"] == 2
    assert service.get_health_data()["terminal_retry"]["labels"]["retry_in_s"] == pytest.approx(0.02)
    await asyncio.wait_for(service.terminal_retry_tasks["labels"], timeout=5)
    assert "labels" in service.consumer_tags

    # The database is back: the marker settles and the pause is forgotten.
    third = _marker(GOOD)
    await on_data_message(third, "labels")
    third.ack.assert_awaited_once()
    assert purge.await_count == 3
    assert service.terminal_retry_attempts == {}
    assert service.get_health_data()["terminal_retry"] == {}
    assert "labels" in service.extraction_signalled


@pytest.mark.asyncio
async def test_the_wait_doubles_up_to_its_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "consumer_tags", {})
    monkeypatch.setattr(service, "consumer_cancel_tasks", {})
    monkeypatch.setattr(service, "TERMINAL_RETRY_BASE_S", 5.0)
    monkeypatch.setattr(service, "TERMINAL_RETRY_MAX_S", 300.0)
    waits = []
    for _ in range(9):
        await service.pause_for_terminal_retry("labels", _marker(GOOD), "purge", "OperationalError")
        waits.append(service.terminal_retry_health["labels"]["retry_in_s"])
    assert waits == [5, 10, 20, 40, 80, 160, 300, 300, 300]


@pytest.mark.asyncio
async def test_an_unrecorded_veto_also_pauses_instead_of_hot_looping(monkeypatch: pytest.MonkeyPatch) -> None:
    broker = _Broker(monkeypatch)
    monkeypatch.setattr(service, "purge_veto_reason", AsyncMock(return_value="records were dead-lettered this run"))
    monkeypatch.setattr(service, "persist_purge_veto", AsyncMock(return_value=False))
    message = _marker(GOOD)
    broker.nack_only_after_cancel(message)

    await on_data_message(message, "labels")

    message.nack.assert_awaited_once_with(requeue=True)
    assert service.terminal_retry_health["labels"]["error_type"] == "purge_veto_unrecorded"


@pytest.mark.asyncio
async def test_a_failed_inline_refresh_also_pauses(monkeypatch: pytest.MonkeyPatch) -> None:
    broker = _Broker(monkeypatch)
    monkeypatch.setattr(service, "durable_refresh_active", False)
    monkeypatch.setattr(service, "extraction_latch", MagicMock())
    monkeypatch.setattr(service, "purge_stale_rows", AsyncMock(return_value=None))
    monkeypatch.setattr(service, "record_extraction_signal", AsyncMock(side_effect=ConnectionError("down")))
    message = _marker(GOOD)
    broker.nack_only_after_cancel(message)

    await on_data_message(message, "labels")

    message.nack.assert_awaited_once_with(requeue=True)
    assert service.terminal_retry_health["labels"]["stage"] == "refresh"


@pytest.mark.asyncio
async def test_a_purge_failure_in_durable_mode_pauses_only_its_type(monkeypatch: pytest.MonkeyPatch) -> None:
    broker = _Broker(monkeypatch)
    monkeypatch.setattr(service, "durable_refresh_active", True)
    monkeypatch.setattr(service, "durable_refresh_ready", True)
    monkeypatch.setattr(service, "durable_refresh_paused", False)
    monkeypatch.setattr(service, "purge_stale_rows", AsyncMock(side_effect=ConnectionError("down")))
    recorded = AsyncMock(return_value=DurableSignal("20261201", 1, frozenset({"labels"}), False, False, False))
    monkeypatch.setattr(service, "record_durable_signal", recorded)
    message = _marker(GOOD)
    broker.nack_only_after_cancel(message)

    await on_data_message(message, "labels")

    message.nack.assert_awaited_once_with(requeue=True)
    recorded.assert_not_awaited()
    assert not service.durable_refresh_paused
    assert service.consumer_tags == {"artists": "artists-tag"}


@pytest.mark.asyncio
async def test_an_unconfirmed_cancel_closes_the_types_channel_and_leaves_the_marker_unacked(monkeypatch: pytest.MonkeyPatch) -> None:
    """Closing the channel returns the marker once; a nack on top would race a consumer that may be live."""
    broker = _Broker(monkeypatch)
    broker.queue.cancel.side_effect = TimeoutError
    monkeypatch.setattr(service, "purge_stale_rows", AsyncMock(side_effect=ConnectionError("down")))
    message = _marker(GOOD)

    await on_data_message(message, "labels")

    broker.channel.close.assert_awaited_once()
    message.nack.assert_not_awaited()
    message.ack.assert_not_awaited()
    assert "labels" not in service.consumer_tags
    assert "labels" not in service.delivery_channels
    assert not service.consumer_cancellation_failed
    assert service.terminal_retry_pending("labels")


@pytest.mark.asyncio
async def test_an_unclosable_channel_hands_the_transport_to_recovery(monkeypatch: pytest.MonkeyPatch) -> None:
    broker = _Broker(monkeypatch)
    broker.queue.cancel.side_effect = TimeoutError
    broker.channel.close.side_effect = TimeoutError
    monkeypatch.setattr(service, "purge_stale_rows", AsyncMock(side_effect=ConnectionError("down")))
    message = _marker(GOOD)

    await on_data_message(message, "labels")

    message.nack.assert_not_awaited()
    assert service.consumer_cancellation_failed
    assert service.consumer_tags["labels"] == "original-tag"
    # The resume waits for the transport reset rather than subscribing beside an uncertain consumer.
    assert not await service._resume_terminal_retry_consumer("labels")


# ── no other recovery path undoes the pause early ─────────────────────────────


@pytest.mark.asyncio
async def test_the_parked_marker_recovery_leaves_a_paused_type_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    """The 5-second parked-marker check would otherwise resubscribe it at once and restart the loop."""
    broker = _Broker(monkeypatch)
    monkeypatch.setattr(service, "consumer_tags", {})
    monkeypatch.setattr(service, "delivery_channels", dict.fromkeys(service.DATA_TYPES, broker.channel))
    monkeypatch.setattr(service, "durable_refresh_active", False)
    monkeypatch.setattr(service, "queue_depth", AsyncMock(return_value=1))
    service.terminal_retry_resume_at["labels"] = float("inf")

    await service.recover_parked_markers()

    # Every other type with a queued marker is resubscribed as before.
    assert sorted(service.consumer_tags) == ["artists", "masters", "releases"]
    assert broker.queue.consume.await_count == 3


@pytest.mark.asyncio
async def test_a_paused_type_is_neither_stuck_nor_idle(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "consumer_tags", {})
    monkeypatch.setattr(service, "shutdown_requested", False)
    monkeypatch.setattr(service, "completed_files", {"artists", "masters", "releases"})
    service.terminal_retry_resume_at["labels"] = float("inf")
    assert not await service.check_consumers_unexpectedly_dead()

    monkeypatch.setattr(service, "completed_files", {"artists", "labels", "masters", "releases"})
    service.terminal_retry_tasks["labels"] = MagicMock()
    assert not await service.check_all_consumers_idle()
