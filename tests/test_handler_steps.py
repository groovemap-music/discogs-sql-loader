"""The steps `_process_data_message` delegates to, each exercised on its own.

The handler used to be one 430-line function covered only by driving whole deliveries through
`on_data_message`. Each step now takes its inputs as parameters, so its branches can be pinned
here without a broker or a database (gm-discogs-sql-loader-1d60).
"""

import contextlib
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from aio_pika.abc import AbstractIncomingMessage
from common import DatabaseUnavailableError, DeliveryResult, Settlement

import tableinator.tableinator as service
from tests.hashes import content_hash


if TYPE_CHECKING:
    from collections.abc import AsyncIterator


def _message() -> AsyncMock:
    message = AsyncMock(spec=AbstractIncomingMessage)
    message.body = b"{}"
    message.headers = {"x": 1}
    return message


class _Admission:
    @contextlib.asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        yield


@pytest.fixture
def terminal() -> MagicMock:
    return MagicMock()


@pytest.fixture(autouse=True)
def _isolate(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "batch_processor", None)
    monkeypatch.setattr(service, "completed_files", set())
    monkeypatch.setattr(service, "extraction_signalled", set())
    monkeypatch.setattr(service, "queues", {})
    monkeypatch.setattr(service, "CONSUMER_CANCEL_DELAY", 0)
    monkeypatch.setattr(service, "message_counts", {"labels": 0})
    monkeypatch.setattr(service, "last_message_time", {"labels": 0.0})
    monkeypatch.setattr(service, "derived_relation_refresh_last_refused", None)


# ── _validate_record ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("data", "error_type"),
    [
        ({"sha256": content_hash("abc")}, "missing_id"),
        ({"id": "", "sha256": content_hash("abc")}, "missing_id"),
        ({"id": 7, "sha256": content_hash("abc")}, "invalid_id"),
        ({"id": "7"}, "missing_hash"),
        ({"id": "7", "sha256": ""}, "missing_hash"),
        ({"id": "7", "sha256": 5}, "missing_hash"),
        ({"id": "7", "sha256": content_hash("abc"), "dump_version": 20261201}, "invalid_dump_version"),
        ({"id": "7", "sha256": content_hash("abc"), "dump_version": "2026-12-01"}, "invalid_dump_version"),
        ({"id": "7", "sha256": content_hash("abc"), "dump_version": None}, "invalid_dump_version"),
        ({"id": "7", "sha256": content_hash("abc"), "dump_version": "bench"}, "invalid_dump_version"),
        ({"id": "7", "sha256": content_hash("abc"), "dump_version": "\uff12\uff10\uff12\uff16\uff11\uff12\uff10\uff11"}, "invalid_dump_version"),
        ({"id": "7", "sha256": content_hash("abc"), "dump_version": "\u0662\u0660\u0662\u0666\u0661\u0662\u0660\u0661"}, "invalid_dump_version"),
    ],
)
async def test_validate_record_dead_letters_an_unusable_record(data: dict[str, Any], error_type: str, terminal: MagicMock) -> None:
    message = _message()

    assert await service._validate_record(message, data, "labels", terminal) is False

    message.nack.assert_awaited_once_with(requeue=False)
    message.ack.assert_not_awaited()
    terminal.assert_called_once_with("failed", error_type)


@pytest.mark.asyncio
async def test_validate_record_lets_a_good_record_through_unsettled(terminal: MagicMock) -> None:
    message = _message()

    assert await service._validate_record(message, {"id": "7", "sha256": content_hash("abc")}, "labels", terminal) is True
    assert await service._validate_record(message, {"id": "7", "sha256": content_hash("abc"), "dump_version": "20261201"}, "labels", terminal) is True

    message.nack.assert_not_awaited()
    message.ack.assert_not_awaited()
    terminal.assert_not_called()


# ── _hand_off_to_batch ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("accepted", [True, False])
async def test_hand_off_to_batch_counts_only_accepted_messages(accepted: bool) -> None:
    processor = MagicMock()
    processor.add_message = AsyncMock(return_value=accepted)
    message = _message()

    await service._hand_off_to_batch(processor, message, {"id": "7"}, "labels", MagicMock())

    kwargs = processor.add_message.await_args.kwargs
    assert kwargs["data_type"] == "labels"
    assert kwargs["ack_callback"] == message.ack
    assert kwargs["headers"] == {"x": 1}
    await kwargs["nack_callback"]()
    message.nack.assert_awaited_once_with(requeue=False)
    await kwargs["requeue_callback"]()
    message.nack.assert_awaited_with(requeue=True)
    assert service.message_counts["labels"] == (1 if accepted else 0)
    assert (service.last_message_time["labels"] > 0) is accepted


# ── _prepare_record ─────────────────────────────────────────────────────────────


def test_prepare_record_takes_the_envelope_version_out_of_the_record() -> None:
    data_id, dump_version, data = service._prepare_record(
        {"id": "7", "name": "A", "sha256": content_hash("abc"), "dump_version": "20261201"}, "labels"
    )

    assert data_id == "7"
    assert dump_version == "20261201"
    assert "dump_version" not in data
    assert data["name"] == "A"


# ── _handle_file_complete ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_file_complete_requeues_when_the_flush_is_incomplete(monkeypatch: pytest.MonkeyPatch, terminal: MagicMock) -> None:
    processor = MagicMock(flush_queue=AsyncMock(return_value=False))
    monkeypatch.setattr(service, "batch_processor", processor)
    message = _message()

    await service._handle_file_complete(message, {"type": "file_complete"}, "labels", terminal)

    message.nack.assert_awaited_once_with(requeue=True)
    message.ack.assert_not_awaited()
    terminal.assert_called_once_with("failed", "flush_incomplete")
    assert "labels" not in service.completed_files


@pytest.mark.asyncio
async def test_file_complete_marks_the_type_done_then_acks(monkeypatch: pytest.MonkeyPatch, terminal: MagicMock) -> None:
    processor = MagicMock(flush_queue=AsyncMock(return_value=True))
    monkeypatch.setattr(service, "batch_processor", processor)
    message = _message()

    await service._handle_file_complete(message, {"type": "file_complete", "total_processed": 3}, "labels", terminal)

    message.ack.assert_awaited_once()
    terminal.assert_called_once_with("processed")
    assert "labels" in service.completed_files


# ── _handle_extraction_complete ─────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_extraction_complete_requeues_before_any_purge_when_the_flush_is_incomplete(
    monkeypatch: pytest.MonkeyPatch, terminal: MagicMock
) -> None:
    processor = MagicMock(flush_queue=AsyncMock(return_value=False))
    monkeypatch.setattr(service, "batch_processor", processor)
    purge = AsyncMock()
    monkeypatch.setattr(service, "_purge_for_extraction", purge)
    message = _message()

    await service._handle_extraction_complete(message, {"type": "extraction_complete"}, "labels", terminal)

    message.nack.assert_awaited_once_with(requeue=True)
    purge.assert_not_awaited()
    terminal.assert_called_once_with("failed", "flush_incomplete")


# ── _purge_for_extraction ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_purge_reports_a_failed_purge(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "purge_veto_reason", AsyncMock(return_value=None))
    monkeypatch.setattr(service, "connection_pool", MagicMock())
    monkeypatch.setattr(service, "purge_stale_rows", AsyncMock(side_effect=RuntimeError("boom")))

    outcome = await service._purge_for_extraction({"started_at": "x"}, "labels")

    assert outcome == service._PurgeOutcome(False, "RuntimeError", False)


@pytest.mark.asyncio
async def test_purge_veto_that_cannot_be_recorded_is_a_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "purge_veto_reason", AsyncMock(return_value="dlq"))
    monkeypatch.setattr(service, "persist_purge_veto", AsyncMock(return_value=False))
    start = AsyncMock()
    monkeypatch.setattr(service, "start_seen_list", start)

    outcome = await service._purge_for_extraction({}, "labels")

    assert outcome == service._PurgeOutcome(False, "purge_veto_unrecorded", True)
    start.assert_not_awaited()


@pytest.mark.asyncio
async def test_purge_clean_run_restarts_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "purge_veto_reason", AsyncMock(return_value=None))
    monkeypatch.setattr(service, "connection_pool", MagicMock())
    monkeypatch.setattr(service, "purge_stale_rows", AsyncMock(return_value=None))

    outcome = await service._purge_for_extraction({"started_at": "x", "record_counts": {"labels": 4}}, "labels")

    assert outcome == service._PurgeOutcome(True, None, False)


# ── _commit_durable_signal ──────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_commit_durable_signal_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "write_admission", _Admission())
    durable = MagicMock(signals={"labels"}, closed=())
    monkeypatch.setattr(service, "record_durable_signal", AsyncMock(return_value=durable))

    assert await service._commit_durable_signal({"version": "20261201"}, "labels") is True


@pytest.mark.asyncio
async def test_commit_durable_signal_fails_without_write_admission(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "write_admission", None)
    record = AsyncMock()
    monkeypatch.setattr(service, "record_durable_signal", record)

    assert await service._commit_durable_signal({"version": "20261201"}, "labels") is False
    record.assert_not_awaited()


@pytest.mark.asyncio
async def test_commit_durable_signal_fails_when_the_commit_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "write_admission", _Admission())
    monkeypatch.setattr(service, "record_durable_signal", AsyncMock(side_effect=DatabaseUnavailableError("down")))

    assert await service._commit_durable_signal({"version": "20261201"}, "labels") is False


# ── _refresh_for_extraction ─────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_refresh_is_skipped_when_the_purge_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "durable_refresh_active", True)
    commit = AsyncMock()
    monkeypatch.setattr(service, "_commit_durable_signal", commit)

    outcome = await service._refresh_for_extraction({}, "labels", service._PurgeOutcome(False, "x", False))

    assert outcome == service._RefreshOutcome(True, None, False)
    commit.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("pool", "ready"), [(None, True), (MagicMock(), False)])
async def test_durable_refresh_without_a_schema_is_a_handoff_failure(monkeypatch: pytest.MonkeyPatch, pool: Any, ready: bool) -> None:
    monkeypatch.setattr(service, "durable_refresh_active", True)
    monkeypatch.setattr(service, "durable_refresh_ready", ready)
    monkeypatch.setattr(service, "connection_pool", pool)

    outcome = await service._refresh_for_extraction({}, "labels", service._PurgeOutcome(True, None, False))

    assert outcome == service._RefreshOutcome(False, None, True)


@pytest.mark.asyncio
async def test_durable_commit_failure_is_a_handoff_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "durable_refresh_active", True)
    monkeypatch.setattr(service, "durable_refresh_ready", True)
    monkeypatch.setattr(service, "connection_pool", MagicMock())
    monkeypatch.setattr(service, "_commit_durable_signal", AsyncMock(return_value=False))

    outcome = await service._refresh_for_extraction({}, "labels", service._PurgeOutcome(True, None, False))

    assert outcome == service._RefreshOutcome(False, None, True)


@pytest.mark.asyncio
async def test_no_latch_relation_skips_the_refresh(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "durable_refresh_active", False)
    monkeypatch.setattr(service, "connection_pool", MagicMock())
    monkeypatch.setattr(service, "extraction_latch", None)

    outcome = await service._refresh_for_extraction({}, "labels", service._PurgeOutcome(True, None, False))

    assert outcome == service._RefreshOutcome(True, None, False)


# ── _refresh_inline ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_inline_refresh_refuses_an_unnamed_extraction_but_stays_terminal() -> None:
    ok, error_type = await service._refresh_inline({"type": "extraction_complete"}, "labels", MagicMock(), MagicMock())

    assert (ok, error_type) == (True, None)
    refused = service.derived_relation_refresh_last_refused
    assert refused is not None
    assert refused["reason"] == "extraction_complete named no extraction (no version, no started_at)"


@pytest.mark.asyncio
async def test_inline_refresh_failure_reports_its_error_type(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "write_admission", _Admission())
    monkeypatch.setattr(service, "record_extraction_signal", AsyncMock(side_effect=RuntimeError("boom")))

    ok, error_type = await service._refresh_inline({"version": "20261201"}, "labels", MagicMock(), MagicMock())

    assert (ok, error_type) == (False, "RuntimeError")


# ── _settle_extraction_complete ─────────────────────────────────────────────────

_OK_PURGE = service._PurgeOutcome(True, None, False)
_OK_REFRESH = service._RefreshOutcome(True, None, False)


@pytest.mark.asyncio
async def test_settle_acks_and_marks_the_type_complete(monkeypatch: pytest.MonkeyPatch, terminal: MagicMock) -> None:
    report = AsyncMock()
    monkeypatch.setattr(service, "report_purge_vetoes", report)
    message = _message()

    await service._settle_extraction_complete(message, {"version": "20261201"}, "labels", terminal, _OK_PURGE, _OK_REFRESH)

    message.ack.assert_awaited_once()
    terminal.assert_called_once_with("processed")
    report.assert_awaited_once_with("labels")
    assert {"labels"} == service.completed_files == service.extraction_signalled


@pytest.mark.asyncio
async def test_settle_resets_dlq_nacks_only_after_the_ack_of_a_vetoed_purge(monkeypatch: pytest.MonkeyPatch, terminal: MagicMock) -> None:
    monkeypatch.setattr(service, "report_purge_vetoes", AsyncMock())
    processor = MagicMock()
    monkeypatch.setattr(service, "batch_processor", processor)
    message = _message()
    message.ack.side_effect = lambda: processor.reset_dlq_nacks.assert_not_called()

    await service._settle_extraction_complete(message, {}, "labels", terminal, service._PurgeOutcome(True, None, True), _OK_REFRESH)

    processor.reset_dlq_nacks.assert_called_once_with("labels")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("purge", "refresh", "stage", "error_type", "terminal_error"),
    [
        (service._PurgeOutcome(False, None, False), _OK_REFRESH, "purge", "purge_failed", "purge_failed"),
        (service._PurgeOutcome(False, "RuntimeError", False), _OK_REFRESH, "purge", "RuntimeError", "purge_failed"),
        (_OK_PURGE, service._RefreshOutcome(False, None, False), "refresh", "refresh_failed", "refresh_failed"),
        (_OK_PURGE, service._RefreshOutcome(False, "ValueError", False), "refresh", "ValueError", "refresh_failed"),
    ],
)
async def test_settle_pauses_for_a_backed_off_retry(
    monkeypatch: pytest.MonkeyPatch,
    terminal: MagicMock,
    purge: service._PurgeOutcome,
    refresh: service._RefreshOutcome,
    stage: str,
    error_type: str,
    terminal_error: str,
) -> None:
    pause = AsyncMock()
    monkeypatch.setattr(service, "pause_for_terminal_retry", pause)
    message = _message()

    await service._settle_extraction_complete(message, {}, "labels", terminal, purge, refresh)

    pause.assert_awaited_once_with("labels", message, stage, error_type)
    message.ack.assert_not_awaited()
    terminal.assert_called_once_with("failed", terminal_error)


@pytest.mark.asyncio
@pytest.mark.parametrize("paused", [True, False])
async def test_settle_requeues_a_durable_handoff_only_once_consumers_are_paused(
    monkeypatch: pytest.MonkeyPatch, terminal: MagicMock, paused: bool
) -> None:
    monkeypatch.setattr(service, "pause_durable_consumers", AsyncMock(return_value=paused))
    message = _message()

    await service._settle_extraction_complete(
        message, {"version": "20261201"}, "labels", terminal, _OK_PURGE, service._RefreshOutcome(False, None, True)
    )

    if paused:
        message.nack.assert_awaited_once_with(requeue=True)
        terminal.assert_called_once_with("failed", "refresh_failed")
    else:
        message.nack.assert_not_awaited()
        terminal.assert_called_once_with("failed", "durable_consumer_pause_failed")


# ── _persist_single_record ──────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("settlement", "count"),
    [(Settlement.ACK, 1), (Settlement.REQUEUE, 0), (Settlement.REJECT, 0)],
)
async def test_persist_single_record_counts_only_acked_writes(monkeypatch: pytest.MonkeyPatch, settlement: Settlement, count: int) -> None:
    run = AsyncMock(return_value=DeliveryResult(settlement, "processed", "SomeError"))
    monkeypatch.setattr(service, "run_delivery", run)
    reset = MagicMock()
    monkeypatch.setattr(service.outage_backoff, "reset", reset)

    await service._persist_single_record(_message(), "labels", "7", {"id": "7"}, None, MagicMock())

    assert service.message_counts["labels"] == count
    assert reset.called is (settlement is Settlement.ACK)
    assert run.await_args.kwargs["entity"] == "labels"


@pytest.mark.asyncio
async def test_persist_single_record_without_a_pool_is_an_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "connection_pool", None)
    seen: list[BaseException] = []

    async def run(_message: Any, persist: Any, **_: Any) -> DeliveryResult:
        try:
            await persist()
        except DatabaseUnavailableError as exc:
            seen.append(exc)
        return DeliveryResult(Settlement.REQUEUE, "failed", "DatabaseUnavailableError")

    monkeypatch.setattr(service, "run_delivery", run)

    await service._persist_single_record(_message(), "labels", "7", {"id": "7"}, None, MagicMock())

    assert len(seen) == 1
