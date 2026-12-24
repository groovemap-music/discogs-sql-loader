"""/health must turn unhealthy when a type is stuck in a retry loop, and recover when it settles.

A terminal marker nacked again and again keeps "settling", and a batch retried in-process never
ages past the stall bound, so neither trips POSTGRES_BATCH_STALL_S. The consecutive count does.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

from common.delivery import DeliveryResult, FailureKind, Settlement

import tableinator.tableinator as service
from tableinator.batch_processor import DEFAULT_RETRY_UNHEALTHY_THRESHOLD, PostgreSQLBatchProcessor


if TYPE_CHECKING:
    import pytest


def _health(processor: PostgreSQLBatchProcessor | None) -> dict[str, Any]:
    with (
        patch.object(service, "connection_pool", object()),
        patch.object(service, "consumer_tags", {"artists": "live"}),
        patch.object(service, "batch_processor", processor),
    ):
        return service.get_health_data()


def _retry(processor: PostgreSQLBatchProcessor, data_type: str) -> None:
    observer = processor._observer
    observer._states[data_type] = MagicMock(error=None, record_ids=[])
    observer.retry(key=data_type, kind=FailureKind.TRANSIENT, attempt=1, delay_s=0.0, span=MagicMock())


def test_the_threshold_is_small_and_configurable() -> None:
    assert 1 < DEFAULT_RETRY_UNHEALTHY_THRESHOLD <= 5
    assert service.RETRY_UNHEALTHY_THRESHOLD == DEFAULT_RETRY_UNHEALTHY_THRESHOLD


def test_a_terminal_marker_nacked_past_the_threshold_is_unhealthy_and_recovers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "RETRY_UNHEALTHY_THRESHOLD", 3)
    for attempts in (1, 2):
        monkeypatch.setitem(service.terminal_retry_attempts, "labels", attempts)
        assert _health(None)["status"] == "healthy"

    monkeypatch.setitem(service.terminal_retry_attempts, "labels", 3)
    health = _health(None)
    assert health["status"] == "unhealthy"
    assert health["retry_loops"] == {"labels": {"terminal_marker_nacks": 3, "batch_retries": 0}}

    service.clear_terminal_retry("labels")
    health = _health(None)
    assert health["status"] == "healthy"
    assert health["retry_loops"] == {}


def test_batch_retries_past_the_threshold_are_unhealthy_and_an_ack_recovers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "RETRY_UNHEALTHY_THRESHOLD", 3)
    processor = PostgreSQLBatchProcessor(MagicMock())

    for _ in range(2):
        _retry(processor, "releases")
    assert _health(processor)["status"] == "healthy"

    _retry(processor, "releases")
    health = _health(processor)
    assert health["status"] == "unhealthy"
    assert health["retry_loops"] == {"releases": {"terminal_marker_nacks": 0, "batch_retries": 3}}

    # A settled record of another type does not reset it; an ack of this type does.
    processor._observer._accepted_at["artists"].append(0.0)
    processor._observer.settled(entity="artists", result=DeliveryResult(Settlement.ACK, "written"), duration_s=0.0, span=MagicMock())
    assert _health(processor)["status"] == "unhealthy"
    processor._observer._accepted_at["releases"].append(0.0)
    processor._observer.settled(entity="releases", result=DeliveryResult(Settlement.ACK, "written"), duration_s=0.0, span=MagicMock())
    assert _health(processor)["status"] == "healthy"
    assert _health(processor)["retry_loops"] == {}
