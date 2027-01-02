"""The age of the oldest PostgreSQL write, and the one warning a write that hangs gets."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

import pytest

import tableinator.tableinator as service
from tableinator import write_watch
from tableinator.write_watch import WRITE_OVERDUE_S, WriteWatch


if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture
def clock() -> Iterator[MagicMock]:
    with patch.object(write_watch.time, "monotonic", return_value=1000.0) as monotonic:
        yield monotonic


@pytest.fixture
def log() -> Iterator[MagicMock]:
    with patch.object(write_watch, "logger") as logger:
        yield logger


def test_the_oldest_write_is_the_one_reported(clock: MagicMock) -> None:
    watch = WriteWatch()
    assert watch.oldest_age() == 0.0
    with watch.track("artists"):
        clock.return_value += 5
        with watch.track("labels"):
            clock.return_value += 2
            assert watch.oldest_age() == 7.0
        assert watch.oldest_age() == 7.0
    assert watch.oldest_age() == 0.0


def test_an_overdue_write_warns_once_and_says_when_it_ends(clock: MagicMock, log: MagicMock) -> None:
    watch = WriteWatch()
    with watch.track("masters"):
        clock.return_value += WRITE_OVERDUE_S - 0.1
        watch.check()
        log.warning.assert_not_called()
        clock.return_value += 0.1
        watch.check()
        watch.check()
        assert log.warning.call_count == 1
        assert log.warning.call_args.kwargs == {"data_type": "masters", "write_age_seconds": 30.0}
        clock.return_value += 5
    assert log.info.call_args.kwargs == {"data_type": "masters", "write_age_seconds": 35.0, "error_type": None}


def test_a_write_that_fails_is_released_and_named(clock: MagicMock, log: MagicMock) -> None:
    watch = WriteWatch()

    def fail() -> None:
        with watch.track("artists"):
            clock.return_value += WRITE_OVERDUE_S
            watch.check()
            raise TimeoutError

    with pytest.raises(TimeoutError):
        fail()
    assert watch.oldest_age() == 0.0
    assert log.info.call_args.kwargs["error_type"] == "TimeoutError"


def test_a_quick_write_logs_nothing(log: MagicMock) -> None:
    with WriteWatch().track("artists"):
        pass
    assert log.mock_calls == []


@pytest.mark.asyncio
async def test_the_running_watch_checks_until_cancelled() -> None:
    watch = WriteWatch()
    watch.check = MagicMock(side_effect=[None, KeyError])  # type: ignore[method-assign]
    with patch.object(write_watch, "CHECK_INTERVAL_S", 0), pytest.raises(KeyError):
        await watch.run()
    assert watch.check.call_count == 2


def test_health_shows_the_age_without_changing_the_status(clock: MagicMock) -> None:
    def health() -> dict[str, Any]:
        with patch.object(service, "connection_pool", object()), patch.object(service, "consumer_tags", {"artists": "live"}):
            return service.get_health_data()

    assert health()["postgres_oldest_write_seconds"] == 0.0
    with service.postgres_writes.track("artists"):
        clock.return_value += 45
        assert (health()["postgres_oldest_write_seconds"], health()["status"]) == (45.0, "healthy")
