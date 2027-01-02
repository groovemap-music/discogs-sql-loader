"""How long the oldest PostgreSQL write has been in flight, and a warning once that is too long.

A database that freezes raises nothing: the write only waits. In batch mode that is silent until
`POSTGRES_BATCH_MAX_WRITE_S` cancels it, and in per-message mode nothing ever ends it. The watch
makes the wait visible: `/health` carries the oldest write's age, and a write older than
:data:`WRITE_OVERDUE_S` logs one warning, then one line when it ends.

The age cannot tell a frozen PostgreSQL from a write waiting for a lock on a healthy one (a
derived refresh, for example), so it never changes the health status. `POSTGRES_BATCH_STALL_S` and
the retry threshold still decide that.

Record writes and the terminal marker's short bookkeeping writes are tracked. The stale-row purge and the
derived refresh are not: they run for minutes by design.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import structlog


if TYPE_CHECKING:
    from collections.abc import Iterator


logger = structlog.get_logger(__name__)

# A write in flight this long is reported. A batch normally commits in well under a second.
WRITE_OVERDUE_S = 30.0
CHECK_INTERVAL_S = 2.0


@dataclass(eq=False)
class _Write:
    data_type: str
    started: float = field(default_factory=lambda: time.monotonic())
    reported: bool = False

    def age(self) -> float:
        return time.monotonic() - self.started


class WriteWatch:
    """The PostgreSQL writes in flight."""

    def __init__(self) -> None:
        self._writes: set[_Write] = set()

    @contextlib.contextmanager
    def track(self, data_type: str) -> Iterator[None]:
        """Count the block as one write of `data_type` in flight."""
        write = _Write(data_type)
        self._writes.add(write)
        error_type: str | None = None
        try:
            yield
        except BaseException as error:
            error_type = type(error).__name__
            raise
        finally:
            self._writes.discard(write)
            if write.reported:
                logger.info(
                    "✅ The overdue PostgreSQL write has ended",
                    data_type=data_type,
                    write_age_seconds=round(write.age(), 1),
                    error_type=error_type,
                )

    def oldest_age(self) -> float:
        """Seconds the longest-running write has been in flight, 0 when there is none."""
        # A copy: the health server reads this from another thread.
        return max((write.age() for write in self._writes.copy()), default=0.0)

    def check(self) -> None:
        """Warn about each write that has become overdue, once per write."""
        for write in self._writes.copy():
            age = write.age()
            if age >= WRITE_OVERDUE_S and not write.reported:
                write.reported = True
                logger.warning(
                    "⚠️ A PostgreSQL write is still in flight: the database is frozen, slow, or holding a lock the write waits for",
                    data_type=write.data_type,
                    write_age_seconds=round(age, 1),
                )

    async def run(self) -> None:
        """Check until cancelled."""
        while True:
            await asyncio.sleep(CHECK_INTERVAL_S)
            self.check()


postgres_writes = WriteWatch()
"""The process-wide watch. Both write paths report to it; health reads it."""
