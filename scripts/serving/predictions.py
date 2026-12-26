"""A bounded buffer between answered requests and the predictions Iceberg table.

A request reserves room before it does any work, adds its row when it answers and gives the room back when it ends without a row. A full buffer refuses
the reservation, so the service answers 503 with a retry time and drops no answered row while it runs. A flush (the service's background thread, or a case)
sends the pending rows to the sink with a deadline and removes them only when the sink returned, so a failed append is sent again and a successful one is
never sent twice. It logs a failed append after the append ended, so a log destination that blocks holds no other append.

Iceberg commits are atomic, but an append that raised may still have committed when its reply was lost, and its rows are then sent again. The service gives
each row an ``answer_id`` once, every attempt keeps it, and a reader removes repeats by that ID alone. ``request_id`` does not name a row, because the caller
may choose it and use it again.

The buffer is memory only, so answered rows can be lost in two cases. A crash or a kill loses every row that no append took yet, up to the capacity. A stop
sends the pending rows again until its time is over and waits a little longer for an append that still runs (``main.py``). It then loses the rows that no
append took and those of an append that did not end, and the log counts the rows that no append confirmed when the sending ended.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Protocol

LOG = logging.getLogger(__name__)


RETRY_AFTER_SECONDS = 10


class RowRefused(ValueError):
    """A row whose columns differ from the table contract."""


class TableDiffers(RuntimeError):
    """The columns of the table are not the columns of the contract. The text names columns only, so it goes into the log."""


class BufferFull(Exception):
    """No room for another row: the pending rows and the reserved rooms fill the capacity."""


class Sink(Protocol):
    def append(self, rows: Sequence[Mapping[str, Any]], timeout: float) -> None: ...


class PredictionBuffer:
    def __init__(self, sink: Sink, *, columns: Mapping[str, str], capacity: int, batch: int, deadline_seconds: float, clock: Callable[[], float]) -> None:
        if capacity < 1 or batch < 1 or deadline_seconds <= 0:
            raise ValueError("the capacity, the batch and the deadline must be positive")
        self._sink, self._columns = sink, frozenset(columns)
        self.capacity, self.batch, self.deadline_seconds = capacity, batch, deadline_seconds
        self._rows: list[dict[str, Any]] = []
        self._reserved = 0
        self._lock = threading.Lock()
        self._flushing = threading.Lock()

    def reserve(self) -> None:
        """Take room for one row, or raise ``BufferFull``. Every reservation ends in ``add`` or ``release``."""
        with self._lock:
            if len(self._rows) + self._reserved >= self.capacity:
                raise BufferFull
            self._reserved += 1

    def release(self) -> None:
        with self._lock:
            self._reserved -= 1

    def add(self, row: Mapping[str, Any]) -> None:
        """Add the row for a reservation and end that reservation. A row with other columns is refused and the reservation stays."""
        if set(row) != self._columns:
            raise RowRefused("the row has other columns than the predictions contract")
        with self._lock:
            self._rows.append(dict(row))
            self._reserved -= 1

    def pending(self) -> int:
        with self._lock:
            return len(self._rows)

    def flush(self) -> int:
        """``send`` the pending rows and log a failed append. Return the number appended."""
        sent, failure = self.send()
        if failure:
            LOG.warning("prediction append failed (%s); %d rows kept", failure, self.pending())
        return sent

    def send(self, timeout: float | None = None) -> tuple[int, str]:
        """Send the pending rows once, within the buffer's deadline or a shorter ``timeout``, and write no log line. Return the number appended, which is 0
        when nothing was pending, another append runs or the sink failed, and what made the sink fail."""
        if not self._flushing.acquire(blocking=False):
            return 0, ""
        try:
            with self._lock:
                snapshot = list(self._rows)
            if not snapshot:
                return 0, ""
            try:
                self._sink.append(snapshot, self.deadline_seconds if timeout is None else min(timeout, self.deadline_seconds))
            except TableDiffers as error:
                return 0, f"{type(error).__name__}: {error}"
            except Exception as error:
                return 0, type(error).__name__
            with self._lock:
                del self._rows[: len(snapshot)]
            return len(snapshot), ""
        finally:
            self._flushing.release()
