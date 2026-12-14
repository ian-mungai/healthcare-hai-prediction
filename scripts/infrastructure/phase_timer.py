"""Record the wall seconds and the CPU seconds of each phase of an E2E run, so a hosted run shows where its time goes.

CPU seconds are the load-independent figure: the CPU time of this process and of every child process that ended during the phase, so a phase that waits for
Terraform or pytest counts the work of those programs and a phase that only waits on a busy machine counts almost nothing.
"""

from __future__ import annotations

import resource
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any


def cpu_seconds() -> float:
    """CPU seconds so far of this process and of the children that ended."""
    own, children = resource.getrusage(resource.RUSAGE_SELF), resource.getrusage(resource.RUSAGE_CHILDREN)
    return own.ru_utime + own.ru_stime + children.ru_utime + children.ru_stime


class PhaseTimer:
    """Collect one row for each phase, in the order the phases ran."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    @contextmanager
    def phase(self, name: str) -> Iterator[None]:
        """Time the block; a block that raises still records its row."""
        wall, cpu = time.perf_counter(), cpu_seconds()
        try:
            yield
        finally:
            self.rows.append({"phase": name, "wall_seconds": round(time.perf_counter() - wall, 2), "cpu_seconds": round(cpu_seconds() - cpu, 2)})

    def report(self) -> dict[str, Any]:
        """The rows and their sums: ``phases`` is the list of rows, the sums are over the rows."""
        return {
            "phases": list(self.rows),
            "total_wall_seconds": round(sum(row["wall_seconds"] for row in self.rows), 2),
            "total_cpu_seconds": round(sum(row["cpu_seconds"] for row in self.rows), 2),
        }
