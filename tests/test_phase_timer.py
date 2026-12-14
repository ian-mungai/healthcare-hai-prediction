"""The phase timer of the policy E2E: wall seconds, CPU seconds of the process and its children, rows in the order the phases ran."""

from __future__ import annotations

import sys
import time

import pytest

from scripts.infrastructure.phase_timer import PhaseTimer
from scripts.process import run_command
from tests.support import check

BUSY = "import time\nend = time.process_time() + 1.0\nwhile time.process_time() < end:\n    pass\n"


def test_a_waiting_phase_has_wall_seconds_and_almost_no_cpu_and_a_child_phase_counts_the_cpu_of_its_child() -> None:
    timer = PhaseTimer()
    with timer.phase("wait"):
        time.sleep(1.0)
    with timer.phase("child"):
        run_command(sys.executable, ["-c", BUSY], timeout=60)
    wait, child = timer.rows
    check([wait["phase"], child["phase"]] == ["wait", "child"], f"the rows keep the order of the phases: {timer.rows}")
    check(wait["wall_seconds"] >= 1.0 and wait["cpu_seconds"] < 0.5, f"a sleeping phase waits and uses no CPU: {wait}")
    check(child["cpu_seconds"] >= 0.9, f"the CPU of the child process counts in its phase: {child}")
    report = timer.report()
    check(report["total_cpu_seconds"] == round(wait["cpu_seconds"] + child["cpu_seconds"], 2), f"the totals add the rows: {report}")


def test_a_phase_that_raises_still_records_its_row() -> None:
    timer = PhaseTimer()
    with pytest.raises(RuntimeError), timer.phase("fails"):
        raise RuntimeError("stop")
    check([row["phase"] for row in timer.rows] == ["fails"], f"the failed phase has a row: {timer.rows}")
