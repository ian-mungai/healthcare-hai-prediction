"""A driver for tests/test_task_step.py: runs ``main`` of the step program with Linux startup selected, on the real processes of its probe, and at one point of
the probe either sends this process a stop signal, holds a probe process, or ends this process with KILL.

    probe_cancel.py PROGRAM POINT SIGNAL FOLDER

``POINT`` is ``natural`` (nothing is changed: this host's step is no subreaper, so the step refuses), ``after-fork`` (SIGNAL arrives right after the step has
forked the probe's child), ``first-wait`` (it arrives as the step first waits for the child), ``held-child`` (C waits HOLD_SECONDS before it runs, so the step
refuses at the probe's deadline with C unreaped) or ``step-killed`` (this process ends itself with KILL once G is held by the pipe). The probe's child writes
its process ID into FOLDER/c.pid and its own child into FOLDER/g.pid. When ``main`` returns the driver prints ``status N signals K``
(and ``grandchild held and ended`` for ``natural``, when G existed while the step waited for the re-parenting and had ended by the time ``main``
returns), K being the signals the step sent to any process but this one.

The driver never signals a process but itself, and it refuses every signal the step tries to send: no probe process is killed here, every one ends by itself
(C at once, G when the pipe the step holds is closed, a held C after HOLD_SECONDS), so no process ID that another process may have taken over is signalled.
"""

from __future__ import annotations

import errno
import importlib.util
import os
import signal
import sys
import time
from pathlib import Path
from typing import Any

HOLD_SECONDS = 3.0
HANDSHAKE_SECONDS = 3.0


def exists(pid: int) -> bool:
    try:
        os.getpgid(pid)
    except ProcessLookupError:
        return False
    return True


def main(program: str, point: str, name: str, folder: str) -> int:
    spec = importlib.util.spec_from_file_location("task_step_under_test", program)
    if spec is None or spec.loader is None:
        raise ImportError(program)
    step: Any = importlib.util.module_from_spec(spec)  # the program's own module, whose constants this driver shortens
    spec.loader.exec_module(step)
    step.sys.platform = "linux"
    step.PROBE_SECONDS = 0.5
    step.PROBE_STOP_SECONDS = 0.5
    number = int(getattr(signal, name)) if name != "-" else 0
    real_fork, real_waitpid, real_kill, real_killpg = os.fork, os.waitpid, os.kill, os.killpg  # real_kill: this process's own signals only
    born: list[int] = []  # filled in a probe process only: its own process ID, the first the child's and the second its child's
    signals: list[int] = []
    waited: list[int] = []
    seen: list[bool] = []

    def pid_file(role: str) -> Path:
        return Path(folder) / f"{role}.pid"

    def fork() -> int:
        child = real_fork()
        if child == 0:
            os.setsid()  # a session of its own: the runner of the test stops the driver's session once it ends, and must not hide a process that outlives it
            born.append(os.getpid())
            role = "c" if len(born) == 1 else "g"
            quiet = os.open(os.devnull, os.O_RDWR)
            for descriptor in (0, 1, 2):  # the runner reads the driver's output until every holder of it has ended, so a probe process holds none
                os.dup2(quiet, descriptor)
            pid_file(role).write_text(str(os.getpid()))
            if point == "held-child" and role == "c":
                time.sleep(HOLD_SECONDS)
            return 0
        if point == "after-fork" and not waited:
            real_kill(os.getpid(), number)
        return child

    def waitpid(pid: int, flags: int) -> tuple[int, int]:
        if point == "first-wait" and not waited:
            real_kill(os.getpid(), number)
        waited.append(pid)
        if pid == -1 and point in ("natural", "step-killed") and not seen:
            end = time.monotonic() + HANDSHAKE_SECONDS
            while not pid_file("g").exists() and time.monotonic() < end:
                time.sleep(0.005)
            held = pid_file("g").exists() and exists(int(pid_file("g").read_text()))
            seen.append(held)
            if point == "step-killed":
                if not held:
                    sys.stdout.write("grandchild not held\n")
                    sys.stdout.flush()
                    return real_waitpid(pid, flags)
                real_kill(os.getpid(), signal.SIGKILL)
        return real_waitpid(pid, flags)

    def kill(pid: int, number: int) -> None:
        signals.append(pid)  # recorded and refused: the step must send no signal, and a signal it does send reaches no process
        raise PermissionError(errno.EPERM, "the driver sends no signal for the step")

    def killpg(group: int, number: int) -> None:
        signals.append(group)
        raise PermissionError(errno.EPERM, "the driver sends no signal for the step")

    os.fork, os.waitpid, os.kill, os.killpg = fork, waitpid, kill, killpg
    try:
        status = step.main(["none"])
    finally:
        os.fork, os.waitpid, os.kill, os.killpg = real_fork, real_waitpid, real_kill, real_killpg
    held = ""
    if point == "natural" and seen == [
        True
    ]:  # G was held by the pipe while the step waited; it must end once the step has closed the write end, while this process still lives
        end = time.monotonic() + HANDSHAKE_SECONDS
        while exists(int(pid_file("g").read_text())) and time.monotonic() < end:
            time.sleep(0.005)
        held = " grandchild held" + (" and ended" if not exists(int(pid_file("g").read_text())) else " and still running")
    sys.stdout.write(f"status {status} signals {len(signals)}{held}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:5]))
