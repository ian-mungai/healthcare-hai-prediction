"""A signal probe for the step program: a copy of ``services/hai/task_step.py`` that sends itself a stop signal at one point of the start sequence.

``probe_copy`` returns the program text with three hooks added. They wrap the two calls the supervisor makes to start and to poll its child, so they hold for
any code that starts its child with ``os.posix_spawn`` and polls it with ``os.waitpid(child, os.WNOHANG)``. The point and the signal are the arguments
of the copy: ``probe_copy`` writes the point, the signal number, the folder of the run and the ready file into it as literals:

- ``before_run``: the signal is sent when the program is loaded, before it does anything.
- ``before_spawn``: it is sent just before the child is started.
- ``after_spawn``: the child is started and ready, and its process ID is not yet recorded.
- ``after_registration``: the process ID is recorded and the program polls the ready child for the first time.
- ``fault_while_waiting``: the same moment, but the program fails with an error instead of getting a signal.

The hooks write ``child.pid`` into the folder when the child is started and, when the program ends, ``outlived`` if that process still exists, and
``descendant_outlived`` if the descendant check below finds any process the program started, the child's own children included (the runner of a test stops
every leftover process, so only the program itself can see it). The child tells the hooks that it is ready by creating ``ready`` in its own
working folder. ``probe_copy`` replaces every start and the poll and adds the hooks above the main guard.
"""

from __future__ import annotations

START = "os.posix_spawn("
POLL = "os.waitpid(child, os.WNOHANG)"
GUARD = 'if __name__ == "__main__":'
# The descendant check, for code that runs as the step program. It opens a pipe at once and lets every process started after it inherit the write end. When
# the program ends, ``descendants_left`` closes the program's own write end and waits up to five seconds for the read end to report its end, which comes
# only when no descendant holds the write end. A process that has ended but is not yet reaped holds no descriptor, so it counts as ended. It writes
# ``descendant_outlived`` into the folder when a descendant still runs.
DESCENDANTS = """
import os as descendant_os
import select as descendant_select

descendant_read, descendant_write = descendant_os.pipe()
descendant_os.set_inheritable(descendant_write, True)


def descendants_left(folder: str) -> None:
    descendant_os.close(descendant_write)
    ready, _, _ = descendant_select.select([descendant_read], [], [], 5.0)
    if not ready:
        open(descendant_os.path.join(folder, "descendant_outlived"), "w").close()

"""

HOOKS = """
import atexit as probe_atexit
import time as probe_time
from pathlib import Path as ProbePath

probe_point, probe_number = PROBE_POINT, PROBE_SIGNAL
probe_folder, probe_ready = ProbePath(PROBE_FOLDER), ProbePath(PROBE_READY)
probe_polled = []


def probe_wait_until_ready() -> None:
    end = probe_time.monotonic() + 20
    while not probe_ready.exists() and probe_time.monotonic() < end:
        probe_time.sleep(0.01)


def probe_start(*arguments, **options):
    if probe_point == "before_spawn":
        os.kill(os.getpid(), probe_number)
    pid = probe_spawn_call(*arguments, **options)
    (probe_folder / "child.pid").write_text(str(pid))
    if probe_point == "after_spawn":
        probe_wait_until_ready()
        os.kill(os.getpid(), probe_number)
    return pid


def probe_poll(pid, flags):
    if not probe_polled and probe_point in ("after_registration", "fault_while_waiting"):
        probe_polled.append(pid)
        probe_wait_until_ready()
        if probe_point == "fault_while_waiting":
            raise RuntimeError("the supervisor failed while it waited")
        os.kill(os.getpid(), probe_number)
    return probe_wait_call(pid, flags)


def probe_report() -> None:
    descendants_left(str(probe_folder))
    pid_file = probe_folder / "child.pid"
    if pid_file.exists():
        try:
            os.getpgid(int(pid_file.read_text()))  # a lookup, no signal
            (probe_folder / "outlived").touch()
        except ProcessLookupError:
            pass


probe_atexit.register(probe_report)
if probe_point == "before_run":
    os.kill(os.getpid(), probe_number)

"""


def probe_copy(text: str, point: str, number: int, folder: str, ready: str) -> str:
    """The text of the step program with the hooks, set to send signal ``number`` at ``point`` for the run in ``folder`` (``ready``: the child's ready file).

    It is an error if the program no longer has a start, exactly one poll and exactly one main guard.
    """
    if text.count(START) < 1 or text.count(POLL) != 1 or text.count(GUARD) != 1:
        raise AssertionError(f"the program must start its child with {START!r}, poll it once with {POLL!r} and have one main guard")
    hooks = "probe_spawn_call, probe_wait_call = os.posix_spawn, os.waitpid\n" + DESCENDANTS + HOOKS
    for name, value in (("PROBE_POINT", point), ("PROBE_SIGNAL", number), ("PROBE_FOLDER", folder), ("PROBE_READY", ready)):
        hooks = hooks.replace(name, repr(value))
    return text.replace(START, "probe_start(").replace(POLL, "probe_poll(child, os.WNOHANG)").replace(GUARD, hooks + "\n" + GUARD)
