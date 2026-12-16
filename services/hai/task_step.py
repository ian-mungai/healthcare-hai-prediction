"""The command of a job container whose image has no shell. Every job image holds it at /opt/hai/task_step.py, so it never depends on the code archive.

    <program> [--wipe-first DIR]... TARGET [--owner UID:GID --chown DIR...] [--cwd DIR] [--timeout SECONDS] [--wipe-after DIR]... [-- ARGUMENT...]

In order: empty each --wipe-first folder, give each --chown folder to --owner, change to --cwd, run TARGET with the arguments and, only after it ends
with status 0, empty each --wipe-after folder. TARGET ``none`` runs nothing and TARGET ``stage_fetch`` runs /opt/hai/stage_fetch.py, which downloads the code
archive of the run. An argument ``$NAME`` is the value of that variable (empty when it is not set), as the quoted shell word was. The program starts as
the leader of a session of its own, with ``PROCESS_LAUNCH_SESSION=1``, so every program it starts through scripts/process.py stays in that session (a nested
launch makes a process group of its own inside it). TERM and INT go to the program's process group. After --timeout seconds the group gets TERM, then KILL
after KILL_GRACE_SECONDS, and the status is 124. A group that a forwarded TERM or INT has not ended after KILL_GRACE_SECONDS gets KILL, and the status is
128 plus the number of that signal. A program that a signal ended gives 128 plus the signal number.

On Linux the step is the child subreaper of everything its program starts: every task definition starts it through /opt/hai/subreaper_exec
(services/hai/subreaper_exec.go), which sets that attribute and replaces itself with the step, so a process whose parent ends is re-parented to the step, never
to PID 1, and no process the program starts can leave the step's tree. Before anything else, on every target and before any folder, handler or child, the
step proves the attribute with the kernel (``subreaper_problem``), with every catchable signal blocked until the probe's children are reaped, so a cancellation
takes effect after the probe, never during it; when it is not proved, the step changes nothing, starts nothing and the status is 126. The probe sends no
signal: its grandchild is held by a pipe the step holds and ends by itself when the step closes it, or dies, and a probe child that the step could not reap by
its bound is named in the refusal, as fixed text. When the step ends, for any reason, it stops every child it has
(``stop_children``), pass by pass: it reaps its ended children, reads its children from the kernel, opens a process descriptor on each and sends KILL through
it, so a child re-parented to the step during a pass is killed on the next one. The stop succeeds only when the kernel reports that the step has no child left,
alive or ended (``waitpid`` gives ECHILD), and only when that report comes before the deadline; no listing decides it. The clock is read before each pass, each
wait for a child and each open, the first pass's included, so no wait and no open starts at or past the deadline, and the children still there then are named.
The wait for the program and the stop share one deadline, STOP_SECONDS after KILL is due. The status is 123 (UNCONFIRMED_STATUS), as /opt/hai/deadline_run
reports a group it cannot prove ended, and standard error names each child and each refusal, when that report does not come before the deadline, when a child
cannot be read, opened or killed (even when a retry then reaches it), and when a child was still running after the program ended by itself (a worker left
behind is a failed step, even when the program returned 0). Else the status is the program's.

ECS starts each job container in a PID namespace of its own with an init process as PID 1 (initProcessEnabled, Docker's ``--init``, whose process is
CONTAINER_INIT), and the step is that init's child, or the child of DEADLINE_RUN (the deadline entrypoint of a finite job) when that is the init's child.
The step checks that at its start (``namespace_problem``); when the check fails, the container holds processes the step does not own, and the step says so
on standard error after the program has ended, never before the program's own output, and never for ``sealed_read``, whose first line of standard error is
the reader's check. On macOS, a development path that no job container runs, the stop is ``stop_session``: KILL goes to each live member of the program's
session until a listing shows none, so a process that left the session is outside it. Each program that can start is written out below, so a task
definition can name no other one.

TARGET ``sealed_read`` takes ``-- CHECKER SEALED DIGEST MARKER READER...``, with no ``$NAME`` expansion. It runs the check of ``sealed_check.py`` (next to this
file) and only when that returns 0 starts the reader, which is one of two fixed forms: ``duckdb`` (DUCKDB) or ``python -m scripts.lakehouse.silver_quality``
(PYTHON). Any other reader is refused with status 126, and the message names none of its words. A program that cannot be started gives the status of a
shell: 127 for a missing program, 126 for any other refusal (a program that exists, a script whose interpreter is missing included, where the kernel too
answers ENOENT).

This file is the only code in the images that starts and watches a child (scripts/quality/repo_checks.py ``subprocess-imports`` refuses a start anywhere else in
services/hai). ``run`` blocks TERM and INT while it starts the child and records its process ID, and the child starts with the mask it had before, so a
signal that arrives in that gap is delivered when the ID is recorded and goes to the child's group. The two signals are blocked again for each wait that
can reap the child, and the record is cleared in the same block when the wait reaps it and before the stop starts, so a forwarded signal reaches the group
only while the step holds its unreaped leader, whose ID no other process can then have. SIGPIPE and SIGXFSZ, which Python ignores, are reset in the child.
"""

from __future__ import annotations

import argparse
import contextlib
import importlib.util
import os
import select
import shutil
import signal
import stat
import sys
import time
import types
from typing import NoReturn

TARGETS = ("none", "stage_fetch", "layer", "training", "drift", "serve", "publisher", "sealed_read")
STAGE_FETCH = "/opt/hai/stage_fetch.py"
DUCKDB = "/opt/venv/bin/duckdb"
PYTHON = "/opt/venv/bin/python"
QUALITY_MODULE = "scripts.lakehouse.silver_quality"
SEALED_ARGUMENTS = 4  # the checker, the sealed file, the expected digest and the expected marker come before the reader
FORWARDED = (signal.SIGTERM, signal.SIGINT)
SIGNALS_RESET = (signal.SIGPIPE, signal.SIGXFSZ)  # Python ignores both and an ignored signal stays ignored in the child
KILL_GRACE_SECONDS = 10.0
POLL_SECONDS = 0.1
STOP_SECONDS = 5.0
SESSION_VARIABLE = "PROCESS_LAUNCH_SESSION"  # scripts/process.py: a launch made where this is "1" stays in the caller's session
PROC_ROOT = "/proc"
CONTAINER_INIT = "docker-init"  # the name (comm) of PID 1 in a container started with --init, which ECS initProcessEnabled sets
DEADLINE_RUN = "/opt/hai/deadline_run"  # orchestration/launcher.py DEADLINE_ENTRYPOINT: the program of the step's parent in a finite job's container
MACOS_PID_LIMIT = 99999  # the largest process ID macOS gives (PID_MAX of its kernel); a platform without PROC_ROOT is asked up to it
ENDED_EVENTS = select.POLLIN | select.POLLHUP  # a process descriptor reads ready once its process has ended
PROBE_SECONDS = 2.0
PROBE_POLL_SECONDS = 0.005
PROBE_STOP_SECONDS = 1.0
CLEANUP_REAP = "the children of the probe were not all reaped in time"
UNCONFIRMED_STATUS = 123
TIMEOUT_STATUS = 124
REFUSED_STATUS = 126
MISSING_STATUS = 127


class Refused(Exception):
    """The program of a target is not one this step starts."""


def sealed_check(checker: str, sealed: str, digest: str, marker: str) -> int:
    """Run the check of ``sealed_check.py`` beside this file and return its status."""
    spec = importlib.util.spec_from_file_location("sealed_check", os.path.join(os.path.dirname(os.path.abspath(__file__)), "sealed_check.py"))
    if spec is None or spec.loader is None:
        sys.stderr.write("task_step: sealed_check.py is not beside this program\n")
        return REFUSED_STATUS
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    status: int = module.check(checker, sealed, digest, marker)
    return status


def empty(folder: str) -> None:
    """Delete everything in the folder and keep the folder. The folder is opened without following a link and its contents are deleted relative to it,
    so a link, as the folder or inside it, is deleted or refused, never followed."""
    try:
        descriptor = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as error:
        raise SystemExit(f"task_step: cannot open {folder} as a folder without following a link: {error.strerror}") from error
    try:
        for name in os.listdir(descriptor):
            if stat.S_ISDIR(os.stat(name, dir_fd=descriptor, follow_symlinks=False).st_mode):
                shutil.rmtree(name, dir_fd=descriptor)
            else:
                os.unlink(name, dir_fd=descriptor)
    finally:
        os.close(descriptor)


def start(target: str, arguments: list[str], mask: set[int]) -> int:
    """Start the program of ``target`` as the leader of a session of its own, whose ID (and its process group's) is its process ID, with ``mask`` as its
    signal mask and ``PROCESS_LAUNCH_SESSION=1``, and return its process ID. For ``sealed_read`` the arguments are the reader."""
    environment = {**os.environ, SESSION_VARIABLE: "1"}
    if target == "sealed_read":
        if arguments[:1] == ["duckdb"]:
            return os.posix_spawn(DUCKDB, ["duckdb", *arguments[1:]], environment, setsigmask=mask, setsigdef=SIGNALS_RESET, setsid=True)
        if arguments[:3] == ["python", "-m", QUALITY_MODULE]:
            return os.posix_spawn(PYTHON, ["python", "-m", QUALITY_MODULE, *arguments[3:]], environment, setsigmask=mask, setsigdef=SIGNALS_RESET, setsid=True)
        raise Refused("task_step: not a reader this program starts")
    if target == "stage_fetch":
        return os.posix_spawn(
            sys.executable, [sys.executable, "-I", STAGE_FETCH, *arguments], environment, setsigmask=mask, setsigdef=SIGNALS_RESET, setsid=True
        )
    if target == "layer":
        return os.posix_spawn(
            sys.executable,
            [sys.executable, "-m", "scripts.lakehouse.layer_run", *arguments],
            environment,
            setsigmask=mask,
            setsigdef=SIGNALS_RESET,
            setsid=True,
        )
    if target == "training":
        return os.posix_spawn(
            sys.executable, [sys.executable, "-m", "scripts.training.aws_run", *arguments], environment, setsigmask=mask, setsigdef=SIGNALS_RESET, setsid=True
        )
    if target == "drift":
        return os.posix_spawn(
            sys.executable, [sys.executable, "-m", "monitoring.aws_run", *arguments], environment, setsigmask=mask, setsigdef=SIGNALS_RESET, setsid=True
        )
    if target == "serve":
        return os.posix_spawn(
            sys.executable, [sys.executable, "-m", "scripts.serving.deploy_job", *arguments], environment, setsigmask=mask, setsigdef=SIGNALS_RESET, setsid=True
        )
    return os.posix_spawn(
        sys.executable,
        [sys.executable, "-m", "scripts.acquisition.publisher_run", *arguments],
        environment,
        setsigmask=mask,
        setsigdef=SIGNALS_RESET,
        setsid=True,
    )


def signal_group(group: int, number: int) -> None:
    """Send signal ``number`` to the process group ``group`` of the child. A group with no member left is not an error. A group whose only members have
    ended but are not yet reaped can refuse the signal with a permission error on some systems; the signal then goes to the child alone, if it is still there.
    """
    try:
        os.killpg(group, number)
    except ProcessLookupError:
        return
    except PermissionError:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.kill(group, number)


def session_members(session: int) -> set[int]:
    """The live processes of the session ``session`` on macOS (a test seam), whose process IDs stop at MACOS_PID_LIMIT: every process ID up to that limit is
    asked for its session, which takes about 30 ms. ``getsid`` refuses a zombie there."""
    members: set[int] = set()
    for pid in range(1, MACOS_PID_LIMIT + 1):
        with contextlib.suppress(ProcessLookupError, PermissionError):
            if os.getsid(pid) == session:
                members.add(pid)
    return members


def process_record(pid: int) -> tuple[str, int, int] | None:
    """The state, parent and session of the process ``pid`` from the kernel's process table, or None when it has gone."""
    try:
        with open(os.path.join(PROC_ROOT, str(pid), "stat"), encoding="ascii", errors="replace") as record:
            fields = record.read().rpartition(")")[2].split()
    except (FileNotFoundError, ProcessLookupError):
        return None
    return fields[0], int(fields[1]), int(fields[3])


def namespace_problem() -> str | None:
    """None when this process runs in a PID namespace of its own container: its parent is PID 1, or a DEADLINE_RUN process (by the program the kernel
    records for it) whose parent is PID 1, and PID 1 is CONTAINER_INIT. Else why not."""
    try:
        own = int(os.readlink(os.path.join(PROC_ROOT, "self")))
        record = process_record(own)
        parent = record[1] if record else 0
        wrapper = process_record(parent) if parent > 1 else None
        program = os.readlink(os.path.join(PROC_ROOT, str(parent), "exe")) if wrapper else None
        with open(os.path.join(PROC_ROOT, "1", "comm"), encoding="ascii", errors="replace") as comm:
            init = comm.read().strip()
    except (OSError, ValueError) as error:
        return f"{PROC_ROOT} cannot be read ({error})"
    if own != os.getpid():
        return f"{PROC_ROOT} is not the process table of this process's namespace"
    if parent != 1 and (program != DEADLINE_RUN or wrapper is None or wrapper[1] != 1):
        return f"its parent is PID {parent or 'unknown'}, not PID 1 or a {DEADLINE_RUN} that is the child of PID 1"
    if init != CONTAINER_INIT:
        return f"PID 1 is {init!r}, not the container init {CONTAINER_INIT!r}"
    return None


def subreaper_problem() -> str | None:
    """None when the kernel shows that this process is a child subreaper, else why it is not shown, as fixed text. Run it while the process has no child.

    No file under /proc shows the attribute (the kernel's Documentation/filesystems/proc.rst lists no such field of /proc/<pid>/status) and Python has no
    prctl, so the kernel is asked by its own rule (prctl(2), PR_SET_CHILD_SUBREAPER): a process whose parent ends is re-parented to its nearest living
    ancestor that is a child subreaper, else to the init process of its PID namespace. The step makes a pipe and keeps its write end; the probe starts C, C
    starts G, G closes its copy of the write end and blocks reading the pipe, and C closes its ends and ends at once. The kernel re-parents G before C can be
    reaped, so once C is reaped with status 0, G is a live child of this process only when this process is a subreaper: the next wait for any child gives no
    answer yet (G lives) then and ECHILD otherwise. That answer proves the attribute. Every other answer, a refused start, a failed start of G and any answer
    after PROBE_SECONDS (the clock is read after every wait) count as not shown.

    Then the step closes the write end, whichever way the probe went (``probe_stopped``): G reads end of file and ends, and the step reaps what it has. No
    signal is ever sent and no process group is made: every process of the probe has its life tied to the pipe or ends at once, so a step that is stopped,
    killed or refused at any point leaves none (the kernel closes its write end, and G ends by itself). A child the step could not reap by PROBE_STOP_SECONDS
    is named in the refusal; an ended process that nobody has reaped is not a live process. When this process is PID 1 of its PID namespace, G comes to it by
    the kernel's rule as the namespace's init (kernel/exit.c, find_new_reaper; see pid_namespaces(7)), with or without the attribute, and the probe shows the
    attribute. That is the property the step needs: every process its program starts that loses its parent comes back to the step, which stops and reaps it.

    Every catchable signal is blocked from before the first fork until the last child is reaped or the stop's deadline has passed (PROBE_STOP_SECONDS), so a
    cancellation takes effect after the probe, never during it: it waits and takes effect when the mask is restored. C and G unblock in their own code.
    """
    previous = signal.pthread_sigmask(signal.SIG_BLOCK, signal.valid_signals())
    try:
        return probe_started()
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, previous)


def close_all(*descriptors: int) -> None:
    """Close each descriptor. A close that fails still releases the descriptor on Linux (close(2)), so a failure changes nothing and is not an answer."""
    for descriptor in descriptors:
        with contextlib.suppress(OSError):
            os.close(descriptor)


def probe_started() -> str | None:
    """The probe of ``subreaper_problem``, run with every catchable signal blocked: None when the attribute is shown, else why not. When the probe's
    children cannot all be reaped, the failed step (``probe_stopped``) is named after the reason."""
    end = time.monotonic() + PROBE_SECONDS
    try:
        read_end, write_end = os.pipe()
    except OSError:
        return "the probe of the subreaper attribute could not start"
    try:
        child = os.fork()
    except OSError:
        close_all(read_end, write_end)
        return "the probe of the subreaper attribute could not start"
    if child == 0:
        probe_child(read_end, write_end)
    close_all(read_end)  # only G reads the pipe
    problem: str | None = "the probe of the subreaper attribute was interrupted"
    try:
        problem = probe_answer(child, end)
    finally:
        failed = probe_stopped(write_end)
    if failed:
        return f"{problem or 'the probe of the subreaper attribute did not end in time'}, and the probe could not be stopped ({failed})"
    return problem


def probe_answer(child: int, end: float) -> str | None:
    """None when the probe's child ``child`` ended with status 0 by ``end`` and its own child then came to this process (a live child of it, or one that has
    ended), the wait for it also by ``end``; else why not. The write end of the pipe is still open here, so G is still alive when it comes."""
    status = probe_wait(child, end, "the probe of the subreaper attribute could not be read")
    if isinstance(status, str):
        return status
    if os.waitstatus_to_exitcode(status):
        return "the probe of the subreaper attribute could not start"
    try:
        os.waitpid(-1, os.WNOHANG)
    except ChildProcessError:
        return "the step is not a child subreaper; a task starts it through /opt/hai/subreaper_exec"
    except OSError:
        return "the probe of the subreaper attribute could not be read"
    if time.monotonic() >= end:
        return "the probe of the subreaper attribute did not end in time"
    return None


def probe_child(read_end: int, write_end: int) -> NoReturn:
    """C of the probe: no signal blocked, then G, then it closes its pipe ends and ends at once. The status is 1 when any step fails."""
    code = 1
    try:
        signal.pthread_sigmask(signal.SIG_SETMASK, ())
        if os.fork() == 0:
            probe_held(read_end, write_end)
        os.close(read_end)
        os.close(write_end)
        code = 0
    finally:
        os._exit(code)


def probe_held(read_end: int, write_end: int) -> NoReturn:
    """G of the probe: it closes its copy of the write end and blocks reading the pipe, so it lives exactly while some process holds the write end open, the
    step's. It ends at once on end of file or on any other result of the read, or when closing its copy fails (it must never wait on a pipe it holds open)."""
    try:
        os.close(write_end)
        os.read(read_end, 1)
    finally:
        os._exit(0)


def probe_wait(pid: int, end: float, gone: str) -> int | str:
    """The wait status of the child ``pid`` names once it has ended, or why there is none by ``end``, as fixed text: ``gone`` when the process has no such
    child. The clock is read after every wait, so an answer that comes at or after ``end`` is refused."""
    while True:
        try:
            done, status = os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            return gone
        except OSError:
            return "the probe of the subreaper attribute could not be read"
        if time.monotonic() >= end:
            return "the probe of the subreaper attribute did not end in time"
        if done:
            return status
        time.sleep(min(PROBE_POLL_SECONDS, max(0.0, end - time.monotonic())))


def probe_stopped(write_end: int) -> str | None:
    """End the probe without a signal: close the step's write end of the pipe, so G reads end of file and ends, then reap every child of this process until
    the kernel reports none left, by PROBE_STOP_SECONDS. Returns None when that worked, else the failed step as fixed text, which names no value. G is the
    step's child only when the step is a subreaper; otherwise it is not the step's to reap, and it ends by itself."""
    close_all(write_end)
    end = time.monotonic() + PROBE_STOP_SECONDS
    try:
        while time.monotonic() < end:
            if not os.waitpid(-1, os.WNOHANG)[0]:
                time.sleep(PROBE_POLL_SECONDS)
    except ChildProcessError:
        return None
    except OSError:
        pass
    return CLEANUP_REAP


def send(pid: int, descriptor: int, number: int, refusals: list[str]) -> None:
    """Send signal ``number`` to a process, through its descriptor on Linux; a refusal is recorded and the stop goes on."""
    try:
        if sys.platform == "linux":
            signal.pidfd_send_signal(descriptor, number)
        else:
            os.kill(pid, number)
    except ProcessLookupError:
        return
    except OSError as error:
        refusals.append(f"{signal.Signals(number).name.removeprefix('SIG')} of PID {pid} was refused: {error.strerror or error}")


def reap(end: float) -> None:
    """Reap every ended child of this process, reading the clock before each wait, so no wait starts at or past ``end``. Raises ``ChildProcessError`` when
    it has no child left, alive or ended."""
    while time.monotonic() < end and os.waitpid(-1, os.WNOHANG)[0]:
        pass


def own_children() -> list[int]:
    """The children of this process, alive or ended and not yet reaped, as the kernel lists them for each of its threads. Raises ``OSError`` when they
    cannot be read or the process table is not this process's own."""
    if os.readlink(os.path.join(PROC_ROOT, "self")) != str(os.getpid()):
        raise OSError(f"{PROC_ROOT} is not the process table of this process's namespace")
    tasks = os.path.join(PROC_ROOT, "self", "task")
    children: set[int] = set()
    for task in os.listdir(tasks):
        with open(os.path.join(tasks, task, "children"), encoding="ascii") as listing:
            children.update(int(word) for word in listing.read().split())
    return sorted(children)


def kill(children: list[int], end: float, refusals: list[str]) -> None:
    """Send KILL to each child through a process descriptor opened on it, then wait up to POLL_SECONDS, and never past ``end``, for each to end. The clock
    is read before each open, and no open starts at or past ``end``."""
    if sys.platform != "linux":
        raise OSError("process descriptors are a Linux interface")
    descriptors: list[int] = []
    try:
        for pid in children:
            if time.monotonic() >= end:
                break
            try:
                descriptor = os.pidfd_open(pid)
            except ProcessLookupError:
                continue
            except OSError as error:
                refusals.append(f"the open of PID {pid} was refused: {error.strerror or error}")
                continue
            descriptors.append(descriptor)
            send(pid, descriptor, signal.SIGKILL, refusals)
        watch = select.poll()
        for descriptor in descriptors:
            watch.register(descriptor, select.POLLIN)
        waiting, limit = set(descriptors), min(time.monotonic() + POLL_SECONDS, end)
        if not waiting:
            time.sleep(max(0.0, limit - time.monotonic()))
        while waiting and (left := limit - time.monotonic()) > 0:
            for descriptor, events in watch.poll(left * 1000):
                if events & ENDED_EVENTS:
                    waiting.discard(descriptor)
                    watch.unregister(descriptor)
    finally:
        for descriptor in descriptors:
            os.close(descriptor)


def stop_children(end: float, program_ended: bool = False) -> str | None:
    """Kill every child of this process, which is the subreaper of its program's processes, and reap them, pass by pass, by ``end``.

    Each pass reaps the ended children, reads the children the kernel lists and kills each (``kill``); the clock is read before every pass and, inside a
    pass, before each wait and each open, the first pass's included. The stop succeeds only when ``waitpid`` reports that no child is left (ECHILD) before
    ``end``. Returns None then, when nothing was refused; else why it failed: the children still there at the deadline, a report that came after it, each
    refused read, open or KILL and, when ``program_ended``, each child that was running after the program had ended."""
    found: list[int] = []
    refusals: list[str] = []
    while True:
        try:
            reap(end)
        except ChildProcessError:
            late = time.monotonic() >= end
            return failure([], found if program_ended else [], refusals, late)
        if time.monotonic() >= end:
            return failure(remaining(refusals), found if program_ended else [], refusals, late=True)
        try:
            children = own_children()
        except OSError as error:
            refusals.append(f"the children of the step could not be read: {error.strerror or error}")
            children = []
        found += [pid for pid in children if pid not in found]
        kill(children, end, refusals)


def remaining(refusals: list[str]) -> list[int]:
    """The children of this process at the deadline, or none when they cannot be read (the refusal is recorded)."""
    try:
        return own_children()
    except OSError as error:
        refusals.append(f"the children of the step could not be read: {error.strerror or error}")
        return []


def stop_session(session: int, end: float | None = None, program_ended: bool = False) -> str | None:
    """The stop of the development path on macOS: KILL to each live member of ``session`` until a listing, read before ``end``, shows none. A process that
    left the session is outside it. Returns None when that listing came and nothing was refused, else why the stop failed, as ``stop_children`` does."""
    end = time.monotonic() + STOP_SECONDS if end is None else end
    found: list[int] = []
    refusals: list[str] = []
    first = True
    while True:
        members = sorted(session_members(session))
        expired = time.monotonic() >= end
        if not members:
            return failure([], found if program_ended else [], refusals, expired)
        if expired and not first:
            return failure(members, found if program_ended else [], refusals, late=True)
        first = False
        found += [pid for pid in members if pid not in found]
        for pid in members:
            send(pid, -1, signal.SIGKILL, refusals)
        time.sleep(POLL_SECONDS)


def failure(survivors: list[int], left: list[int], refusals: list[str], late: bool = False) -> str | None:
    """Why a stop failed, or None when it did not: each process still there at the deadline, each process left after the program, a deadline that came
    before the stop could confirm that nothing was left (``late``), each refusal with its count."""
    problems = [
        *([f"the processes {survivors} of the step were still there at the deadline"] if survivors else []),
        *([f"the processes {sorted(set(left))} were still running after the program ended"] if left else []),
        *(["the deadline came before the stop could confirm that the step had no child left"] if late else []),
    ]
    counts = {refusal: refusals.count(refusal) for refusal in refusals}
    problems += [refusal if count == 1 else refusal.replace(" was refused:", f" was refused {count} times:") for refusal, count in counts.items()]
    return "; ".join(problems) or None


def run(target: str, arguments: list[str], seconds: float | None) -> int:
    """Run the program of ``target`` to its end or its time limit and return the status a shell would give.

    On Linux ``main`` has proved that the step is the subreaper of its program's processes before it calls this. For ``sealed_read`` the check runs
    first, and a failed check ends the step with its status before any reader starts. TERM and INT are blocked from before the
    start until the child's process ID is recorded, so a signal that arrives in that gap waits and is forwarded when the block ends. The child starts with
    the mask this program had, so it is not left with the two signals blocked. Signals go to the child's process group. The first forwarded TERM or INT, or
    the time limit, arms KILL after KILL_GRACE_SECONDS. Whatever ends this function, the step stops its children before the deadline: each gets KILL and the
    function waits until the kernel reports none left (``stop_children``; ``stop_session`` on macOS). On Linux, a stop that starts at or past the deadline
    opens and signals nothing and names the children it still has; that, a stop that is not confirmed, or a process still running after the program ended by
    itself, is named on standard error and gives UNCONFIRMED_STATUS. When the step does not own its container (``namespace_problem``), that is named on
    standard error after the stop, never before the program's own output and never for ``sealed_read``.
    """
    linux = sys.platform == "linux"
    outside = namespace_problem() if linux else None
    if target == "sealed_read":
        checker, sealed, digest, marker, *arguments = arguments
        checked = sealed_check(checker, sealed, digest, marker)
        if checked:
            return checked
    running: list[int] = []
    stops: list[int] = []

    def forward(number: int, frame: types.FrameType | None) -> None:
        stops.append(number)
        for pid in running:
            signal_group(pid, number)

    original = signal.pthread_sigmask(signal.SIG_BLOCK, FORWARDED)
    try:
        for number in FORWARDED:
            signal.signal(number, forward)
        try:
            child = start(target, arguments, original)
        except Refused as refusal:
            sys.stderr.write(f"{refusal}\n")
            return REFUSED_STATUS
        except OSError as failure:
            sys.stderr.write(f"{failure.filename}: {failure.strerror}\n")
            return MISSING_STATUS if isinstance(failure, FileNotFoundError) and not os.path.exists(failure.filename or "") else REFUSED_STATUS
        running.append(child)
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, original)
    status: int | None = None
    end: float | None = None
    expired = False
    try:
        limit = None if seconds is None else time.monotonic() + seconds
        while True:
            held = signal.pthread_sigmask(signal.SIG_BLOCK, FORWARDED)
            try:
                done, waited = os.waitpid(child, os.WNOHANG)
                if done:
                    running.clear()
            finally:
                signal.pthread_sigmask(signal.SIG_SETMASK, held)
            if done:
                status = waited
                break
            now = time.monotonic()
            if limit is not None and not expired and now >= limit:
                signal_group(child, signal.SIGTERM)
                expired = True
            if (stops or expired) and end is None:
                end = now + KILL_GRACE_SECONDS + STOP_SECONDS
            if end is not None and now >= end - STOP_SECONDS:
                break
            time.sleep(POLL_SECONDS)
    finally:
        reaped = status is not None
        running.clear()
        deadline = time.monotonic() + STOP_SECONDS if end is None else max(end, time.monotonic())
        program_ended = reaped and not stops and not expired
        problem = stop_children(deadline, program_ended=program_ended) if linux else stop_session(child, deadline, program_ended=program_ended)
        if outside is not None and target != "sealed_read":
            sys.stderr.write(f"task_step: {outside}; the stop reached the step's own descendants only, not the rest of the container\n")
        if problem is not None:
            sys.stderr.write(f"task_step: {problem}\n")
        elif not reaped:
            with contextlib.suppress(ChildProcessError):
                _, status = os.waitpid(child, 0)
    if problem is not None:
        return UNCONFIRMED_STATUS
    if expired:
        return TIMEOUT_STATUS
    if not reaped:
        return 128 + stops[0]
    if status is None:
        return UNCONFIRMED_STATUS
    code = os.waitstatus_to_exitcode(status)
    return code if code >= 0 else 128 - code


def main(argv: list[str]) -> int:
    """Run the step with the command line ``argv`` and return its status. On Linux the probe of the subreaper attribute comes first, before the command
    line is read and before any folder, handler or child: when it fails the step changes nothing and the status is REFUSED_STATUS, for every target."""
    if sys.platform == "linux" and (unproved := subreaper_problem()) is not None:
        sys.stderr.write(f"task_step: {unproved}, so it starts nothing\n")
        return REFUSED_STATUS
    parser = argparse.ArgumentParser(prog="task_step")
    parser.add_argument("target", choices=TARGETS)
    parser.add_argument("--wipe-first", action="append", default=[])
    parser.add_argument("--owner")
    parser.add_argument("--chown", action="append", default=[])
    parser.add_argument("--cwd")
    parser.add_argument("--timeout", type=float)
    parser.add_argument("--wipe-after", action="append", default=[])
    split = argv.index("--") if "--" in argv else len(argv)
    options = parser.parse_args(argv[:split])
    words = argv[split + 1 :]
    if options.target == "sealed_read":
        if len(words) < SEALED_ARGUMENTS:
            parser.error("sealed_read takes -- CHECKER SEALED DIGEST MARKER READER...")
        arguments = words
    else:
        arguments = [os.environ.get(word[1:], "") if word.startswith("$") else word for word in words]
    for folder in options.wipe_first:
        empty(folder)
    if options.chown:
        user, group = (int(part) for part in options.owner.split(":"))
        for folder in options.chown:
            os.chown(folder, user, group)
    if options.cwd:
        os.chdir(options.cwd)
    status = 0 if options.target == "none" else run(options.target, arguments, options.timeout)
    if status == 0:
        for folder in options.wipe_after:
            empty(folder)
    return status


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
