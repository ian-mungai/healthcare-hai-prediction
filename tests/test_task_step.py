"""``services/hai/task_step.py`` is what a job container runs where its image has no shell, so it must do what the shell command did.

The shell commands handed folders to the job user, changed folder, expanded run variables, limited a phase's time and emptied the scratch folders: before a
job, and after its last phase only when that phase succeeded. Every case runs the real program with ``python -I`` as the container does, on temporary folders.
The job module is a stand-in package in the working folder. The AWS task, the images and the job user 10001 are not exercised here.
"""

from __future__ import annotations

import ast
import contextlib
import errno
import fcntl
import hashlib
import importlib.util
import json
import os
import resource
import select
import shutil
import signal
import sys
import time
import warnings
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, NoReturn

import pytest

from scripts.lakehouse import provenance
from scripts.process import SESSION_VARIABLE, CompletedProcess, run_command
from tests import support
from tests.stage_fetch_support import archive, bucket, environment, silent_endpoint
from tests.start_probe import DESCENDANTS, probe_copy
from tests.support import check, run_step, subreaper_exec_folder
from tests.test_sealed_reader_check import prepare

ROOT = Path(__file__).resolve().parents[1]
PROGRAM = ROOT / "services" / "hai" / "task_step.py"
PROVENANCE = ROOT / "scripts" / "lakehouse" / "provenance.py"
DEADLINE_RUN_REFERENCE = ROOT / "services" / "hai" / "deadline_run.py"


def exists(pid: int) -> bool:
    """Whether a process with this ID exists. It signals nothing, so no process that has taken over the ID can receive anything: a test never signals a
    process ID it only read from a file (an ID is owned only while its process is an unreaped child), and the processes a test starts end by themselves."""
    try:
        os.getpgid(pid)
    except ProcessLookupError:
        return False
    return True


# The stand-in job module: it writes down how it was started, then does what the file mode in its folder says. A sleeping mode ends by itself after 40 seconds.
STAND_IN = """
import json, os, signal, sys, time
from pathlib import Path
Path("started.json").write_text(json.dumps({"arguments": sys.argv[1:], "cwd": os.getcwd()}))
mode = Path("mode").read_text()
if mode.startswith("grandchild"):
    kind, mode = mode.split(":", 1)
    plain = "signal.signal(signal.SIGTERM, lambda number, frame: (pathlib.Path('grandchild_term').touch(), sys.exit(0)))\\n"
    stubborn = "signal.signal(signal.SIGTERM, signal.SIG_IGN); signal.signal(signal.SIGINT, signal.SIG_IGN)\\n"
    ready = "pathlib.Path('grandchild_ready').touch(); time.sleep(60)\\n"
    source = "import pathlib, signal, sys, time\\n" + (stubborn if kind == "grandchild stubborn" else plain) + ready
    os.posix_spawn(sys.executable, [sys.executable, "-c", source], os.environ)
    end = time.monotonic() + 20
    while not Path("grandchild_ready").exists() and time.monotonic() < end:
        time.sleep(0.01)
if mode.startswith("stubborn stop "):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    os.kill(os.getppid(), getattr(signal, mode.split()[-1]))
    time.sleep(40)
    Path("ran_to_its_end").touch()
if mode == "launch worker":
    from scripts.process import run_command
    worker = "import os, signal, sys, time; signal.alarm(20); open(sys.argv[1], 'w').write(str(os.getpid())); time.sleep(40)"
    run_command(sys.executable, ["-c", worker, str(Path("worker.pid").resolve())], timeout=60)
if mode == "killed":
    os.kill(os.getpid(), signal.SIGKILL)
if mode == "stop the step":
    signal.signal(signal.SIGTERM, lambda number, frame: sys.exit(7))
    os.kill(os.getppid(), signal.SIGTERM)
    time.sleep(40)
if mode == "ignore term":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
if mode.startswith("hold"):
    if mode == "hold handled":
        signal.signal(signal.SIGTERM, lambda number, frame: sys.exit(7))
        signal.signal(signal.SIGINT, lambda number, frame: sys.exit(7))
    Path("ready").touch()
    time.sleep(4)
    sys.exit(99)
if mode in ("sleep", "ignore term"):
    time.sleep(40)
    Path("ran_to_its_end").touch()


def forked(body):
    pid = os.fork()
    if pid == 0:
        try:
            body()
        finally:
            os._exit(0)
    return pid


def wait_for(*names):
    end = time.monotonic() + 20
    while not all(Path(name).exists() for name in names) and time.monotonic() < end:
        time.sleep(0.01)


def mark(name):
    Path(name + ".part").write_text(str(os.getpid()))
    os.rename(name + ".part", name)


def mark_and_sleep(name):
    mark(name)
    time.sleep(40)


if mode == "chain":
    forked(lambda: (forked(lambda: (forked(lambda: mark_and_sleep("c.pid")), wait_for("c.pid"))), mark_and_sleep("a.pid")))
    wait_for("a.pid", "c.pid")
if mode == "daemon":
    forked(lambda: (os.setsid(), forked(lambda: mark_and_sleep("e.pid")), wait_for("e.pid")))
    wait_for("e.pid")
if mode == "zombie":
    forked(lambda: (forked(lambda: mark("z.pid")), wait_for("z.pid"), mark_and_sleep("w.pid")))
    wait_for("w.pid")
sys.exit(int(mode) if mode.isdigit() else 0)
"""


def code_folder(folder: Path) -> Path:
    package = folder / "code" / "scripts" / "lakehouse"
    package.mkdir(parents=True)
    (package / "layer_run.py").write_text(STAND_IN)
    return folder / "code"


def scratch(folder: Path) -> Path:
    """A scratch folder as a job leaves one, with a link to a file outside it that no deletion may follow."""
    root = folder / "scratch"
    (root / "nested" / "deeper").mkdir(parents=True)
    (root / "nested" / "deeper" / "file").write_text("left")
    (root / ".hidden").write_text("left")
    outside = folder / "outside"
    outside.mkdir()
    (outside / "kept").write_text("kept")
    (root / "link").symlink_to(outside)
    return root


def step(arguments: list[str], code: Path | None = None, mode: str = "0", environment: dict[str, str] | None = None) -> CompletedProcess[str]:
    """Run the program once. ``code`` is the stand-in checkout; it gets the mode its job module follows. Run variables stay unset unless a case sets them."""
    if code is not None:
        (code / "mode").write_text(mode)
    env = {**{name: value for name, value in os.environ.items() if name not in ("RUN_ID", "CODE_SHA256")}, **(environment or {})}
    return run_step(["-I", str(PROGRAM), *arguments], env=env, timeout=90)


def test_the_first_step_empties_the_scratch_folders_and_hands_them_over(tmp_path: Path) -> None:
    root = scratch(tmp_path)
    group = next((group for group in os.getgroups() if group != root.stat().st_gid), root.stat().st_gid)
    result = step(["none", "--wipe-first", str(root), "--owner", f"{os.getuid()}:{group}", "--chown", str(root)])
    check(result.returncode == 0, result.stderr)
    check(root.is_dir() and list(root.iterdir()) == [], f"the folder must stay and be empty: {list(root.iterdir())}")
    check((tmp_path / "outside" / "kept").read_text() == "kept", "a link out of the folder was followed")
    check(root.stat().st_gid == group, "the folder was not handed over")


def test_a_phase_runs_in_its_folder_with_its_run_variables(tmp_path: Path) -> None:
    code = code_folder(tmp_path)
    arguments = ["layer", "--cwd", str(code), "--", "build", "--run", "$RUN_ID", "--empty", "$CODE_SHA256", "a$b"]
    result = step(arguments, code, environment={"RUN_ID": "run 1; echo no"})
    check(result.returncode == 0, result.stderr)
    started = json.loads((code / "started.json").read_text())
    check(started["arguments"] == ["build", "--run", "run 1; echo no", "--empty", "", "a$b"], f"arguments: {started['arguments']}")
    check(Path(started["cwd"]).resolve() == code.resolve(), f"folder: {started['cwd']}")


def test_the_cleanup_follows_only_a_successful_phase(tmp_path: Path) -> None:
    code = code_folder(tmp_path)
    root = scratch(tmp_path)
    for mode, status in (("3", 3), ("killed", 137), ("0", 0)):
        result = step(["layer", "--cwd", str(code), "--wipe-after", str(root), "--", "upload"], code, mode)
        check(result.returncode == status, f"{mode}: {result.returncode} {result.stderr}")
        check(bool(list(root.iterdir())) == (status != 0), f"{mode}: a failed phase keeps its files and a successful one leaves none")


def test_a_stop_reaches_the_phase_and_keeps_its_files(tmp_path: Path) -> None:
    code = code_folder(tmp_path)
    root = scratch(tmp_path)
    result = step(["layer", "--cwd", str(code), "--wipe-after", str(root)], code, "stop the step")
    check(result.returncode == 7, f"the stop must reach the phase and give its status: {result.returncode} {result.stderr}")
    check(bool(list(root.iterdir())), "a stopped phase keeps its files")


def test_a_phase_over_its_time_ends_with_status_124(tmp_path: Path) -> None:
    code = code_folder(tmp_path)
    root = scratch(tmp_path)
    for mode in ("sleep", "ignore term"):
        result = step(["layer", "--cwd", str(code), "--timeout", "2", "--wipe-after", str(root)], code, mode)
        check(result.returncode == 124, f"{mode}: {result.returncode} {result.stderr}")
        check(not (code / "ran_to_its_end").exists(), f"{mode}: the phase was not stopped")
        check(bool(list(root.iterdir())), f"{mode}: a phase that timed out keeps its files")


def test_a_missing_folder_or_an_unknown_program_stops_the_step(tmp_path: Path) -> None:
    code = code_folder(tmp_path)
    absent = str(tmp_path / "absent")
    cases = (
        (["none", "--wipe-first", absent], "No such file or directory"),
        (["layer", "--cwd", absent], "No such file or directory"),
        (["sh", "--cwd", str(code)], "invalid choice: 'sh'"),
        (["fetch", "--cwd", str(code)], "invalid choice: 'fetch'"),
        (["inline", "--cwd", str(code), "--", "pass"], "invalid choice: 'inline'"),
    )
    for arguments, cause in cases:
        result = step(arguments)
        check(result.returncode != 0 and cause in result.stderr, f"{arguments}: {result.returncode} {result.stderr}")
    check(not (code / "started.json").exists(), "nothing may start after a refused step")


def test_a_linked_wipe_root_is_refused_and_its_target_is_kept(tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "kept").write_text("kept")
    link = tmp_path / "scratch_link"
    link.symlink_to(outside)
    for option in ("--wipe-first", "--wipe-after"):
        result = step(["none", option, str(link)])
        check((outside / "kept").read_text() == "kept", f"{option}: the wipe followed a link given as its root")
        check(
            result.returncode != 0 and "without following a link" in result.stderr,
            f"{option}: a linked root must stop the step: {result.returncode} {result.stderr}",
        )


# The step program names the fetch program by its path in the image, /opt/hai/stage_fetch.py, which a test cannot write. This driver runs the real ``main``
# with that one path pointing at the repository file. The path in the image is checked by scripts/infrastructure/push_images_cases.py.
DRIVER = "import sys; sys.path.insert(0, sys.argv[1]); import task_step; task_step.STAGE_FETCH = sys.argv[2]; sys.exit(task_step.main(sys.argv[3:]))"
# The fetch program writes to /workspace, so this stand-in file calls its ``main`` for the working folder of the step, which is the temporary folder.
FETCH_RUNNER = "import sys; from pathlib import Path; sys.path.insert(0, {folder!r}); import stage_fetch; sys.exit(stage_fetch.main(Path.cwd()))\n"
STAGE_FETCH = ROOT / "services" / "hai" / "stage_fetch.py"


def stage_step(folder: Path, env: dict[str, str], *options: str) -> CompletedProcess[str]:
    """Run the step program on the fetch program, in the empty working folder ``folder`` that stands for /workspace."""
    folder.mkdir(exist_ok=True)
    runner = folder.parent / "fetch_runner.py"
    runner.write_text(FETCH_RUNNER.format(folder=str(STAGE_FETCH.parent)))
    arguments = ["-I", "-c", DRIVER, str(PROGRAM.parent), str(runner), "stage_fetch", "--cwd", str(folder), *options]
    return run_step(arguments, env=env, timeout=90)


def test_the_fetch_program_runs_to_its_end_and_gives_its_own_status(tmp_path: Path) -> None:
    content = archive({"scripts/hello.py": b"VALUE = 1\n"})
    with bucket(tmp_path, content) as endpoint:
        done = stage_step(tmp_path / "workspace", environment(endpoint, content), "--timeout", "60")
        refused = stage_step(tmp_path / "other", environment(endpoint, None), "--timeout", "60")
    check(done.returncode == 0 and (tmp_path / "workspace" / "code" / "scripts" / "hello.py").is_file(), f"{done.returncode} {done.stderr}")
    check(refused.returncode != 0 and "differs from CODE_SHA256" in refused.stderr, f"{refused.returncode} {refused.stderr}")


def test_the_fetch_program_ends_at_its_time_limit_with_status_124(tmp_path: Path) -> None:
    root = scratch(tmp_path)
    content = archive({"scripts/hello.py": b"VALUE = 1\n"})
    with silent_endpoint() as endpoint:
        started = time.monotonic()
        result = stage_step(tmp_path / "workspace", environment(endpoint, content), "--timeout", "2", "--wipe-after", str(root))
    check(result.returncode == 124, f"{result.returncode} {result.stderr}")
    check(time.monotonic() - started < 25, "the limit must stop the program, not wait for its download")
    check(bool(list(root.iterdir())), "a fetch that timed out keeps its files")


# The signal probe (tests/start_probe.py) runs a copy of the step program that sends itself the stop signal at one point of the start sequence, and says
# whether the child outlived the program. The copy is a file of the folder of the run, started by its relative name as the container starts the real one.
START_POINTS = ("before_run", "before_spawn", "after_spawn", "after_registration")


def probe(folder: Path, point: str, name: str, mode: str) -> tuple[CompletedProcess[str], bool | None]:
    """Run the step program with the stand-in job in the mode and send ``name`` at ``point``. Return the result and whether the child outlived the program
    (None: no child was started)."""
    code = code_folder(folder)
    (code / "mode").write_text(mode)
    (folder / "task_step.py").write_text(probe_copy(PROGRAM.read_text(), point, int(getattr(signal, name)), str(folder), str(code / "ready")))
    result = run_step(["-I", "task_step.py", "layer", "--cwd", str(code), "--", "build"], cwd=folder, env=dict(os.environ), timeout=90)
    return result, (folder / "outlived").exists() if (folder / "child.pid").exists() else None


# Before the spawn a child that handles the signal can still be starting, so only a child that the signal ends gives a fixed status there.
STOP_CASES = [
    (point, name, mode)
    for point in START_POINTS[1:]
    for name in ("SIGTERM", "SIGINT")
    for mode in ("hold default", "hold handled")
    if not (point == "before_spawn" and mode == "hold handled")
]


@pytest.mark.parametrize(("point", "name", "mode"), STOP_CASES)
def test_a_stop_at_each_point_of_the_start_sequence_reaches_the_child_and_leaves_none(tmp_path: Path, point: str, name: str, mode: str) -> None:
    """A TERM or INT sent before the child's process ID is recorded is delivered once it is, and the status is the one a shell gives: the child's own status
    when it handled the signal, 128 plus the signal number when the signal ended it."""
    status = 7 if mode == "hold handled" else 128 + int(getattr(signal, name))
    result, outlived = probe(tmp_path, point, name, mode)
    where = f"{point} {name} {mode}: {result.returncode} {result.stderr[-300:]!r}"
    check(outlived is False, f"{where}: the child outlived the step program ({outlived})")
    check(result.returncode == status, f"{where}: expected status {status}")


def test_a_stop_before_the_step_program_starts_anything_ends_it_with_the_signal_and_starts_no_child(tmp_path: Path) -> None:
    for name in ("SIGTERM", "SIGINT"):
        number = int(getattr(signal, name))
        result, outlived = probe(tmp_path / name, "before_run", name, "hold default")
        check(outlived is None, f"{name}: a child was started after the stop")
        check(result.returncode in (-number, 128 + number), f"{name}: {result.returncode} {result.stderr[-300:]!r}")


def test_a_failure_of_the_step_program_while_it_waits_leaves_no_child(tmp_path: Path) -> None:
    result, outlived = probe(tmp_path / "fault", "fault_while_waiting", "SIGTERM", "hold default")
    check(result.returncode != 0 and "the supervisor failed while it waited" in result.stderr, f"{result.returncode} {result.stderr[-300:]!r}")
    check(outlived is False, f"the child outlived the step program that failed ({outlived})")


# A job can start programs of its own. The child of the step program starts a grandchild that sleeps for a minute: a plain one, which a TERM ends after it
# writes grandchild_term (so a test sees that the TERM reached it, not only the final KILL), or a stubborn one, which ignores TERM and INT so only KILL ends
# it. The step program must end every descendant, not only its child, whatever ends the step.
GRANDCHILDREN = ("grandchild", "grandchild stubborn")


def group_step(folder: Path, mode: str, *options: str) -> tuple[CompletedProcess[str], bool, float]:
    """Run the real ``main`` of the step program on the stand-in job in ``mode``, with a KILL grace of one second. Return the result, whether a descendant of
    the step program outlived it (the descendant check of tests/start_probe.py) and the seconds the run took. After ``main`` the program writes
    ``no_child_left`` into ``folder`` when the kernel says it has no child, alive or ended."""
    code = code_folder(folder)
    (code / "mode").write_text(mode)
    driver = folder / "group_driver.py"
    driver.write_text(
        DESCENDANTS + "import sys\nsys.path.insert(0, sys.argv[1])\nimport task_step\ntask_step.KILL_GRACE_SECONDS = 1.0\n"
        "status = task_step.main(sys.argv[3:])\ndescendants_left(sys.argv[2])\n"
        "import os\ntry:\n    os.waitpid(-1, os.WNOHANG)\nexcept ChildProcessError:\n    open(os.path.join(sys.argv[2], 'no_child_left'), 'w').close()\n"
        "sys.exit(status)\n"
    )
    started = time.monotonic()
    arguments = ["-I", str(driver), str(PROGRAM.parent), str(folder), "layer", "--cwd", str(code), *options, "--", "build"]
    result = run_step(arguments, env=dict(os.environ), timeout=90)
    return result, (folder / "descendant_outlived").exists(), time.monotonic() - started


@pytest.mark.parametrize("grandchild", GRANDCHILDREN)
def test_no_descendant_outlives_a_phase_over_its_time(tmp_path: Path, grandchild: str) -> None:
    result, outlived, _ = group_step(tmp_path, f"{grandchild}:sleep", "--timeout", "2")
    check(result.returncode == 124, f"{grandchild}: {result.returncode} {result.stderr[-300:]!r}")
    check(not outlived, f"{grandchild}: a descendant of the phase outlived its time limit")
    check(grandchild != "grandchild" or (tmp_path / "code" / "grandchild_term").exists(), "the TERM of the time limit did not reach the grandchild")


@pytest.mark.parametrize("grandchild", GRANDCHILDREN)
def test_no_descendant_outlives_a_stop_of_the_step(tmp_path: Path, grandchild: str) -> None:
    result, outlived, _ = group_step(tmp_path, f"{grandchild}:stop the step")
    check(result.returncode == 7, f"{grandchild}: the stop must reach the phase and give its status: {result.returncode} {result.stderr[-300:]!r}")
    check(not outlived, f"{grandchild}: a descendant of the phase outlived the stop")
    check(grandchild != "grandchild" or (tmp_path / "code" / "grandchild_term").exists(), "the forwarded TERM did not reach the grandchild")


@pytest.mark.parametrize("grandchild", GRANDCHILDREN)
def test_no_descendant_outlives_a_failure_of_the_step_program(tmp_path: Path, grandchild: str) -> None:
    result, outlived = probe(tmp_path, "fault_while_waiting", "SIGTERM", f"{grandchild}:hold default")
    check(result.returncode != 0 and "the supervisor failed while it waited" in result.stderr, f"{result.returncode} {result.stderr[-300:]!r}")
    check(outlived is False, f"{grandchild}: the child outlived the step program that failed ({outlived})")
    check(not (tmp_path / "descendant_outlived").exists(), f"{grandchild}: a descendant outlived the step program that failed")


@pytest.mark.parametrize("name", ["SIGTERM", "SIGINT"])
def test_a_phase_that_ignores_a_stop_is_killed_after_the_grace_period(tmp_path: Path, name: str) -> None:
    """Without --timeout, a stop that the phase ignores still ends it: KILL follows after the grace period and the status is 128 plus the stop signal."""
    result, outlived, seconds = group_step(tmp_path, f"stubborn stop {name}")
    status = 128 + int(getattr(signal, name))
    check(result.returncode == status, f"{name}: expected status {status}: {result.returncode} {result.stderr[-300:]!r}")
    check(seconds < 25 and not (tmp_path / "code" / "ran_to_its_end").exists(), f"{name}: the phase was not killed after the grace period ({seconds:.1f} s)")
    check(not outlived, f"{name}: a descendant of the phase outlived the stop")


# A phase starts its own programs through scripts/process.py, which puts each in a process group or a session of its own: a nested launch (the variable
# SESSION_VARIABLE is set) makes a new group, a top-level launch a new session. The stand-in phase starts a worker that way, with the real launcher copied
# into its checkout, and the step program is started with and without the variable. Whatever the phase does, no worker may outlive the step.
LAUNCH_DRIVER = (
    "import os, sys; sys.path.insert(0, sys.argv[1]); import task_step; task_step.KILL_GRACE_SECONDS = 1.0\n"
    "if sys.argv[2] == 'without': os.environ.pop({variable!r}, None)\n"
    "sys.exit(task_step.main(sys.argv[3:]))\n"
)


@pytest.mark.parametrize("variable", ["with", "without"])
def test_no_worker_that_a_phase_launches_outlives_the_step(tmp_path: Path, variable: str) -> None:
    code = code_folder(tmp_path)
    shutil.copy(ROOT / "scripts" / "process.py", code / "scripts" / "process.py")
    (code / "mode").write_text("launch worker")
    driver = tmp_path / "launch_driver.py"
    driver.write_text(LAUNCH_DRIVER.format(variable=SESSION_VARIABLE))
    arguments = ["-I", str(driver), str(PROGRAM.parent), variable, "layer", "--cwd", str(code), "--timeout", "3"]
    result = run_step(arguments, env=dict(os.environ), timeout=90)
    pid_file = code / "worker.pid"
    check(pid_file.exists(), f"{variable}: the phase did not start its worker: {result.returncode} {result.stderr[-300:]!r}")
    worker = int(pid_file.read_text())
    survived = exists(worker)  # the worker ends by itself after 20 seconds, whatever this check finds
    check(not survived, f"{variable}: the worker of the phase outlived the step (status {result.returncode})")
    check(result.returncode == 124, f"{variable}: {result.returncode} {result.stderr[-300:]!r}")


LINUX_ONLY = pytest.mark.skipif(sys.platform != "linux", reason="the Linux stop holds each process by a process descriptor")


# A driver that records every signal sent by process ID; on Linux the stop must send none, so a reused process ID is never signalled.
SIGNAL_LOG_DRIVER = (
    "import os, sys; sys.path.insert(0, sys.argv[1]); import task_step; task_step.KILL_GRACE_SECONDS = 1.0\n"
    "log = open(sys.argv[2], 'a'); by_id = os.kill\n"
    "def logged(pid, number): log.write(f'{pid} {int(number)}\\n'); log.flush(); by_id(pid, number)\n"
    "os.kill = logged\n"
    "sys.exit(task_step.main(sys.argv[3:]))\n"
)


@LINUX_ONLY
def test_the_stop_signals_each_process_through_its_descriptor_never_by_process_id(tmp_path: Path) -> None:
    code = code_folder(tmp_path)
    (code / "mode").write_text("grandchild stubborn:sleep")
    driver = tmp_path / "signal_log_driver.py"
    log = tmp_path / "signals_by_id"
    driver.write_text(SIGNAL_LOG_DRIVER)
    arguments = ["-I", str(driver), str(PROGRAM.parent), str(log), "layer", "--cwd", str(code), "--timeout", "2"]
    result = run_step(arguments, env=dict(os.environ), timeout=90)
    by_id = log.read_text().splitlines() if log.exists() else []
    check(result.returncode == 124, f"{result.returncode} {result.stderr[-300:]!r}")
    check(by_id == [], f"the stop signalled processes by ID: {by_id}")


# Kernel cases for the subreaper stop, as the job starts them: the program leaves processes that lost their parent, and only the step, their subreaper,
# can still reach them. Each names, in its folder, the processes that must not outlive the step. A process that does outlive it ends by itself after 40 seconds.
SUBREAPER_CASES = {
    "chain": ("a.pid", "c.pid"),  # the program, A, B, C: B, the middle one, ends, so C goes to the step
    "daemon": ("e.pid",),  # D starts a session of its own, starts E and ends, as a daemon does
    "zombie": ("w.pid",),  # W never waits for its ended child Z, which goes to the step when W is killed
}


@LINUX_ONLY
@pytest.mark.parametrize("mode", sorted(SUBREAPER_CASES))
def test_no_process_that_lost_its_parent_outlives_the_step_and_every_child_is_reaped(tmp_path: Path, mode: str) -> None:
    result, outlived, _ = group_step(tmp_path, mode)
    pids = [int((tmp_path / "code" / name).read_text()) for name in SUBREAPER_CASES[mode] if (tmp_path / "code" / name).exists()]
    alive = [pid for pid in pids if exists(pid)]
    check(len(pids) == len(SUBREAPER_CASES[mode]), f"{mode}: the program did not start its processes: {result.returncode} {result.stderr[-300:]!r}")
    check(not outlived and alive == [], f"{mode}: a process outlived the step: {alive}")
    check(result.returncode == 123 and all(str(pid) in result.stderr for pid in pids), f"{mode}: {result.returncode} {result.stderr[-300:]!r}")
    check((tmp_path / "no_child_left").exists(), f"{mode}: the step returned while the kernel still held a child of it")


def load_step() -> ModuleType:
    """A fresh copy of the step program as a module, for the cases that drive one function of it."""
    spec = importlib.util.spec_from_file_location("task_step_under_test", PROGRAM)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {PROGRAM}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_a_phase_leader_that_kill_does_not_end_is_named_within_the_overall_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    """A leader held in an uninterruptible kernel wait outlives KILL. No real phase can be made to do that, so the wait for the leader is the one stand-in:
    it never reports an end. The stop must start when KILL is due, within the one deadline, and name the survivor with status 123."""
    step = load_step()
    clock = [0.0]
    calls: list[tuple[float, str, tuple[float, ...]]] = []

    def sleep(seconds: float) -> None:
        clock[0] += seconds
        if clock[0] > 60:
            raise TimeoutError("the step waited for its leader past every deadline")

    def stop(session: int, *end: float, **options: object) -> str:
        calls.append((clock[0], "stop", end))
        return f"the process {session} of the step was still there after KILL"

    monkeypatch.setattr(step, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=sleep))
    monkeypatch.setattr(step, "os", SimpleNamespace(waitpid=lambda pid, options: (0, 0), WNOHANG=os.WNOHANG, waitstatus_to_exitcode=os.waitstatus_to_exitcode))
    monkeypatch.setattr(step, "namespace_problem", lambda: None)
    monkeypatch.setattr(step, "subreaper_problem", lambda: None)
    monkeypatch.setattr(step, "start", lambda target, arguments, mask: 10001)
    monkeypatch.setattr(step, "signal_group", lambda group, number: calls.append((clock[0], signal.Signals(number).name, ())))
    monkeypatch.setattr(step, "stop_session", stop)
    monkeypatch.setattr(step, "stop_children", lambda *end, **options: stop(10001, *end, **options))
    monkeypatch.setattr(step, "KILL_GRACE_SECONDS", 0.3)
    handlers = {number: signal.getsignal(number) for number in step.FORWARDED}
    try:
        status = step.run("layer", [], 0.1)
    finally:
        for number, handler in handlers.items():
            signal.signal(number, handler)
    stops = [(at, end) for at, name, end in calls if name == "stop"]
    check(status == step.UNCONFIRMED_STATUS, f"status {status}, calls {calls}")
    check(len(stops) == 1 and stops[0][0] <= 0.1 + 0.3 + 2 * step.POLL_SECONDS, f"the stop did not start when KILL was due: {calls}")
    check(
        all(at + step.STOP_SECONDS + 1e-9 >= end >= at for at, ends in stops for end in ends[:1]) and stops[0][1], f"the stop had no overall deadline: {stops}"
    )


TREE = """
import os, signal, sys, time
signal.alarm(20)
worker = os.posix_spawn(sys.executable, [sys.executable, "-c", "import signal, time; signal.alarm(10); time.sleep(30)"], os.environ)
open(sys.argv[1] + ".part", "w").write(str(worker))
os.rename(sys.argv[1] + ".part", sys.argv[1])
time.sleep(30)
"""


@pytest.mark.skipif(sys.platform == "linux", reason="the session stop is the macOS path; the Linux stop's refusals are cases on the stand-in table below")
def test_a_refused_kill_is_named_and_the_stop_still_reaches_every_other_member(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A real session of a leader and its worker. Every signal to the worker is refused as a permission error; the leader must still be killed, and the
    stop must name the worker and the refusal and report it unconfirmed."""
    step = load_step()
    pid_file = tmp_path / "worker.pid"
    tree = tmp_path / "tree.py"
    tree.write_text(TREE)
    leader = os.posix_spawn(sys.executable, [sys.executable, str(tree), str(pid_file)], dict(os.environ), setsid=True)
    worker, reaped = 0, False
    try:
        end = time.monotonic() + 20
        while not pid_file.exists() and time.monotonic() < end:
            time.sleep(0.01)
        worker = int(pid_file.read_text())

        def refused(pid: int) -> None:
            if pid == worker:
                raise PermissionError(errno.EPERM, os.strerror(errno.EPERM))

        by_id = os.kill

        def refusing_id(pid: int, number: int) -> None:
            refused(pid)
            by_id(pid, number)

        monkeypatch.setattr(os, "kill", refusing_id)
        monkeypatch.setattr(step, "STOP_SECONDS", 1.0)
        problem = step.stop_session(leader)
        monkeypatch.undo()
        _, status = os.waitpid(leader, 0)
        reaped = True
        check(os.WIFSIGNALED(status) and os.WTERMSIG(status) == signal.SIGKILL, f"the leader was not killed: {status}, {problem}")
        check(problem is not None and str(worker) in problem and os.strerror(errno.EPERM) in problem, f"the refusal and survivor are not named: {problem}")
    finally:
        monkeypatch.undo()
        if not reaped:  # the leader is this test's child until a wait reaps it, and it ends by itself after 20 seconds
            with contextlib.suppress(ChildProcessError):
                os.waitpid(leader, 0)


# The stop of a job container, as it runs in the images, on a stand-in Linux process table. ECS starts each job container in a PID namespace of its own with
# an init process as PID 1 (initProcessEnabled), and the step program is that init's child, or the child of the deadline entrypoint that is. The table is a
# folder read through the program's PROC_ROOT, and it keeps the kernel's rules for the parent of a process: the step is its program's parent, a process whose
# parent ends goes to the subreaper among its ancestors (the step, when it was started as one) or else to PID 1, and an ended process stays a zombie of its
# parent until that parent waits for it. A process descriptor is the read end of a pipe, which reads ready once the process has ended, as a pidfd does.
REAL_PIPE, REAL_CLOSE, REAL_KILL = os.pipe, os.close, os.kill


class ProcessTable:
    """A stand-in process table. ``waitpid`` answers as the kernel does for the step's own children: an ended child is reaped, ``WNOHANG`` gives (0, 0)
    while every child is alive and ChildProcessError comes when the step has no child, alive or ended (``on_echild`` runs first). The children the step
    reads for itself (task/<tid>/children) are written when it lists its tasks; a PID in ``hidden`` is missing from that one read, as a read that races
    with a re-parent misses it, and the next ``children_broken`` reads are refused. Every signal sent through a descriptor is recorded; KILL ends a live
    process, and a signal to a zombie does nothing. A descriptor names the process it was opened on: once that process is reaped, a signal through it
    finds no process. ``refuse`` maps a call ("open" or a signal name) and a PID to the number of attempts refused with a permission error (a negative
    number refuses every one). ``hooks`` run before an open ("open"), after it ("opened") and after a signal (its name). ``on_listing`` sees every
    listing of the table's root. Descriptors are numbered from ``low``. ``reaper`` says whether the step is a child subreaper, as it is when
    /opt/hai/subreaper_exec started it; ``fork`` plays the probe of that attribute that the step runs first. The probe's grandchild G is held by the
    pipe the step made (``pipe``): it ends once the step has closed the write end (``close_descriptor``), as a process that reads the pipe does, unless
    ``probe_ignores_eof`` says it never ends; the probe's child C ends at once unless ``probe_child_hangs``. No signal reaches either: the step has no
    kill path for the probe."""

    def __init__(self, root: Path, init: str = "docker-init", parent: int = 1, low: int = 3, reaper: bool = True) -> None:
        self.root = root
        self.low = low
        self.step = 100  # A simulated PID, distinct from the parent, wrapper, probe and worker IDs even when pytest itself runs as PID 7.
        self.parents: dict[int, int] = {}
        self.sessions: dict[int, int] = {}
        self.names: dict[int, str] = {}
        self.zombies: dict[int, int] = {}
        self.readers: dict[int, int] = {}
        self.writers: dict[int, int] = {}
        self.opened: dict[int, tuple[int, int]] = {}
        self.processes = 0
        self.identity: dict[int, int] = {}
        self.signals: list[tuple[int, str]] = []
        self.refuse: dict[tuple[str, int], int] = {}
        self.hooks: dict[tuple[str, int], Callable[[], None]] = {}
        self.hidden: set[int] = set()
        self.reaper = reaper
        self.forks = 0
        self.fork_error: OSError | None = None
        self.probe_wait_error: OSError | None = None
        self.probe_ignores_eof = False
        self.probe_child_hangs = False
        self.probe_child_fails = False
        self.probe_pipe: tuple[int, int] | None = None
        self.probe_pipe_open: set[int] = set()
        self.pipe_open_at_wait: list[bool] = []
        self.group_kills: list[int] = []
        self.in_probe = False
        self.probing = False
        self.children_broken = 0
        self.on_echild: Callable[[], None] | None = None
        self.on_listing: Callable[[list[str]], None] | None = None
        root.mkdir()
        (root / "self").symlink_to(str(self.step))
        self.add(1, parent=0, name=init)
        self.add(self.step, parent=parent)
        (root / str(self.step) / "task" / str(self.step)).mkdir(parents=True)

    def add(self, pid: int, parent: int | None = None, session: int | None = None, name: str = "python", program: str = "/opt/venv/bin/python") -> None:
        """A live process, by default a child of the step in a session of its own."""
        folder = self.root / str(pid)
        folder.mkdir()
        self.parents[pid] = self.step if parent is None else parent
        self.sessions[pid] = session or pid
        self.names[pid] = name
        self.write(pid)
        (folder / "comm").write_text(f"{name}\n")
        (folder / "exe").symlink_to(program)
        self.processes += 1
        self.identity[pid] = self.processes
        self.readers[pid], self.writers[pid] = REAL_PIPE()

    def write(self, pid: int) -> None:
        state, session = "Z" if pid in self.zombies else "S", self.sessions[pid]
        (self.root / str(pid) / "stat").write_text(f"{pid} ({self.names[pid]}) {state} {self.parents[pid]} {session} {session} 0 -1 4194560\n")

    def ancestors(self, pid: int) -> set[int]:
        found: set[int] = set()
        while pid in self.parents and pid not in found and self.parents[pid] > 0:
            found.add(pid)
            pid = self.parents[pid]
        return found | {pid}

    def end(self, pid: int, status: int = 0) -> None:
        """The process ends: its children go to the step when the step is its subreaper ancestor, else to PID 1, which reaps an ended one at once."""
        heir = self.step if self.reaper and self.step in self.ancestors(self.parents[pid]) else 1
        for child in [child for child, parent in self.parents.items() if parent == pid]:
            self.parents[child] = heir
            if heir == 1 and child in self.zombies:
                self.remove(child)
            else:
                self.write(child)
        REAL_CLOSE(self.writers.pop(pid))
        if self.parents[pid] in (0, 1):
            self.remove(pid)
            return
        self.zombies[pid] = status
        self.write(pid)

    def remove(self, pid: int) -> None:
        shutil.rmtree(self.root / str(pid))
        for record in (self.parents, self.sessions, self.names, self.identity, self.zombies):
            record.pop(pid, None)
        for descriptors in (self.writers, self.readers):
            if pid in descriptors:
                REAL_CLOSE(descriptors.pop(pid))

    def live(self) -> list[int]:
        """Every process left but PID 1, the step and the step's parent, zombies included."""
        return sorted(set(self.parents) - {1, self.step, self.parents[self.step]})

    def pipe(self) -> tuple[int, int]:
        """The probe's pipe, made by the step before its first fork: a real pipe, whose write end the table watches."""
        pair = REAL_PIPE()
        self.probe_pipe = pair
        self.probe_pipe_open |= set(pair)
        return pair

    def close_descriptor(self, descriptor: int) -> None:
        """The step's close: once it has closed the probe pipe's write end, G reads end of file and ends (unless it ignores that)."""
        if descriptor in self.probe_pipe_open:
            self.probe_pipe_open.discard(descriptor)
            if self.probe_pipe is not None and descriptor == self.probe_pipe[1] and PROBE_GRANDCHILD in self.identity and not self.probe_ignores_eof:
                self.end(PROBE_GRANDCHILD)
        REAL_CLOSE(descriptor)

    def fork(self) -> int:
        """The probe's fork: in the program, C (PROBE_CHILD) starts G (PROBE_GRANDCHILD), closes its pipe ends and ends at once; G closes its write end and
        reads the pipe until end of file. When C ends, G goes to the step only if the step is a subreaper, else to PID 1. With ``probe_child_hangs`` C has
        not ended; with ``probe_child_fails`` C cannot start G and ends with status 1."""
        self.forks += 1
        if self.fork_error is not None:
            raise self.fork_error
        self.probing = True
        self.add(PROBE_CHILD)
        if self.probe_child_fails:
            self.end(PROBE_CHILD, 1 << 8)
            return PROBE_CHILD
        if self.probe_child_hangs:  # C has not run yet, so it has not started G
            return PROBE_CHILD
        self.add(PROBE_GRANDCHILD, parent=PROBE_CHILD)
        self.end(PROBE_CHILD)
        return PROBE_CHILD

    def killpg(self, group: int, number: int) -> None:
        """A signal to a process group, by the step: the table holds no group, so the group has no process (ESRCH), as a group the step names after its
        leader has ended. It reaches no real process. The call is recorded."""
        self.group_kills.append(group)
        raise ProcessLookupError(errno.ESRCH, os.strerror(errno.ESRCH))

    def setpgid(self, pid: int, group: int) -> None:
        """The step places no process in a group (its program starts as a session leader through posix_spawn): any call is a defect, and none reaches a
        real process."""
        raise AssertionError(f"the step placed process {pid} in group {group}")

    def kill(self, pid: int, number: int) -> None:
        """A signal by process ID: only to this test's own process, which the cases send themselves; the step signals through a descriptor, so any other is a
        defect, and none reaches a real process."""
        if pid != os.getpid():
            raise AssertionError(f"the step signalled process {pid} by its ID")
        REAL_KILL(pid, number)

    def waitpid(self, pid: int, options: int) -> tuple[int, int]:
        if self.probing and pid == -1:
            self.probing = False
            self.pipe_open_at_wait.append(self.probe_pipe is not None and self.probe_pipe[1] in self.probe_pipe_open)
            if self.probe_wait_error is not None:
                raise self.probe_wait_error
        children = sorted(child for child, parent in self.parents.items() if parent == self.step and (pid == -1 or child == pid))
        if not children:
            if self.on_echild is not None and not self.in_probe:  # the probe's own last wait gives ECHILD too; the hook is about the stop after the program
                self.on_echild()
            raise ChildProcessError(errno.ECHILD, os.strerror(errno.ECHILD))
        for child in children:
            if child in self.zombies:
                status = self.zombies[child]
                self.remove(child)
                return child, status
        if options & os.WNOHANG:
            return 0, 0
        raise AssertionError("a blocking wait for a live child would never return on the stand-in table")

    def listing(self, path: str) -> None:
        """Called for each directory listing under the table: the step's task list writes its children, as the kernel would show them now."""
        if path == str(self.root / "self" / "task"):
            if self.children_broken:
                self.children_broken -= 1
                raise PermissionError(errno.EACCES, os.strerror(errno.EACCES), path)
            children = [child for child, parent in sorted(self.parents.items()) if parent == self.step and child not in self.hidden]
            self.hidden.clear()
            (self.root / str(self.step) / "task" / str(self.step) / "children").write_text("".join(f"{child} " for child in children))

    def refused(self, call: str, pid: int) -> bool:
        left = self.refuse.get((call, pid), 0)
        if left > 0:
            self.refuse[(call, pid)] = left - 1
        return left != 0

    def pidfd_open(self, pid: int, flags: int = 0) -> int:
        if hook := self.hooks.pop(("open", pid), None):
            hook()
        if self.refused("open", pid):
            raise PermissionError(errno.EPERM, os.strerror(errno.EPERM))
        if pid not in self.identity:
            raise ProcessLookupError(errno.ESRCH, os.strerror(errno.ESRCH))
        descriptor = fcntl.fcntl(self.readers[pid], fcntl.F_DUPFD, self.low)
        self.opened[descriptor] = (pid, self.identity[pid])
        if hook := self.hooks.pop(("opened", pid), None):
            hook()
        return descriptor

    def pidfd_send_signal(self, descriptor: int, number: int, _siginfo: object = None, flags: int = 0) -> None:
        (pid, identity), name = self.opened[descriptor], signal.Signals(number).name
        if self.identity.get(pid) != identity:
            raise ProcessLookupError(errno.ESRCH, os.strerror(errno.ESRCH))
        self.signals.append((pid, name))
        if self.refused(name, pid):
            raise PermissionError(errno.EPERM, os.strerror(errno.EPERM))
        if number == signal.SIGKILL and pid not in self.zombies:
            self.end(pid, int(signal.SIGKILL))
        if hook := self.hooks.pop((name, pid), None):
            hook()

    def sent(self, pid: int) -> list[str]:
        return [name for target, name in self.signals if target == pid]

    def close(self) -> None:
        for descriptor in [*self.readers.values(), *self.writers.values(), *self.opened]:
            with contextlib.suppress(OSError):
                os.close(descriptor)


@contextlib.contextmanager
def linux_step(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **options: Any) -> Iterator[tuple[ModuleType, ProcessTable]]:
    """A fresh copy of the step program that runs its Linux stop on a stand-in process table, with a stop deadline of one second."""
    step = load_step()
    table = ProcessTable(tmp_path / "proc", **options)
    listdir = os.listdir

    def listing(path: Any = ".") -> list[str]:
        table.listing(str(path))
        names = listdir(path)
        if str(path) == str(table.root) and table.on_listing is not None:
            table.on_listing(names)
        return names

    # Keep the simulated PID and kernel operations local to the step. In particular the test runner keeps its own getpid and signal paths.
    monkeypatch.setattr(step, "os", SimpleNamespace(**vars(os)))
    monkeypatch.setattr(step.os, "getpid", lambda: table.step)
    monkeypatch.setattr(step, "PROC_ROOT", str(table.root))
    monkeypatch.setattr(step, "STOP_SECONDS", 1.0)
    monkeypatch.setattr(step, "PROBE_SECONDS", 0.2)
    monkeypatch.setattr(sys, "platform", "linux")
    probe = step.subreaper_problem

    def probed() -> str | None:
        table.in_probe = True
        try:
            return probe()
        finally:
            table.in_probe = False

    monkeypatch.setattr(step, "subreaper_problem", probed)
    monkeypatch.setattr(step.os, "fork", table.fork)
    monkeypatch.setattr(step.os, "pipe", table.pipe)
    monkeypatch.setattr(step.os, "close", table.close_descriptor)
    monkeypatch.setattr(step.os, "setpgid", table.setpgid)
    monkeypatch.setattr(step.os, "killpg", table.killpg)
    monkeypatch.setattr(step.os, "kill", table.kill)
    monkeypatch.setattr(step.os, "pidfd_open", table.pidfd_open, raising=False)
    monkeypatch.setattr(step.os, "listdir", listing)
    monkeypatch.setattr(step.os, "waitpid", table.waitpid)
    monkeypatch.setattr(signal, "pidfd_send_signal", table.pidfd_send_signal, raising=False)
    try:
        yield step, table
    finally:
        monkeypatch.undo()
        table.close()


LEADER = 400
PROBE = PROBE_CHILD, PROBE_GRANDCHILD = 300, 301


def run_ended(
    step: ModuleType,
    table: ProcessTable,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    output: str = "",
    tree: Callable[[], None] | None = None,
    target: str = "layer",
    arguments: list[str] | None = None,
    options: list[str] | None = None,
) -> tuple[int, str]:
    """Run the step through its entry, ``main``, with ``options`` before the target's arguments, on a program, LEADER, that writes ``output`` on standard
    error, starts the processes of ``tree`` and has ended with status 0 when the step first waits for it; return the status and stderr."""

    def started(target: str, arguments: list[str], mask: set[int]) -> int:
        sys.stderr.write(output)
        table.add(LEADER, session=LEADER)
        if tree is not None:
            tree()
        table.end(LEADER)
        return LEADER

    monkeypatch.setattr(step, "start", started)
    handlers = {number: signal.getsignal(number) for number in step.FORWARDED}
    try:
        status = step.main([target, *(options or []), "--", *(arguments or [])])
    finally:
        for number, handler in handlers.items():
            signal.signal(number, handler)
    return status, capsys.readouterr().err


def test_a_worker_left_running_when_the_phase_ends_fails_the_step_and_is_stopped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The phase started a worker in a session of its own and ended with status 0, so the worker is the step's child. When the stop opens it, the worker has
    just started one more process. Both are killed, the step names the worker and its status is 123. PID 1 and the step itself get no signal."""
    with linux_step(tmp_path, monkeypatch) as (step, table):
        table.hooks[("opened", 600)] = lambda: table.add(601, parent=600)
        status, stderr = run_ended(step, table, monkeypatch, capsys, tree=lambda: table.add(600, parent=LEADER))
        left = table.live()
    check(status == step.UNCONFIRMED_STATUS, f"a worker left after the phase must fail the step: {status} {stderr!r}")
    check("600" in stderr, f"the worker is not named: {stderr!r}")
    check("SIGKILL" in table.sent(600) and "SIGKILL" in table.sent(601) and left == [], f"every descendant must be killed and reaped: {table.signals} {left}")
    check(not table.sent(1) and not table.sent(table.step), f"PID 1 or the step itself got a signal: {table.signals}")


@pytest.mark.parametrize("moment", ["open", "opened"], ids=["gone-before-open", "ready-after-open"])
def test_a_process_that_starts_another_and_ends_as_the_stop_reaches_it_leaves_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], moment: str
) -> None:
    """Three levels: the program, its worker 600 and 600's child 601. The program ended with status 0. As the stop opens 600, just before or just after,
    600 starts 601 and ends. 601 must be killed, named and reaped: the stop may not succeed while 601 runs (round-6 replays)."""
    with linux_step(tmp_path, monkeypatch, parent=WRAPPER) as (step, table):
        table.add(WRAPPER, parent=1, name="deadline_run", program=DEADLINE_RUN)

        def fork_and_end() -> None:
            table.add(601, parent=600)
            table.end(600)

        table.hooks[(moment, 600)] = fork_and_end
        status, stderr = run_ended(step, table, monkeypatch, capsys, tree=lambda: table.add(600, parent=LEADER))
        left = table.live()
    check(status == step.UNCONFIRMED_STATUS and "601" in stderr, f"{moment}: {status} {stderr!r} {table.signals}")
    check("SIGKILL" in table.sent(601) and left == [], f"{moment}: the grandchild was not killed and reaped: {table.signals} {left}")


def test_a_child_re_parented_while_the_step_reads_its_children_is_killed_on_a_later_pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The KILL of worker 600 re-parents its child 601 to the step while the next read of the step's children misses 601. An empty read decides nothing:
    601 is still the step's child, so the kernel reports no ECHILD, and the next pass reads, kills and reaps it."""
    with linux_step(tmp_path, monkeypatch) as (step, table):
        table.hooks[("SIGKILL", 600)] = lambda: table.hidden.add(601)

        def tree() -> None:
            table.add(600, parent=LEADER)
            table.add(601, parent=600)

        status, stderr = run_ended(step, table, monkeypatch, capsys, tree=tree)
        left = table.live()
    check(status == step.UNCONFIRMED_STATUS and "601" in stderr, f"{status} {stderr!r} {table.signals}")
    check("SIGKILL" in table.sent(601) and left == [], f"the hidden child was not killed and reaped: {table.signals} {left}")


def test_a_stop_that_learns_it_has_no_child_left_only_after_its_deadline_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The program ended with status 0 and left nothing, but the answer that nothing is left (the kernel's ECHILD, or an empty process listing) comes after
    the stop's deadline. A late answer is not a confirmed stop: the status is 123 and the deadline is named (round-6 replay)."""
    with linux_step(tmp_path, monkeypatch, parent=WRAPPER) as (step, table):
        table.add(WRAPPER, parent=1, name="deadline_run", program=DEADLINE_RUN)
        clock = [0.0]
        late = step.STOP_SECONDS + 0.1

        def nothing_left(names: list[str]) -> None:
            if not set(names) - {"self", "1", str(table.step), str(WRAPPER)}:
                clock[0] = late

        table.on_listing = nothing_left
        table.on_echild = lambda: clock.__setitem__(0, late)
        monkeypatch.setattr(step, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=lambda seconds: None))
        status, stderr = run_ended(step, table, monkeypatch, capsys)
    check(status == step.UNCONFIRMED_STATUS and "deadline" in stderr, f"a late answer was taken as a confirmed stop: {status} {stderr!r}")


def test_an_ended_process_is_reaped_before_the_stop_succeeds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """Worker 600 has a child 650 that ended and that 600 never waits for, and an orphan 660 ended while the program ran. Both zombies come to the step,
    660 at once and 650 when 600 is killed. The stop reaps both before the kernel can say the step has no child; only the running worker is named."""
    with linux_step(tmp_path, monkeypatch) as (step, table):

        def tree() -> None:
            table.add(600, parent=LEADER)
            table.add(650, parent=600)
            table.end(650)
            table.add(660, parent=LEADER)
            table.end(660)

        status, stderr = run_ended(step, table, monkeypatch, capsys, tree=tree)
        left = table.live()
    check(status == step.UNCONFIRMED_STATUS and "600" in stderr and "650" not in stderr and "660" not in stderr, f"{status} {stderr!r}")
    check(left == [], f"an ended process was left unreaped: {left}")


@pytest.mark.parametrize("init", ["docker-init", "systemd"])
def test_a_daemon_that_leaves_the_session_by_a_double_fork_is_killed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], init: str
) -> None:
    """The program starts 600, which starts a session of its own, starts 601 and ends, as a daemon does; the program ends with status 0. Inside a
    container namespace or not, the step is 601's subreaper, so 601 is the step's child and is killed and named."""
    with linux_step(tmp_path, monkeypatch, init=init) as (step, table):

        def tree() -> None:
            table.add(600, parent=LEADER, session=600)
            table.add(601, parent=600, session=600)
            table.end(600)

        status, stderr = run_ended(step, table, monkeypatch, capsys, tree=tree)
        left = table.live()
    check(status == step.UNCONFIRMED_STATUS and "601" in stderr, f"{status} {stderr!r} {table.signals}")
    check("SIGKILL" in table.sent(601) and left == [], f"the daemon was not killed and reaped: {table.signals} {left}")


def test_the_step_probes_its_subreaper_attribute_first_and_then_runs_its_program(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Started through /opt/hai/subreaper_exec, the step is a child subreaper: the probe's grandchild comes to the step, which reaps it and its child, and
    the program runs. The probe leaves no process behind."""
    with linux_step(tmp_path, monkeypatch) as (step, table):
        status, stderr = run_ended(step, table, monkeypatch, capsys)
        left = table.live()
    check(table.forks == 1 and status == 0 and left == [], f"the step did not probe once and run: forks {table.forks}, {status} {stderr!r} {left}")
    check(
        table.pipe_open_at_wait == [True],
        f"the step did not hold the write end of the probe's pipe while it waited for the re-parenting: {table.pipe_open_at_wait}",
    )
    check(table.probe_pipe_open == set(), f"the step left an end of the probe's pipe open: {table.probe_pipe_open}")


# Each way the probe can fail, with the fixed text that names it and the processes of the probe that are still there when the step returns. The step then
# starts nothing and gives REFUSED_STATUS. It has no kill path for the probe: every probe process ends by itself, G when the step closes the write end of the
# pipe that holds it (or dies, which closes it), C at once. A process the step could not reap by its bound is named, and it is the only one left.
PROBE_REFUSALS = {
    "not-a-subreaper": (lambda table: setattr(table, "reaper", False), "not a child subreaper", []),  # G goes to PID 1, so the step's wait gives ECHILD
    "other-errno": (lambda table: setattr(table, "probe_wait_error", OSError(errno.EINVAL, os.strerror(errno.EINVAL))), "could not be read", []),
    "fork-refused": (lambda table: setattr(table, "fork_error", BlockingIOError(errno.EAGAIN, os.strerror(errno.EAGAIN))), "could not start", []),
    "child-start-refused": (lambda table: setattr(table, "probe_child_fails", True), "could not start", []),  # C's own fork failed, so it ended with 1
    "child-held": (lambda table: setattr(table, "probe_child_hangs", True), "did not end in time", [PROBE_CHILD]),  # C has not run by the deadline
    "grandchild-ignores-end-of-file": (lambda table: setattr(table, "probe_ignores_eof", True), "did not end in time", [PROBE_GRANDCHILD]),
}


@pytest.mark.parametrize("case", sorted(PROBE_REFUSALS))
def test_a_step_that_is_not_proved_a_subreaper_starts_nothing_and_stops_no_probe_process_by_a_signal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], case: str
) -> None:
    prepare_case, cause, remaining = PROBE_REFUSALS[case]
    with linux_step(tmp_path, monkeypatch) as (step, table):
        prepare_case(table)
        monkeypatch.setattr(step, "PROBE_STOP_SECONDS", 0.05)
        status, stderr = run_ended(step, table, monkeypatch, capsys, tree=lambda: table.add(600, parent=LEADER))
        started = LEADER in table.identity or 600 in table.identity
        left = table.live()
    check(status == step.REFUSED_STATUS and not started, f"{case}: the step started its program without a proved subreaper: {status} {stderr!r}")
    check(cause in stderr and not any(character.isdigit() for character in stderr), f"{case}: the refusal is not named as fixed text: {stderr!r}")
    check(left == remaining, f"{case}: the processes left after the refusal are not those that cannot end by themselves: {left}")
    check(table.probe_pipe_open == set(), f"{case}: the step left an end of the probe's pipe open: {table.probe_pipe_open}")
    check(not table.signals and table.group_kills == [], f"{case}: the stop signalled a process or a group: {table.signals} {table.group_kills}")
    check(
        ("the children of the probe were not all reaped in time" in stderr) == bool(remaining),
        f"{case}: an unreaped probe process is not named exactly: {stderr!r}",
    )


def test_the_probe_has_no_kill_path_and_no_process_group(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Every probe process is tied to the pipe the step holds, so no signal is ever needed: during the probe the step calls none of kill, killpg, setpgid and
    the process-descriptor signal, whichever way the probe ends."""
    for case, (prepare_case, _, _) in sorted(PROBE_REFUSALS.items()) + [("proved", (lambda table: None, "", []))]:
        (tmp_path / case).mkdir()
        with linux_step(tmp_path / case, monkeypatch) as (step, table):
            prepare_case(table)
            monkeypatch.setattr(step, "PROBE_STOP_SECONDS", 0.05)
            calls: list[str] = []
            for name in ("kill", "killpg", "setpgid", "setsid"):
                monkeypatch.setattr(step.os, name, lambda *arguments, name=name, calls=calls: calls.append(name), raising=False)
            monkeypatch.setattr(signal, "pidfd_send_signal", lambda *arguments, calls=calls: calls.append("pidfd_send_signal"), raising=False)
            step.subreaper_problem()
            monkeypatch.undo()
        check(calls == [], f"{case}: the probe signalled or placed a process: {calls}")


@pytest.mark.parametrize("late", [PROBE_CHILD, -1], ids=["child-reaped-late", "grandchild-reaped-late"])
def test_a_probe_answer_that_comes_after_the_probe_deadline_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], late: int
) -> None:
    """The step is a subreaper, but it is paused inside one wait of the probe until after PROBE_SECONDS, and that wait then reaps the process it waited
    for. An answer that comes after the bound proves nothing within it: the step refuses, starts nothing and leaves no probe process."""
    with linux_step(tmp_path, monkeypatch) as (step, table):
        clock = [0.0]
        paused: list[int] = []
        waitpid = table.waitpid

        def wait(pid: int, options: int) -> tuple[int, int]:
            if pid == late and not paused:
                paused.append(pid)
                clock[0] += step.PROBE_SECONDS + 1.0
            return waitpid(pid, options)

        monkeypatch.setattr(step.os, "waitpid", wait)
        monkeypatch.setattr(step, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=lambda seconds: clock.__setitem__(0, clock[0] + seconds)))
        status, stderr = run_ended(step, table, monkeypatch, capsys)
        started = LEADER in table.identity
        left = table.live()
    check(paused == [late], f"the probe never waited for {late}: {paused}")
    check(status == step.REFUSED_STATUS and not started and "did not end in time" in stderr, f"a late answer was accepted: {status} {stderr!r}")
    check(left == [], f"a process of the probe outlived the refusal: {left}")


@pytest.mark.parametrize("target", ["none", "layer"])
def test_the_probe_comes_before_every_effect_of_the_arguments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], target: str
) -> None:
    """The probe is the step's first act on every target, ``none`` included. A step that is not proved a subreaper empties no folder (first or after),
    hands none over, stays in its working folder and sets no signal handler: it changes nothing and gives REFUSED_STATUS."""
    folders = {name: tmp_path / name for name in ("first", "after", "owned", "work")}
    for folder in folders.values():
        folder.mkdir()
        (folder / "kept").write_text("synthetic")
    monkeypatch.chdir(tmp_path)
    with linux_step(tmp_path, monkeypatch, reaper=False) as (step, table):
        chowned: list[str] = []
        monkeypatch.setattr(step.os, "chown", lambda path, user, group: chowned.append(str(path)))
        handlers = {number: signal.getsignal(number) for number in step.FORWARDED}
        options = ["--wipe-first", str(folders["first"]), "--owner", "10001:10001", "--chown", str(folders["owned"]), "--cwd", str(folders["work"])]
        status, stderr = run_ended(step, table, monkeypatch, capsys, target=target, options=[*options, "--wipe-after", str(folders["after"])])
        handled = {number: signal.getsignal(number) for number in step.FORWARDED}
        where, forks = Path.cwd(), table.forks
    kept = sorted(name for name, folder in folders.items() if (folder / "kept").exists())
    check(
        forks == 1 and status == step.REFUSED_STATUS and "subreaper" in stderr, f"{target}: the step was not probed first: forks {forks}, {status} {stderr!r}"
    )
    check(kept == sorted(folders) and chowned == [], f"{target}: an argument took effect before the probe: kept {kept}, handed over {chowned}")
    check(where == tmp_path and handled == handlers, f"{target}: the working folder or a signal handler changed before the probe: {where} {handled}")


def test_a_probe_child_that_does_not_end_in_time_is_named_and_ends_by_itself(monkeypatch: pytest.MonkeyPatch) -> None:
    """A real child of the probe that has not ended by the probe's deadline (it waits on a pipe here, as a child the scheduler holds back would): the step
    refuses and names the child it could not reap. It sends no signal: the child ends by itself when its pipe reaches end of file, and is reaped here."""
    step = load_step()
    read_end, write_end = os.pipe()
    started: list[int] = []
    fork = os.fork
    signals: list[str] = []

    def held() -> int:
        with warnings.catch_warnings():  # a pytest process that other cases made multi-threaded warns at every fork; the child here only waits on a pipe
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = fork()
        if pid == 0:
            try:
                os.close(write_end)
                select.select([read_end], [], [], 5.0)
            finally:
                os._exit(0)
        started.append(pid)
        return pid

    monkeypatch.setattr(step, "PROBE_SECONDS", 0.05)
    monkeypatch.setattr(step, "PROBE_STOP_SECONDS", 0.05)
    monkeypatch.setattr(os, "fork", held)
    monkeypatch.setattr(os, "kill", lambda *arguments: signals.append("kill"))
    monkeypatch.setattr(os, "killpg", lambda *arguments: signals.append("killpg"))
    try:
        problem = step.subreaper_problem()
        monkeypatch.undo()
        os.close(write_end)  # the child reads end of file now and ends by itself
        finished = os.waitpid(started[0], 0) if started else None
    finally:
        monkeypatch.undo()
        os.close(read_end)
    check(problem is not None and "did not end in time" in problem and step.CLEANUP_REAP in problem, f"the held probe child is not named: {problem}")
    check(signals == [], f"the step signalled the held child: {signals}")
    check(len(started) == 1 and finished == (started[0], 0), f"the held child did not end by itself and get reaped: {finished}")


PROBE_DRIVER = ROOT / "tests" / "probe_cancel.py"
GONE_SECONDS = 20.0
START_SECONDS = 8.0


def held_probe(folder: Path, point: str, name: str = "-") -> tuple[CompletedProcess[str], dict[str, int], dict[str, bool]]:
    """Run ``main`` of the step program under tests/probe_cancel.py, whose probe processes are real, with a stop signal or a hold at ``point``. Return the
    result, the process IDs the probe processes wrote (``c`` and ``g``) and, for each, whether it still existed ``GONE_SECONDS`` after the driver ended or
    went on to end by itself. Nothing is signalled here: every process of the probe ends by itself, and the driver's own holds are shorter than the wait."""
    folder.mkdir(parents=True, exist_ok=True)
    result = run_command(sys.executable, ["-I", str(PROBE_DRIVER), str(PROGRAM), point, name, str(folder)], timeout=60)
    roles = ("c", "g")
    end = time.monotonic() + START_SECONDS
    while not all((folder / f"{role}.pid").exists() for role in roles) and time.monotonic() < end:  # a held child starts G late
        time.sleep(0.05)
    pids = {role: int((folder / f"{role}.pid").read_text()) for role in roles if (folder / f"{role}.pid").exists()}
    end = time.monotonic() + GONE_SECONDS
    alive = {name: exists(pid) for name, pid in pids.items()}
    while any(alive.values()) and time.monotonic() < end:
        time.sleep(0.05)
        alive = {name: exists(pid) for name, pid in pids.items()}
    return result, pids, alive


@pytest.mark.parametrize(
    ("point", "name"),
    [("after-fork", "SIGINT"), ("after-fork", "SIGTERM"), ("first-wait", "SIGINT"), ("first-wait", "SIGTERM")],
    ids=lambda value: str(value),
)
def test_a_stop_signal_during_the_probe_takes_effect_after_it_and_leaves_no_probe_process(tmp_path: Path, point: str, name: str) -> None:
    """INT or TERM arrives while the probe's real processes exist, as the step has forked the probe's child or as it first waits for it (the cancellation a
    finite job's deadline entrypoint or the launcher sends). The step blocks every catchable signal for the whole probe, so the signal waits; the probe
    ends, its pipe is closed and its processes end by themselves before the signal takes effect, and the step is then ended by that signal."""
    number = int(getattr(signal, name))
    result, pids, alive = held_probe(tmp_path, point, name)
    check("c" in pids, f"{point} {name}: the probe's child never started: {result.stdout!r} {result.stderr[-300:]!r}")
    check(
        not any(alive.values()), f"{point} {name}: a probe process still ran after the step ended: {alive}, status {result.returncode} {result.stderr[-300:]!r}"
    )
    check(
        result.returncode in (-number, 128 + number),
        f"{point} {name}: the signal did not end the step after the probe: {result.returncode} {result.stderr[-300:]!r}",
    )


def test_a_probe_refused_by_the_kernel_leaves_no_process_and_signals_none(tmp_path: Path) -> None:
    """The real kernel on a step that is no subreaper (this host, or a direct start): G is held by the pipe while the step waits for the re-parenting, the
    wait gives ECHILD, the step refuses, closes its write end and G ends by itself. The driver counts every signal the step sends: none."""
    result, pids, alive = held_probe(tmp_path, "natural")
    check(set(pids) == {"c", "g"}, f"the probe's two processes did not both start: {pids} {result.stdout!r} {result.stderr[-300:]!r}")
    check(
        result.stdout == "status 126 signals 0 grandchild held and ended\n",
        f"the step did not refuse with G held by the pipe and no signal sent: {result.stdout!r}",
    )
    check(not any(alive.values()), f"a probe process outlived the refusal: {alive}")
    check(
        "not a child subreaper" in result.stderr and not any(character.isdigit() for character in result.stderr.partition("task_step:")[2]),
        f"{result.stderr!r}",
    )


def test_a_probe_child_held_before_it_runs_ends_by_itself_after_a_refusal(tmp_path: Path) -> None:
    """The reviewer's first replay, as the real kernel runs it: C is held for a few seconds before it does anything, the step refuses at the probe's deadline
    and returns, with C unreaped and named. C then runs, starts G and ends; the pipe's write end is closed everywhere, so G ends at once. Nothing signals."""
    result, pids, alive = held_probe(tmp_path, "held-child")
    check(set(pids) == {"c", "g"}, f"the held child never ran on or started G: {pids} {result.stdout!r} {result.stderr[-300:]!r}")
    check(result.stdout == "status 126 signals 0\n", f"the step did not refuse the held child without a signal: {result.stdout!r} {result.stderr[-300:]!r}")
    check("did not end in time" in result.stderr and "were not all reaped in time" in result.stderr, f"the held child is not named: {result.stderr!r}")
    check(not any(alive.values()), f"a probe process never ended: {alive}")


def test_a_step_killed_in_the_middle_of_the_probe_leaves_no_probe_process(tmp_path: Path) -> None:
    """KILL cannot be caught and no code runs, so only the kernel can end the probe: with G holding the pipe's read end and C gone, the step's death closes
    the last write end and G reads end of file. The driver checks that G exists and is held when it kills itself; G must then be gone."""
    result, pids, alive = held_probe(tmp_path, "step-killed")
    check(set(pids) == {"c", "g"}, f"the probe's two processes did not both start: {pids} {result.stdout!r} {result.stderr[-300:]!r}")
    check(
        result.returncode == -int(signal.SIGKILL),
        f"the driver did not die of KILL while G was held: {result.returncode} {result.stdout!r} {result.stderr[-300:]!r}",
    )
    check(not any(alive.values()), f"a probe process outlived the death of the step: {alive}")


PROBE_FUNCTIONS = {"subreaper_problem", "probe_started", "probe_answer", "probe_child", "probe_held", "probe_wait", "probe_stopped"}
SIGNAL_CALLS = {"kill", "killpg", "setpgid", "setsid", "pidfd_send_signal", "signal_group", "send", "stop_children", "stop_session", "raise_signal"}


def test_no_function_of_the_probe_names_a_signal_or_a_process_group_call() -> None:
    """The probe's cleanup has no kill path: the functions that run it (the names of ``PROBE_FUNCTIONS``) call no function that sends a signal or places a
    process in a group, so a kill path that comes back, by group, by process ID or through a descriptor, fails here before any run."""
    tree = ast.parse(PROGRAM.read_text())
    found = {node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name in PROBE_FUNCTIONS}
    check(found == PROBE_FUNCTIONS, f"a function of the probe is missing: {sorted(PROBE_FUNCTIONS - found)}")
    named = []
    for function in ast.walk(tree):
        if isinstance(function, ast.FunctionDef) and function.name in PROBE_FUNCTIONS:
            for node in ast.walk(function):
                if isinstance(node, ast.Call):
                    name = node.func.attr if isinstance(node.func, ast.Attribute) else node.func.id if isinstance(node.func, ast.Name) else ""
                    if name in SIGNAL_CALLS:
                        named.append(f"{function.name} calls {name}")
    check(named == [], f"the probe sends a signal or places a process in a group: {named}")


TEST_FILES = ("tests/test_task_step.py", "tests/probe_cancel.py", "tests/start_probe.py", "tests/test_sealed_reader_check.py")


def test_no_test_of_the_step_signals_a_process_it_may_not_own() -> None:
    """A signal by process ID reaches whatever process has that ID, so a test signals only itself or its parent (``os.getpid()``, ``os.getppid()``): never an ID
    it read from a file, never a child after the wait that reaped it. The processes a test starts end by themselves. The names that forward a signal the step
    sent (``by_id``, ``logged``, ``refusing_id``, the table's own methods) are not calls of ``os.kill``."""
    found = []
    for name in TEST_FILES:
        for node in ast.walk(ast.parse((ROOT / name).read_text())):
            if not isinstance(node, ast.Call):
                continue
            called = node.func.attr if isinstance(node.func, ast.Attribute) else node.func.id if isinstance(node.func, ast.Name) else ""
            owner = node.func.value.id if isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name) else ""
            if (owner == "os" and called in ("kill", "killpg")) or called in ("real_kill", "real_killpg"):
                target = node.args[0] if node.args else None
                own = isinstance(target, ast.Call) and isinstance(target.func, ast.Attribute) and target.func.attr in ("getpid", "getppid")
                if not own:
                    found.append(f"{name}:{node.lineno} {called}")
    check(found == [], f"a test signals a process by an ID it may not own: {found}")


def test_every_catchable_signal_is_blocked_for_the_whole_probe_and_the_mask_is_restored(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with linux_step(tmp_path, monkeypatch, reaper=False) as (step, table):
        seen: list[set[int]] = []
        waitpid = table.waitpid

        def wait(pid: int, options: int) -> tuple[int, int]:
            seen.append(signal.pthread_sigmask(signal.SIG_BLOCK, []))
            return waitpid(pid, options)

        monkeypatch.setattr(step.os, "waitpid", wait)
        before = signal.pthread_sigmask(signal.SIG_BLOCK, [])
        problem = step.subreaper_problem()
        after = signal.pthread_sigmask(signal.SIG_BLOCK, [])
    catchable = set(signal.valid_signals()) - {signal.SIGKILL, signal.SIGSTOP}
    check(problem is not None and seen, f"the probe did not wait: {problem} {seen}")
    check(
        all(catchable <= mask for mask in seen), f"a catchable signal was not blocked during a wait of the probe: {[sorted(catchable - mask) for mask in seen]}"
    )
    check(after == before, f"the mask was not restored: {sorted(before)} {sorted(after)}")


def test_the_processes_of_the_probe_run_with_no_signal_blocked(monkeypatch: pytest.MonkeyPatch) -> None:
    """C and G of the probe are real forks of the program's own code. The step blocks every catchable signal before the first fork, and each of them unblocks
    in its own code, so a signal sent to it ends it at once. ``os._exit`` is wrapped to record the mask each has when it ends (the step calls it nowhere)."""
    step = load_step()
    read_end, write_end = os.pipe()
    exit_ = os._exit

    def recording_exit(code: int) -> NoReturn:
        os.write(write_end, (",".join(str(number) for number in sorted(signal.pthread_sigmask(signal.SIG_BLOCK, []))) + "\n").encode())
        exit_(code)

    monkeypatch.setattr(os, "_exit", recording_exit)
    try:
        with warnings.catch_warnings():  # a pytest process that other cases made multi-threaded warns at every fork
            warnings.simplefilter("ignore", DeprecationWarning)
            step.subreaper_problem()
        monkeypatch.undo()
        os.close(write_end)
        chunks: list[bytes] = []
        end = time.monotonic() + 10.0
        # to end of file: G, which waits for the step's close of the pipe, has written once the last holder is gone; bounded, so a holder that stays fails
        while time.monotonic() < end and select.select([read_end], [], [], max(0.0, end - time.monotonic()))[0] and (chunk := os.read(read_end, 4096)):
            chunks.append(chunk)
        masks = b"".join(chunks).decode().splitlines()
    finally:
        monkeypatch.undo()
        os.close(read_end)
    check(masks == ["", ""], f"the probe's two processes did not both end with no signal blocked: {masks}")


@LINUX_ONLY
@pytest.mark.parametrize("helper", [True, False], ids=["through-helper", "direct"])
def test_the_step_runs_only_when_started_through_the_subreaper_helper(tmp_path: Path, helper: bool) -> None:
    """The kernel case: started through services/hai/subreaper_exec.go the step is a subreaper after execve and runs its program; started directly it
    is not one, so it starts nothing and gives status 126."""
    code = code_folder(tmp_path)
    (code / "mode").write_text("0")
    arguments = ["-I", str(PROGRAM), "layer", "--cwd", str(code), "--", "build"]
    result = run_step(arguments, env=dict(os.environ), timeout=90) if helper else run_command(sys.executable, arguments, env=dict(os.environ), timeout=90)
    ran = (code / "started.json").exists()
    expected = (0, True) if helper else (126, False)
    check((result.returncode, ran) == expected, f"helper {helper}: {result.returncode} ran {ran} {result.stderr[-300:]!r}")


@pytest.mark.parametrize(("init", "parent", "cause"), [("systemd", 1, "PID 1 is 'systemd'"), ("docker-init", 7, "its parent is PID 7")])
def test_outside_a_container_namespace_of_its_own_the_step_says_so_and_stops_only_its_descendants(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], init: str, parent: int, cause: str
) -> None:
    """The namespace check fails, so the step says so after the program's output. A descendant left there is killed and fails the step, and a process
    that is not the step's descendant gets no signal."""
    with linux_step(tmp_path, monkeypatch, init=init, parent=parent) as (step, table):
        table.add(700, parent=1)
        status, stderr = run_ended(step, table, monkeypatch, capsys, tree=lambda: table.add(401, parent=LEADER, session=LEADER))
    check(cause in stderr and "descendants only" in stderr, f"the fallback is not named on standard error: {stderr!r}")
    check("SIGKILL" in table.sent(401) and not table.sent(700), f"the stop must reach the descendants and nothing else: {table.signals}")
    check(status == step.UNCONFIRMED_STATUS and "401" in stderr, f"a descendant left after the phase must fail the step: {status} {stderr!r}")


def test_a_refused_open_is_recorded_and_the_stop_reaches_every_other_child(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with linux_step(tmp_path, monkeypatch) as (step, table):
        table.reaper = True
        for pid in (600, 601, 602):
            table.add(pid)
        table.refuse[("open", 601)] = -1
        problem = step.stop_children(time.monotonic() + 1)
    check("SIGKILL" in table.sent(600) and "SIGKILL" in table.sent(602), f"a refused open stopped the cleanup: {table.signals} {problem}")
    check(problem is not None and "open of PID 601 was refused" in problem and "601" in problem.split(";")[0], f"the refusal is not named: {problem}")


def test_a_read_of_the_children_that_fails_is_named_and_the_stop_still_kills(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The first read shows 600 only; the next read is refused while 601 is still a child. The refusal is named and a later read still finds and kills 601."""
    with linux_step(tmp_path, monkeypatch) as (step, table):
        table.reaper = True
        table.add(600)
        table.add(601)
        table.hidden.add(601)
        table.hooks[("SIGKILL", 600)] = lambda: setattr(table, "children_broken", 1)
        problem = step.stop_children(time.monotonic() + 1)
        left = table.live()
    check("SIGKILL" in table.sent(600) and "SIGKILL" in table.sent(601) and left == [], f"a failed read abandoned a child: {table.signals} {left}")
    check(problem is not None and "could not be read" in problem, f"the failed read is not named: {problem}")


def test_a_process_descriptor_numbered_above_1024_is_watched_to_its_end(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, 1200), hard))
    try:
        with linux_step(tmp_path, monkeypatch, low=1100) as (step, table):
            table.reaper = True
            table.add(600)
            problem = step.stop_children(time.monotonic() + 1)
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
    check(problem is None and table.sent(600) == ["SIGKILL"], f"{problem} {table.signals}")


def test_every_refused_kill_stays_in_the_record_when_a_retry_succeeds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with linux_step(tmp_path, monkeypatch) as (step, table):
        table.reaper = True
        table.add(600)
        table.refuse[("SIGKILL", 600)] = 2
        problem = step.stop_children(time.monotonic() + 2)
    check(table.sent(600) == ["SIGKILL", "SIGKILL", "SIGKILL"], f"{table.signals}")
    check(problem is not None and "KILL of PID 600 was refused 2 times" in problem, f"a refused KILL left the record: {problem}")


def test_a_stop_that_never_sees_the_kernel_report_no_child_fails_at_its_deadline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every KILL is followed by a new child, so the kernel never reports that the step has no child before the deadline (the arrivals stop at three
    seconds). Each clock read takes 0.01 s on the stop's clock and each sleep its seconds, at least 0.01, so the result does not depend on the speed of the
    machine. The stop must go on until its one deadline, open no child at or past it and end with a failure that names the children it still had."""
    with linux_step(tmp_path, monkeypatch) as (step, table):
        table.reaper = True
        table.add(600)
        arrivals = iter(range(601, 100000))
        clock = [0.0]
        opens: list[float] = []
        pidfd_open = table.pidfd_open

        def advance(seconds: float = 0.01) -> float:
            clock[0] += max(seconds, 0.01)
            if clock[0] > 10:
                raise TimeoutError("the stop went on nine seconds past its deadline and never ended")
            return clock[0]

        def opened(pid: int) -> int:
            opens.append(clock[0])
            return pidfd_open(pid)

        def respawn() -> None:
            if clock[0] > 3:
                return
            pid = next(arrivals)
            table.add(pid)
            table.hooks[("SIGKILL", pid)] = respawn

        table.hooks[("SIGKILL", 600)] = respawn
        monkeypatch.setattr(step.os, "pidfd_open", opened, raising=False)
        monkeypatch.setattr(step, "time", SimpleNamespace(monotonic=advance, sleep=advance))
        problem = step.stop_children(1.0)
    check(problem is not None and "deadline" in problem and any(str(pid) in problem for pid in table.live()), f"{problem} {table.live()}")
    check(0.9 <= max(opens) < 1.0 <= clock[0] <= 1.1, f"the stop did not end at its deadline: last open at {max(opens):.2f} s, end at {clock[0]:.2f} s")


def test_a_stop_whose_deadline_has_come_opens_nothing_and_names_what_it_finds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The stop starts at its deadline. It opens no descriptor and waits for nothing past the deadline, the first pass included, so the stop is not
    confirmed and names the child it still has."""
    with linux_step(tmp_path, monkeypatch) as (step, table):
        table.reaper = True
        table.add(600)
        opens: list[int] = []
        pidfd_open = table.pidfd_open

        def counted(pid: int) -> int:
            opens.append(pid)
            return pidfd_open(pid)

        monkeypatch.setattr(step.os, "pidfd_open", counted, raising=False)
        problem = step.stop_children(time.monotonic() - 1)
    check(opens == [] and table.signals == [], f"the stop opened or signalled a child past its deadline: {opens} {table.signals}")
    check(problem is not None and "deadline" in problem and "600" in problem, f"a stop past its deadline reported success: {problem}")


@pytest.mark.parametrize(
    ("call", "first"), [("waitpid", False), ("open", False), ("open", True), ("read", True)], ids=["reap-loop", "kill-loop", "first-pass", "slow-read"]
)
def test_a_deadline_that_comes_inside_a_pass_of_the_stop_ends_it_before_the_next_kernel_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, call: str, first: bool
) -> None:
    """Each wait for a child (``reap-loop``) or each open of a child (``kill-loop``, ``first-pass``) takes 0.3 s on the stop's clock, or the read of the
    step's children takes 1.2 s (``slow-read``), as a slow scheduler can make it, and the stop has one second. 20 ended children wait to be reaped, the KILL
    of worker 600 hands its 20 children to the step, or the step already has 20 live children when the stop starts. The stop must not start a wait or an
    open, the first pass's included, at or past its deadline, and must fail naming the deadline (register m2 of rounds 1 and 2)."""
    with linux_step(tmp_path, monkeypatch) as (step, table):
        table.reaper = True
        clock = [0.0]
        calls: list[tuple[str, float, int]] = []
        waitpid, pidfd_open = table.waitpid, table.pidfd_open

        def timed(name: str, function: Callable[..., Any]) -> Callable[..., Any]:
            def wrapped(pid: int, *rest: int) -> Any:
                calls.append((name, clock[0], pid))
                if name == call:
                    clock[0] += 0.3
                return function(pid, *rest)

            return wrapped

        if not first:
            table.add(600)
        for pid in range(601, 621):
            table.add(pid, parent=None if first else 600)
            if call == "waitpid":
                table.end(pid)
        if call == "waitpid":
            table.end(600)
        reads = iter(range(10000))

        def monotonic() -> float:
            if next(reads, None) is None:
                raise TimeoutError("the stop read its clock 10000 times and never ended")
            return clock[0]

        own_children = step.own_children

        def slow_read() -> list[int]:
            if call == "read":
                clock[0] += 1.2
            return own_children()

        monkeypatch.setattr(step.os, "waitpid", timed("waitpid", waitpid))
        monkeypatch.setattr(step.os, "pidfd_open", timed("open", pidfd_open), raising=False)
        monkeypatch.setattr(step, "own_children", slow_read)
        monkeypatch.setattr(step, "time", SimpleNamespace(monotonic=monotonic, sleep=lambda seconds: monotonic()))
        problem = step.stop_children(1.0)
    late = [(name, at, pid) for name, at, pid in calls if at >= 1.0 and name == ("open" if call == "read" else call)]
    check(not late, f"the stop made kernel calls past its deadline: {late}")
    check(problem is not None and "deadline" in problem, f"a stop that ran out of time reported: {problem}")


def run_timed_out(
    step: ModuleType, table: ProcessTable, monkeypatch: pytest.MonkeyPatch, after: Callable[[], None] | None = None
) -> tuple[int, list[tuple[int, int | None]]]:
    """Run the step on a program, LEADER, that never ends by itself: its 0.1 s time limit sends TERM to its group, KILL comes 0.3 s later and the stop
    kills and reaps it. Group signals are recorded with the identity of the process that holds the group's ID when each is sent, never sent. ``after``
    runs once the step has returned, before its signal handlers are put back. Return the status and the recorded signals."""
    clock = [0.0]
    groups: list[tuple[int, int | None]] = []

    def started(target: str, arguments: list[str], mask: set[int]) -> int:
        table.add(LEADER, session=LEADER)
        return LEADER

    monkeypatch.setattr(step, "start", started)
    monkeypatch.setattr(step, "signal_group", lambda group, number: groups.append((group, table.identity.get(group))))
    monkeypatch.setattr(step, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=lambda seconds: clock.__setitem__(0, clock[0] + seconds)))
    monkeypatch.setattr(step, "KILL_GRACE_SECONDS", 0.3)
    handlers = {number: signal.getsignal(number) for number in step.FORWARDED}
    try:
        status = step.main(["layer", "--timeout", "0.1"])
        if after is not None:
            after()
    finally:
        for number, handler in handlers.items():
            signal.signal(number, handler)
    return status, groups


@pytest.mark.parametrize("moment", ["program-reaped", "before-stop-reap", "after-stop-reap", "no-child-left", "after-return"])
def test_a_signal_at_any_point_of_the_stop_never_reaches_a_group_the_step_does_not_hold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], moment: str
) -> None:
    """A real TERM reaches the step at one point of its end: just after its wait for the program reaped the program (``program-reaped``), just before or
    just after the stop reaps the timed-out program, when the kernel reports no child left, or after the step returned. Once the program is reaped, its
    process ID is given to an unrelated process outside the step's tree, which then holds the number of the old group. Every group signal the step sends
    must reach the program's own group while the step still holds its unreaped leader, never the unrelated process (register m1 of round 1)."""
    with linux_step(tmp_path, monkeypatch, init="systemd") as (step, table):
        moments: list[str] = []
        waitpid = table.waitpid

        def term(reuse: bool) -> None:
            moments.append(moment)
            if reuse and LEADER not in table.identity:
                table.add(LEADER, parent=1)
            # To this thread, not to the process: a library's own thread can take a signal that this thread holds back and deliver it after the step.
            signal.raise_signal(signal.SIGTERM)

        def watched(pid: int, options: int) -> tuple[int, int]:
            if moment == "before-stop-reap" and pid == -1 and LEADER in table.zombies and not moments:
                term(reuse=False)
            done = waitpid(pid, options)
            if done[0] == LEADER and (moment == "program-reaped" or (moment == "after-stop-reap" and pid == -1)):
                term(reuse=True)
            return done

        monkeypatch.setattr(step.os, "waitpid", watched)
        leader = table.processes + len(PROBE) + 1  # the identity the table gives the program, the next process it adds after the probe's two
        if moment == "no-child-left":
            table.on_echild = lambda: None if moments else term(reuse=True)
        if moment == "program-reaped":
            groups: list[tuple[int, int | None]] = []
            monkeypatch.setattr(step, "signal_group", lambda group, number: groups.append((group, table.identity.get(group))))
            status, _ = run_ended(step, table, monkeypatch, capsys)
        else:
            status, groups = run_timed_out(step, table, monkeypatch, after=(lambda: term(reuse=True)) if moment == "after-return" else None)
    check(moments == [moment], f"the signal was not delivered at {moment}: {moments}")
    check(all(identity == leader for _, identity in groups), f"{moment}: a group signal reached a process the step does not hold: {groups}")
    check(status in (step.TIMEOUT_STATUS, 0, 128 + signal.SIGTERM), f"{moment}: status {status}")


# The deadline entrypoint of every finite job; under it, it is the step's parent and container init is its parent (orchestration/launcher.py).
DEADLINE_RUN = "/opt/hai/deadline_run"
WRAPPER = 50


@pytest.mark.parametrize(
    ("program", "grandparent", "init", "container"),
    [
        (DEADLINE_RUN, 1, "docker-init", True),
        (DEADLINE_RUN, 7, "docker-init", False),
        ("/opt/venv/bin/python", 1, "docker-init", False),
        (DEADLINE_RUN, 1, "systemd", False),
    ],
)
def test_the_deadline_entrypoint_as_parent_keeps_the_container_stop_and_is_never_signalled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], program: str, grandparent: int, init: str, container: bool
) -> None:
    """The step's parent is PID 50. Only when that is the deadline entrypoint, a child of PID 1, and PID 1 is the container init does the step own the
    container; otherwise it says so after the program's own output. Either way a worker the program left is killed and fails the step, and the entrypoint,
    PID 1, the step and a process that is not the step's descendant get no signal."""
    with linux_step(tmp_path, monkeypatch, init=init, parent=WRAPPER) as (step, table):
        table.add(WRAPPER, parent=grandparent, name="deadline_run", program=program)
        table.add(700, parent=1)
        status, stderr = run_ended(step, table, monkeypatch, capsys, "the program's own line\n", tree=lambda: table.add(600, parent=LEADER))
    check(not table.sent(WRAPPER) and not table.sent(1) and not table.sent(table.step), f"the entrypoint, PID 1 or the step got a signal: {table.signals}")
    check(
        status == step.UNCONFIRMED_STATUS and "600" in stderr and "SIGKILL" in table.sent(600) and not table.sent(700), f"{status} {stderr!r} {table.signals}"
    )
    lines = stderr.splitlines()
    check(lines[:1] == ["the program's own line"], f"the step wrote before the program: {stderr!r}")
    notes = [line for line in lines if "descendants only" in line]
    if container:
        check(notes == [], f"the container stop fell back: {stderr!r}")
        return
    check(len(notes) == 1 and lines.index(notes[0]) > 0, f"the fallback note is not after the program's output: {stderr!r}")


def sealed_copy(folder: Path) -> tuple[str, str, dict[str, Any]]:
    """A sealed DuckDB file with its marker row, the marker the caller expects and the completion record the caller checks against."""
    duckdb = pytest.importorskip("duckdb")
    pins = json.dumps({"bronze": "pinned"})
    marker = {
        "dbt_invocation_id": "invocation",
        "run_id": "run_1",
        "dbt_tree_sha256": "b" * 64,
        "bronze_pins_sha256": hashlib.sha256(pins.encode()).hexdigest(),
    }
    sealed = folder / "build.duckdb"
    connection = duckdb.connect(str(sealed))
    connection.execute(
        "create table int_silver_build_marker (dbt_invocation_id varchar, git_revision varchar, run_id varchar, dbt_tree_sha256 varchar,"
        " bronze_pins_sha256 varchar, pins_json varchar)"
    )
    row = [marker["dbt_invocation_id"], "c" * 40, marker["run_id"], marker["dbt_tree_sha256"], marker["bronze_pins_sha256"], pins]
    connection.execute("insert into int_silver_build_marker values (?, ?, ?, ?, ?, ?)", row)
    connection.close()
    data = sealed.read_bytes()
    return str(sealed), json.dumps(marker), {"sha256": hashlib.sha256(data).hexdigest(), "size": len(data)}


@pytest.mark.parametrize(("parent", "program"), [(WRAPPER, DEADLINE_RUN), (WRAPPER, "/opt/venv/bin/python"), (1, "")])
def test_the_sealed_readers_check_stays_the_first_line_of_standard_error_under_the_deadline_entrypoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], parent: int, program: str
) -> None:
    """The launcher runs a sealed reader as deadline_run, then the step, then the reader. The real check of provenance.py prints its result on the first
    line of standard error, and the caller's own acceptance reads it there. Whether the step owns the container or not, nothing it writes may come before
    that line or after it on this path, and the caller accepts the check of a matching file."""
    sealed, marker, completion = sealed_copy(tmp_path)
    with linux_step(tmp_path, monkeypatch, parent=parent) as (step, table):
        if program:
            table.add(WRAPPER, parent=1, name="deadline_run", program=program)
        arguments = [str(PROVENANCE), sealed, completion["sha256"], marker, "duckdb", "-csv", "-c", "select 42"]
        status, stderr = run_ended(step, table, monkeypatch, capsys, target="sealed_read", arguments=arguments)
    found = provenance.accepted_check(SimpleNamespace(stderr=stderr, stdout="", exit_code=status, ok=status == 0), completion)
    check(status == 0 and found["sha256"] == completion["sha256"], f"{status} {stderr!r}")
    check(len(stderr.splitlines()) == 1 and "task_step" not in stderr, f"the step wrote on the reader's standard error: {stderr!r}")


def test_a_linux_run_without_a_named_helper_folder_builds_the_helper_once(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A pytest run on Linux needs no preparation: the subreaper helper is built on first use. A named folder is taken as it is."""
    monkeypatch.setattr(support, "sys", SimpleNamespace(platform="linux", executable=sys.executable))
    monkeypatch.setenv("HAI_SUBREAPER_EXEC_DIR", str(tmp_path))
    check(subreaper_exec_folder() == tmp_path and not list(tmp_path.iterdir()), "a named folder is taken and nothing is built in it")
    monkeypatch.delenv("HAI_SUBREAPER_EXEC_DIR")
    folder = subreaper_exec_folder()
    check(folder is not None and (folder / "subreaper_exec").read_bytes()[:4] == b"\x7fELF", f"{folder} holds a Linux build of the helper")
    check(folder == subreaper_exec_folder(), "a second use builds nothing")


def test_the_sealed_readers_check_stays_the_first_line_through_the_deadline_entrypoint_program(tmp_path: Path) -> None:
    """The launcher's process chain as programs: the deadline entrypoint (its Python reference, deadline_run.py, which keeps the contract of the image's
    Go program) starts the step with ``sealed_read``, the real check of provenance.py runs on a matching DuckDB file, then a stand-in reader. On Linux the
    entrypoint is not PID 1's child here, so the step does not own the container, stops its own descendants only and writes no note on this path; on macOS
    it has no namespace check and stops the reader's session. Either way the caller's own acceptance finds the check on the first line of standard error,
    and the status is the reader's."""
    sealed, marker, completion = sealed_copy(tmp_path)
    folder = tmp_path / "image"
    folder.mkdir()
    prepare(folder)
    # On Linux the entrypoint starts the step through the subreaper helper, as /opt/hai/deadline_run does in the image (tests/support.py run_step).
    helper_folder = subreaper_exec_folder()
    helper = [] if helper_folder is None else [str(helper_folder / "subreaper_exec")]
    command = [str(DEADLINE_RUN_REFERENCE), *helper, sys.executable, "-I", str(folder / "task_step.py"), "sealed_read", "--", str(PROVENANCE), sealed]
    environment = {**os.environ, "HAI_DEADLINE_UTC": str(time.time() + 60)}
    result = run_command(sys.executable, ["-I", *command, completion["sha256"], marker, "duckdb"], cwd=folder, env=environment, timeout=90)
    found = provenance.accepted_check(SimpleNamespace(stderr=result.stderr, stdout=result.stdout, exit_code=result.returncode, ok=False), completion)
    check(result.returncode == 5 and found["sha256"] == completion["sha256"], f"{result.returncode} {result.stderr!r}")
    check(result.stderr.splitlines()[1:] == ["reader ran"], f"the step wrote on the reader's standard error: {result.stderr!r}")
