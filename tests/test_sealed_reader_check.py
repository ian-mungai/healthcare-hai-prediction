"""A reader of a sealed run is the ``sealed_read`` target of the step program: it checks the mounted copy, then runs the reader only if the check passed.

The quality and analytics images have no shell. ``services/hai/sealed_check.py`` only checks (it starts no program) and the step program,
``services/hai/task_step.py``, is the one program that starts and watches a child. The launcher starts a reader as ``python -I /opt/hai/task_step.py sealed_read
-- CHECKER SEALED DIGEST MARKER READER...`` (``Renderer.SEALED_STEP``). The target starts only two readers, each from a fixed path of the image: ``duckdb`` and
``python -m scripts.lakehouse.silver_quality``. Every case runs the real program files with ``python -I``, as the container does, with a stand-in checker
script. A case that starts a reader swaps the two fixed paths of a copy of the step program for stand-ins. The real checker, DuckDB and the image are not
run here.
"""

from __future__ import annotations

import json
import os
import signal
import sys
from pathlib import Path

from orchestration.launcher import Renderer, RenderInput
from scripts.lakehouse import provenance
from scripts.process import CompletedProcess
from tests.start_probe import probe_copy
from tests.support import check, run_step

DUCKDB_PATH = "/opt/venv/bin/duckdb"
PYTHON_PATH = "/opt/venv/bin/python"
HAI = Path(__file__).resolve().parents[1] / "services" / "hai"
PROGRAM = HAI / "task_step.py"
CHECK = HAI / "sealed_check.py"

# The checker stand-in records its arguments, prints a check line first on standard error and ends with the status it is told to.
CHECKER = """
import json, sys
from pathlib import Path
Path("checker.json").write_text(json.dumps({"argv": sys.argv, "name": __name__}))
status, result = Path("checker_mode").read_text().split(maxsplit=1)
sys.stderr.write("check: " + result + "\\n")
sys.exit(int(status))
"""
READER = """
import json, os, signal, sys, time
from pathlib import Path
Path("reader.json").write_text(json.dumps({"argv": sys.argv, "args": sys.argv[1:]}))
sys.stderr.write("reader ran\\n")
if Path("reader_signal").exists():
    send = int(Path("reader_signal").read_text())
    signal.signal(send, lambda number, frame: (Path("signal.txt").write_text(str(number)), sys.exit(7)))
    os.kill(os.getppid(), send)
    time.sleep(30)
    sys.exit(9)
sys.exit(5)
"""
STAND_IN = f"#!{sys.executable}\n" + READER
QUALITY_ARGS = ["python", "-m", "scripts.lakehouse.silver_quality"]


def prepare(folder: Path, duckdb: Path | str | None = None, probe: tuple[str, int] | None = None) -> None:
    """Write the step program with its two fixed reader paths pointed at stand-ins of ``folder`` (the quality module is a stand-in package there), and the
    check program beside it, unchanged: the step program finds it next to itself."""
    stand_in = folder / "duckdb_stand_in"
    stand_in.write_text(STAND_IN)
    stand_in.chmod(0o755)
    module = folder / "scripts" / "lakehouse"
    module.mkdir(parents=True, exist_ok=True)
    (module / "silver_quality.py").write_text(READER)
    text = PROGRAM.read_text()
    quoted = (f'"{DUCKDB_PATH}"', f'"{PYTHON_PATH}"')
    check(all(text.count(path) == 1 for path in quoted), "each fixed reader path is a string of the program once")
    text = text.replace(quoted[0], repr(str(duckdb or stand_in))).replace(quoted[1], repr(sys.executable))
    (folder / "task_step.py").write_text(probe_copy(text, probe[0], probe[1], str(folder), str(folder / "ready")) if probe else text)
    (folder / "sealed_check.py").write_text(CHECK.read_text())
    (folder / "checker.py").write_text(CHECKER)
    (folder / "reader.py").write_text(READER)


def run_check(
    folder: Path,
    arguments: list[str],
    status: int = 0,
    result: str = "ok",
    extra_env: dict[str, str] | None = None,
    duckdb: Path | str | None = None,
    probe: tuple[str, int] | None = None,
) -> CompletedProcess[str]:
    """Run the step program as the container does, with a checker that ends with ``status`` after it printed ``result`` as its check."""
    prepare(folder, duckdb, probe)
    (folder / "checker_mode").write_text(f"{status} {result}")
    return run_step(["-I", "task_step.py", "sealed_read", "--", *arguments], cwd=folder, env={**os.environ, **(extra_env or {})}, timeout=60)


def checked(*reader: str) -> list[str]:
    return ["checker.py", "/workspace/sealed/build.duckdb", "a" * 64, '{"run_id":"r"}', *reader]


def test_a_passed_check_runs_duckdb_with_its_own_command(tmp_path: Path) -> None:
    result = run_check(tmp_path, checked("duckdb", "--sql", "select 1; $HOME"))
    check(result.returncode == 5, f"the reader's status must be the status of the container: {result.returncode} {result.stderr}")
    check(result.stderr.splitlines()[:2] == ["check: ok", "reader ran"], f"the check is the first line of standard error: {result.stderr!r}")
    checker = json.loads((tmp_path / "checker.json").read_text())
    expected = [
        "checker.py",
        "consume",
        "--sealed",
        "/workspace/sealed/build.duckdb",
        "--expected-sha256",
        "a" * 64,
        "--expected-marker",
        '{"run_id":"r"}',
        "--print-result",
    ]
    check(checker["argv"] == expected and checker["name"] == "__main__", f"the checker was started with {checker}")
    reader = json.loads((tmp_path / "reader.json").read_text())
    check(reader["args"] == ["--sql", "select 1; $HOME"], f"the reader must get its arguments unchanged: {reader}")


def test_a_passed_check_runs_the_quality_validation_with_its_own_command(tmp_path: Path) -> None:
    result = run_check(tmp_path, checked(*QUALITY_ARGS, "--suites", "/x; $HOME"))
    check(result.returncode == 5, f"{result.returncode} {result.stderr!r}")
    check(result.stderr.splitlines()[:2] == ["check: ok", "reader ran"], f"the check comes first: {result.stderr!r}")
    reader = json.loads((tmp_path / "reader.json").read_text())
    check(reader["args"] == ["--suites", "/x; $HOME"], f"the validation must get its arguments unchanged: {reader}")


def test_a_failed_check_stops_before_the_reader_with_the_checks_status(tmp_path: Path) -> None:
    for status in (3, 4):
        for reader in (["duckdb", "-readonly"], QUALITY_ARGS):
            result = run_check(tmp_path, checked(*reader), status, "differs")
            check(result.returncode == status and "check: differs" in result.stderr, f"{status}: {result.returncode} {result.stderr!r}")
            check(not (tmp_path / "reader.json").exists() and "reader ran" not in result.stderr, f"{status}: the reader ran after a failed check")


def test_any_other_reader_is_refused_with_a_message_and_status_126(tmp_path: Path) -> None:
    others = [
        [sys.executable, "reader.py"],
        ["sh", "-c", "echo ran"],
        ["/opt/venv/bin/duckdb", "-readonly"],
        ["python", "-c", "print(1)"],
        ["python", "-m", "other.module"],
        ["python", "-m"],
        ["python"],
        ["duckdb2"],
    ]
    # A refused reader's words come from the caller, so the message names none of them: each reader ends with a marker that must not reach standard error.
    marker = "caller_marker_7f3a"
    for reader in [[*words, marker] for words in others]:
        result = run_check(tmp_path, checked(*reader))
        check(result.returncode == 126 and "not a reader this program starts" in result.stderr, f"{reader}: {result.returncode} {result.stderr!r}")
        check(marker not in result.stderr, f"{reader}: the refusal echoed the caller's arguments: {result.stderr!r}")
        check(not (tmp_path / "reader.json").exists() and "reader ran" not in result.stderr, f"{reader}: a refused reader ran")
    result = run_check(tmp_path, checked())
    check(result.returncode == 126 and not (tmp_path / "reader.json").exists(), f"no reader: {result.returncode} {result.stderr!r}")


def test_a_missing_reader_program_ends_with_the_shells_status_127(tmp_path: Path) -> None:
    result = run_check(tmp_path, checked("duckdb"), duckdb=tmp_path / "no_such_program")
    check(result.returncode == 127 and "no_such_program" in result.stderr, f"{result.returncode} {result.stderr!r}")


def test_a_reader_whose_interpreter_is_missing_ends_with_the_shells_status_126(tmp_path: Path) -> None:
    """The kernel answers ENOENT for an executable script whose interpreter is missing, as for a missing program; the file exists, so the status is 126."""
    reader = tmp_path / "reader_without_interpreter"
    reader.write_text(f"#!{tmp_path}/no_such_interpreter\n")
    reader.chmod(0o755)
    result = run_check(tmp_path, checked("duckdb"), duckdb=reader)
    check(result.returncode == 126 and "reader_without_interpreter" in result.stderr, f"{result.returncode} {result.stderr!r}")


def test_a_reader_without_permission_ends_with_the_shells_status_126(tmp_path: Path) -> None:
    reader = tmp_path / "reader_without_permission"
    reader.write_text("#!/bin/sh\nexit 0\n")
    reader.chmod(0o644)
    result = run_check(tmp_path, checked("duckdb"), duckdb=reader)
    check(result.returncode == 126 and "reader_without_permission" in result.stderr, f"{result.returncode} {result.stderr!r}")


def test_the_reader_gets_sigterm_and_sigint_from_the_container_and_its_status_comes_back(tmp_path: Path) -> None:
    for name in ("SIGTERM", "SIGINT"):
        number = int(getattr(signal, name))
        (tmp_path / "reader_signal").write_text(str(number))
        result = run_check(tmp_path, checked("duckdb"))
        (tmp_path / "reader_signal").unlink()
        check(result.returncode == 7, f"{name}: {result.returncode} {result.stderr!r}")
        check((tmp_path / "signal.txt").exists(), f"{name}: the reader did not get the signal")
        (tmp_path / "signal.txt").unlink(missing_ok=True)


def test_a_reader_ended_by_a_signal_ends_the_container_with_128_plus_the_signal(tmp_path: Path) -> None:
    killer = tmp_path / "killer"
    killer.write_text(f"#!{sys.executable}\nimport os, signal\nos.kill(os.getpid(), signal.SIGKILL)\n")
    killer.chmod(0o755)
    result = run_check(tmp_path, checked("duckdb"), duckdb=killer)
    check(result.returncode == 128 + int(signal.SIGKILL), f"{result.returncode} {result.stderr!r}")


def test_the_step_program_names_the_two_fixed_readers_and_the_check_program_starts_nothing() -> None:
    text = PROGRAM.read_text()
    check(text.count(f'"{DUCKDB_PATH}"') == 1 and text.count(f'"{PYTHON_PATH}"') == 1, "the two fixed reader paths are named once")
    for path in (PROGRAM, CHECK):
        check("execvp" not in path.read_text() and "noqa" not in path.read_text(), f"{path.name}: no exec of a given command and no suppressed rule")
    check(not any(word in CHECK.read_text() for word in ("posix_spawn", "fork", "subprocess", "os.system", "exec")), "the check program starts no program")


def test_the_launcher_starts_the_reader_as_a_target_of_the_step_program_without_program_text() -> None:
    check(Renderer.SEALED_STEP == "/opt/hai/task_step.py", f"the launcher names the packaged program: {Renderer.SEALED_STEP!r}")


def test_the_launcher_starts_the_step_program_of_a_reader_through_the_subreaper_helper(tmp_path: Path) -> None:
    """The launcher puts /opt/hai/deadline_run before this entrypoint; the step must start through /opt/hai/subreaper_exec, which makes it the child
    subreaper and replaces itself with the step, or the step refuses to start the reader."""
    renderer = object.__new__(Renderer)
    renderer.checkout = tmp_path
    sealed = {provenance.VARIABLE_SEALED_SHA: "a" * 64, provenance.VARIABLE_SEALED_EXPECTED: '{"run_id":"r"}'}
    run = RenderInput("sealed_reader", "owner", "launch", 1, 0, "op", {}, 0, [], {}, {}, run_folder=tmp_path, provenance=sealed)
    entrypoint, command, _ = renderer.sealed_reader(run, ["duckdb"], ["-readonly"])
    expected = ["/opt/hai/subreaper_exec", "python", "-I", "/opt/hai/task_step.py", "sealed_read", "--"]
    check(entrypoint == expected and command[-2:] == ["duckdb", "-readonly"], f"the reader's entrypoint is {entrypoint} {command}")


def test_a_reader_argument_that_starts_with_a_dollar_sign_is_passed_as_written(tmp_path: Path) -> None:
    result = run_check(tmp_path, checked("duckdb", "$HOME", "$"), extra_env={"HOME": "/somewhere"})
    check(result.returncode == 5, f"{result.returncode} {result.stderr!r}")
    check(json.loads((tmp_path / "reader.json").read_text())["args"] == ["$HOME", "$"], "a reader argument is never expanded as a run variable")


def test_a_sealed_read_without_its_four_fixed_arguments_is_a_usage_error(tmp_path: Path) -> None:
    prepare(tmp_path)
    result = run_step(["-I", "task_step.py", "sealed_read", "--", "checker.py", "sealed"], cwd=tmp_path, env=dict(os.environ), timeout=60)
    check(result.returncode == 2 and not (tmp_path / "reader.json").exists(), f"{result.returncode} {result.stderr!r}")


def test_the_reader_gets_the_default_disposition_of_sigpipe_and_sigxfsz(tmp_path: Path) -> None:
    """Python ignores both signals and an ignored signal stays ignored in a program it starts: a reader that SIGPIPE ends, as it would end a shell's, must not
    carry on. The stand-in is a shell script that sends itself the signal and says so if it survives."""
    survivor = tmp_path / "survivor"
    survivor.write_text('#!/bin/sh\nkill -s "$1" $$\necho survived\nexit 0\n')
    survivor.chmod(0o755)
    for name in ("PIPE", "XFSZ"):
        result = run_check(tmp_path, checked("duckdb", name), duckdb=survivor)
        number = int(getattr(signal, f"SIG{name}"))
        check(result.returncode == 128 + number and "survived" not in result.stdout, f"{name}: {result.returncode} {result.stdout!r} {result.stderr!r}")


def test_a_stop_while_the_reader_starts_reaches_the_reader_and_leaves_no_orphan(tmp_path: Path) -> None:
    """The race of the earlier design: the stop arrives after the reader is spawned and before its process ID is recorded (tests/start_probe.py)."""
    stand_in = tmp_path / "stand_in"
    stand_in.write_text(
        f"#!{sys.executable}\nimport signal, sys, time\nfrom pathlib import Path\n"
        "signal.signal(signal.SIGTERM, lambda n, f: sys.exit(7))\nsignal.signal(signal.SIGINT, lambda n, f: sys.exit(7))\n"
        "Path('ready').touch()\ntime.sleep(4)\nsys.exit(99)\n"
    )
    stand_in.chmod(0o755)
    for name in ("SIGTERM", "SIGINT"):
        folder = tmp_path / name
        folder.mkdir()
        result = run_check(folder, checked("duckdb"), duckdb=stand_in, probe=("after_spawn", int(getattr(signal, name))))
        check(result.returncode == 7, f"{name}: the reader's status must come back: {result.returncode} {result.stderr[-300:]!r}")
        check((folder / "child.pid").exists() and not (folder / "outlived").exists(), f"{name}: the reader outlived the step program")
