"""``services/analytics/ui.py`` runs the DuckDB UI in an image with no shell: it starts the relay and the DuckDB shell and ends both together.

Every case loads the real script, points its two commands at stand-ins and runs it in a child Python. The shell stand-in reports whether its standard input
stayed open. The driver reports whether the script left a child that it had not reaped. The real DuckDB shell, the relay and the image are not started here.
"""

from __future__ import annotations

import importlib.util
import os
import sys
import time
from pathlib import Path

import pytest

from scripts.process import run_command
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "services" / "analytics" / "ui.py"
# Each stand-in ends by itself after 20 seconds, so a case that the script gets wrong cannot hang.
RELAY = """
import pathlib, signal, sys, time
folder = pathlib.Path(__file__).parent
mode = (folder / "mode").read_text()
if mode == "relay ends":
    sys.exit(5)
if mode in ("both ignore term", "interrupted"):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
time.sleep(20)
"""
SHELL = """
import os, pathlib, select, signal, sys, time
folder = pathlib.Path(__file__).parent
mode = (folder / "mode").read_text()
if mode in ("ignores term", "both ignore term", "interrupted"):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
ready, _, _ = select.select([sys.stdin], [], [], 0.5)
(folder / "stdin").write_text("ended" if ready and not os.read(0, 1) else "open")
if mode == "shell ends":
    sys.exit(3)
if mode in ("terminated", "ignores term", "both ignore term"):
    os.kill(os.getppid(), signal.SIGTERM)
if mode == "interrupted":
    os.kill(os.getppid(), signal.SIGINT)
time.sleep(20)
(folder / "ran_to_its_end").touch()
"""
GRACE_AND_MARGIN_SECONDS = 12.0


@pytest.mark.parametrize(
    ("mode", "expected"),
    [
        ("shell ends", "3, no child left"),
        ("relay ends", "5, no child left"),
        ("terminated", "143, no child left"),
        ("ignores term", "143, no child left"),
        ("both ignore term", "143, no child left"),
        ("interrupted", "130, no child left"),
        ("missing", "not found, no child left"),
    ],
)
def test_the_two_programs_end_together(tmp_path: Path, mode: str, expected: str) -> None:
    (tmp_path / "relay.py").write_text(RELAY)
    (tmp_path / "shell.py").write_text(SHELL)
    (tmp_path / "mode").write_text(mode)
    started = time.monotonic()
    result = run_command(sys.executable, ["-m", "tests.test_analytics_ui", str(tmp_path), mode], cwd=ROOT, timeout=60)
    elapsed = time.monotonic() - started
    check(result.stdout.strip() == expected, f"{mode}: {result.stdout!r} {result.stderr!r}")
    check(
        elapsed < GRACE_AND_MARGIN_SECONDS,
        f"{mode}: the script stayed {elapsed:.1f} seconds, past its 1 second grace: a program that ignores TERM must get KILL",
    )
    check(not (tmp_path / "ran_to_its_end").exists(), f"{mode}: the DuckDB shell stand-in was not stopped")
    if mode == "shell ends":
        check((tmp_path / "stdin").read_text() == "open", "the DuckDB shell must never read the end of its input")


def drive(folder: str, mode: str) -> str:
    """The child Python of a case: run ``main`` on the stand-ins in ``folder`` and say whether it left a child that it had not reaped."""
    spec = importlib.util.spec_from_file_location("ui", SCRIPT)
    if spec is None or spec.loader is None:
        raise FileNotFoundError(SCRIPT)
    ui = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ui)
    shell = f"{folder}/missing" if mode == "missing" else sys.executable
    vars(ui).update(RELAY=[sys.executable, f"{folder}/relay.py"], SHELL=[shell, f"{folder}/shell.py"], STOP_SECONDS=1.0)
    try:
        code = str(ui.main())
    except FileNotFoundError:
        code = "not found"
    try:
        os.waitpid(-1, os.WNOHANG)
    except ChildProcessError:
        return f"{code}, no child left"
    return f"{code}, a child left"


if __name__ == "__main__":
    sys.stdout.write(drive(sys.argv[1], sys.argv[2]))
