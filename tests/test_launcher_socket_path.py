"""The launcher refuses a registry whose socket path the system cannot hold, through its real command line."""

from __future__ import annotations

import json
import os
import shutil
import socket
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest

from orchestration import launcher
from scripts.process import run_command
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
PRINTED_LIMIT = "bytes; the system allows"


@pytest.fixture
def short_folder() -> Iterator[Path]:
    """A folder at a short path, so a case can reach every length around the limit."""
    folder = Path(tempfile.mkdtemp(prefix="sock_", dir="/tmp")).resolve()
    yield folder
    shutil.rmtree(folder)


def registry_with_socket_path(folder: Path, length: int) -> Path:
    """A test registry below ``folder`` whose socket path has ``length`` bytes. The last folder name holds a two-byte letter."""
    name = "é" + "r" * (length - len(os.fsencode(folder / "launcher.sock")) - 1 - len("é".encode()))
    registry = folder / name
    registry.mkdir()
    (registry / "launcher_test.json").write_text(json.dumps({"docker_socket": str(folder / "absent")}))
    return registry


def binds(path: Path) -> bool:
    """Whether the system itself takes the path for a socket."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
        try:
            probe.bind(str(path))
        except OSError:
            return False
    path.unlink()
    return True


def test_the_limit_is_the_one_of_the_system(short_folder: Path) -> None:
    """For each length around the limits of macOS (103) and Linux (107), the check agrees with a real bind."""
    answers = {}
    for length in range(98, 113):
        path = registry_with_socket_path(short_folder, length) / "launcher.sock"
        check(len(os.fsencode(path)) == length, f"the case builds a path of {length} bytes")
        answers[length] = (binds(path), launcher.socket_path_problem(path) == "")
    check(all(real == found for real, found in answers.values()), f"the check agrees with the system: {answers}")
    check({real for real, _ in answers.values()} == {True, False}, "the lengths reach both sides of the limit")


@pytest.mark.parametrize("command", [["serve"], ["status"], ["shutdown", "--owner"]])
def test_a_long_path_is_refused_with_its_cause(short_folder: Path, command: list[str]) -> None:
    """The launcher and its client exit 3, name the path, its length and what to do, and start nothing."""
    registry = registry_with_socket_path(short_folder, 140)
    done = run_command(sys.executable, ["-m", "orchestration.launcher", "--test-registry", str(registry), *command], cwd=ROOT, timeout=60)
    check(done.returncode == launcher.REFUSED_EXIT, f"exit {launcher.REFUSED_EXIT}, got {done.returncode}: {done.stderr[-400:]}")
    for part in (str(registry / "launcher.sock"), f"140 {PRINTED_LIMIT}", "shorter folder path"):
        check(part in done.stderr, f"the message holds {part!r}: {done.stderr[-400:]}")
    check("Traceback" not in done.stderr, "the refusal is no traceback")
    left = {entry.name for entry in registry.iterdir()} & {"launcher.sock", "launcher.log", "launcher.lock"}
    check(not left, f"no launcher started: {left}")


def test_a_client_that_starts_nothing_gets_the_same_refusal(short_folder: Path) -> None:
    """A client with ``start=False`` names the cause too, not a launcher that is not running, and its error does not count as a lost connection."""
    registry = registry_with_socket_path(short_folder, 140)
    before = {entry.name for entry in registry.iterdir()}
    client = launcher.load_client(str(registry), start=False)
    with pytest.raises(launcher.ClientError, match="shorter folder path") as refused:
        client.connect(5)
    check(refused.value.code == "socket_path" and not refused.value.transport, f"the code is {refused.value.code}")
    started = ({entry.name for entry in registry.iterdir()} - before) & {"launcher.sock", "launcher.log", "launcher.lock"}
    check(not started, f"no launcher started: {started}")
