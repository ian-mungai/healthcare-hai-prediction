"""The checks that read Python source read a module in the encoding it declares, as Python does, and refuse one that Python cannot read."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from scripts.process import run_command
from scripts.quality import docker_calls, launcher_inputs, repo_checks, typecheck
from scripts.quality.container_imports import Bind, Container, Entry, ImportGraph
from tests.support import check
from tests.test_manifest_reads import REFUSED_ENCODINGS, VALID_ENCODINGS, module_tree

DOCKER_CALL = 'subprocess.run(["docker", "ps"], check=True)'
DOCKER_BODY = f"import subprocess\n\n{DOCKER_CALL}\n"
IMPORT = "import pkg.helper"
IMPORT_BODY = f'NAME = "data/listed.json"\n{IMPORT}\n'
UNREADABLE = "cannot be read as Python source"
# Modules whose bytes decode but that Python does not parse, each with the line it cannot read.
UNPARSED = {
    "a Latin-1 module with a null byte": (b"# coding: latin-1\n# qwz\xe9\nX = 1\n\x00\n", 4),
    "a UTF-16 declaration on single byte text": (b"# coding: utf-16\nX = 11\n", 1),
    "a syntax error": (b"X = 1\ndef (:\n", 2),
}


def line_of(data: bytes, code: str) -> int:
    """The number of the line that holds ``code``, with CR, LF and CRLF as line ends."""
    lines = data.replace(b"\r\n", b"\n").replace(b"\r", b"\n").split(b"\n")
    return next(number for number, line in enumerate(lines, 1) if code.encode() in line)


def docker_findings(root: Path, files: dict[str, bytes], *named: str) -> list[str]:
    run_command("git", ["init", "-q", str(root)], timeout=60, check=True)
    module_tree(root, files)
    return [f"{finding.location}: {finding.problem}" for finding in docker_calls.check(list(named), root)]


def container_findings(root: Path, data: bytes) -> list[str]:
    module_tree(root, {"pkg/job.py": data, "pkg/helper.py": b""})
    container = Container("job", (Bind("pkg/job.py", "/code/pkg/job.py"),), ("/code",), Entry("pkg.job"), "compose.yaml")
    return [f"{item.path}:{item.line}: {item.name}" for item in ImportGraph(root, {"pkg/job.py", "pkg/helper.py"}, container, {"pkg"}, {}).check()]


def launcher_closure(root: Path, data: bytes) -> dict[str, str]:
    files = {"entry.py": data, "pkg/helper.py": b"", "data/listed.json": b"{}"}
    module_tree(root, files)
    why: dict[str, str] = launcher_inputs.compute(root, set(files), ["entry.py"], [])["why"]
    return why


def mypy_commands(root: Path, data: bytes) -> object:
    run_command("git", ["init", "-q", str(root)], timeout=60, check=True)
    module_tree(root, {"app.py": data})
    with pytest.MonkeyPatch.context() as patch:
        patch.chdir(root)
        return repo_checks.mypy_commands()


def pending_importers(root: Path, data: bytes) -> dict[str, str]:
    module_tree(root, {"app.py": data, "pkg/helper.py": b""})
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(typecheck, "ROOT", root)
        return typecheck.pending_by_import({"app.py", "pkg/helper.py"}, {"pkg/helper.py": {"reason": "planted"}})


READERS: dict[str, tuple[Callable[[Path, bytes], object], str]] = {
    "container_imports": (container_findings, "pkg/job.py"),
    "launcher_inputs": (launcher_closure, "entry.py"),
    "repo_checks": (mypy_commands, "app.py"),
    "typecheck": (pending_importers, "app.py"),
}


@pytest.mark.parametrize("variant", sorted(VALID_ENCODINGS))
def test_each_check_reads_a_module_in_the_encoding_it_declares(variant: str, tmp_path: Path) -> None:
    encode = VALID_ENCODINGS[variant]
    calls, imports = encode(DOCKER_BODY), encode(IMPORT_BODY)
    found = docker_findings(tmp_path / "docker", {"scripts/job.py": calls}, "scripts/job.py")
    check(len(found) == 1 and found[0].startswith(f"scripts/job.py:{line_of(calls, DOCKER_CALL)}: "), f"docker_calls: {found}")
    mounted = container_findings(tmp_path / "container", imports)
    check(mounted == [f"pkg/job.py:{line_of(imports, IMPORT)}: pkg.helper"], f"container_imports: {mounted}")
    why = launcher_closure(tmp_path / "launcher", imports)
    check(why.get("pkg/helper.py") == "imports pkg.helper in entry.py" and "data/listed.json" in why, f"launcher_inputs: {why}")
    pending = pending_importers(tmp_path / "typecheck", imports)
    check(pending.get("app.py") == "imports a pending module: pkg/helper.py", f"typecheck: {pending}")


@pytest.mark.parametrize("variant", sorted(REFUSED_ENCODINGS))
def test_each_check_refuses_a_module_that_python_cannot_read(variant: str, tmp_path: Path) -> None:
    data = REFUSED_ENCODINGS[variant](IMPORT_BODY)
    line = line_of(data, "qwz") if b"qwz" in data else 1
    found = docker_findings(tmp_path / "docker", {"scripts/job.py": data}, "scripts/job.py")
    check(len(found) == 1 and found[0].startswith(f"scripts/job.py:{line}: ") and UNREADABLE in found[0], f"docker_calls: {found}")
    for name, (read, path) in READERS.items():
        with pytest.raises(ValueError, match=f"^{path}:{line}: {UNREADABLE}$"):
            read(tmp_path / name, data)


@pytest.mark.parametrize("encoding", ["no-such-encoding", "undefined", "rot13"])
@pytest.mark.parametrize("ending", [b"\n", b"\r", b"\r\n"], ids=["LF", "CR", "CRLF"])
def test_a_refused_declaration_on_the_second_line_is_reported_there(encoding: str, ending: bytes, tmp_path: Path) -> None:
    data = ending.join([b"#!/usr/bin/env python3", f"# coding: {encoding}".encode(), b"X = 1", b""])
    for name, (read, path) in READERS.items():
        with pytest.raises(ValueError, match=f"^{path}:2: {UNREADABLE}$"):
            read(tmp_path / name, data)


@pytest.mark.parametrize("variant", sorted(UNPARSED))
def test_each_check_names_the_file_and_the_line_of_a_module_that_does_not_parse(variant: str, tmp_path: Path) -> None:
    data, line = UNPARSED[variant]
    found = docker_findings(tmp_path / "docker", {"scripts/job.py": data}, "scripts/job.py")
    check(len(found) == 1 and found[0].startswith(f"scripts/job.py:{line}: "), f"docker_calls: {found}")
    for name, (read, path) in READERS.items():
        with pytest.raises(ValueError, match=f"^{path}:{line}: "):
            read(tmp_path / name, data)


@pytest.mark.parametrize("broken", [b"def (:\n", b"# \xff\nX = 1\n"], ids=["a syntax error", "bytes that are not UTF-8"])
def test_the_docker_check_refuses_a_module_of_the_repository_that_it_cannot_read_whatever_file_is_named(broken: bytes, tmp_path: Path) -> None:
    """Wrappers of a process start are found over every module, so a module the check cannot read could hide one from the file it is asked about."""
    found = docker_findings(tmp_path, {"scripts/good.py": b"X = 1\n", "scripts/broken.py": broken, "scripts/process.py": broken}, "scripts/good.py")
    check([item.split(": ")[0] for item in found] == ["scripts/broken.py:1"], f"{found}")
    exempt = docker_findings(tmp_path, {}, "scripts/process.py")
    check("scripts/process.py:1" in [item.split(": ")[0] for item in exempt], f"an exempt file that is named: {exempt}")


def test_the_launcher_list_keeps_the_text_of_a_reviewed_line_in_its_encoding(tmp_path: Path) -> None:
    """A Latin-1 byte 0x85 ends no line of Python source, although it is a line end of a decoded text."""
    line = 'NAME = "data/listed.json"  # qwz\u00e9'
    module_tree(tmp_path, {"entry.py": f"# coding: latin-1\n# one\u0085two\n{line}\n".encode("latin-1"), "data/listed.json": b"{}"})
    ignored = [{"module": "entry.py", "text": "data/listed.json", "why": "planted"}]
    found = launcher_inputs.compute(tmp_path, {"entry.py", "data/listed.json"}, ["entry.py"], [], ignored)["ignored"]
    check(found == {("entry.py", "data/listed.json"): [line]}, f"{found}")
