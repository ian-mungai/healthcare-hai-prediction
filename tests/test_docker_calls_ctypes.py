"""The docker_calls check refuses every import of ctypes, in every file and in every form: no file of the repository may reach the C library's process
functions. The step program (services/hai/task_step.py) is no exception: the child subreaper is set by /opt/hai/subreaper_exec before the step starts."""

import ast
from pathlib import Path

import pytest

from scripts.process import run_command
from scripts.quality import docker_calls
from tests.support import check

STEP = "services/hai/task_step.py"
PRCTL = """import ctypes
import os

PR_SET_CHILD_SUBREAPER = 36


def subreaper() -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(ctypes.c_int(PR_SET_CHILD_SUBREAPER), ctypes.c_ulong(1), ctypes.c_ulong(0), ctypes.c_ulong(0), ctypes.c_ulong(0)) != 0:
        number = ctypes.get_errno()
        raise OSError(number, os.strerror(number))
"""


def ctypes_findings(path: str, source: str) -> list[str]:
    model = docker_calls.FileModel(path, ast.parse(source))
    return [finding.problem for finding in docker_calls.Checker({path: model}).findings(model) if "ctypes" in finding.problem]


@pytest.mark.parametrize(
    ("path", "source"),
    [
        (STEP, PRCTL),
        (STEP, "import ctypes\n"),
        (STEP, "from ctypes import CDLL\n"),
        (STEP, "import ctypes.util\n"),
        ("services/hai/other_step.py", PRCTL),
        ("scripts/lakehouse/any_module.py", "import ctypes as c\n"),
    ],
    ids=["former-prctl-call-in-step", "plain-import-in-step", "from-import-in-step", "submodule-in-step", "prctl-call-elsewhere", "alias-elsewhere"],
)
def test_every_ctypes_import_is_a_finding_in_every_file(path: str, source: str) -> None:
    found = ctypes_findings(path, source)
    check(found == ["ctypes is imported. It can call the C library's process functions"], f"{path}: {found}")


# The forms a hook or a person can name one file in: relative to the repository root, with a leading "./" and absolute.
NAME_FORMS = {"relative": lambda root, path: path, "dot": lambda root, path: f"./{path}", "absolute": lambda root, path: str(root / path)}


@pytest.mark.parametrize("source", ["from ctypes import CDLL\n", 'LIBRARY = __import__("ctypes").CDLL(None)\n'], ids=["statement", "run-time-import"])
@pytest.mark.parametrize("form", sorted(NAME_FORMS))
@pytest.mark.parametrize("path", [*sorted(docker_calls.EXEMPT), "scripts/lakehouse/any_module.py"])
def test_the_files_exempt_from_the_call_rules_still_may_not_import_ctypes(tmp_path: Path, path: str, form: str, source: str) -> None:
    """The launcher, the process helper and the reference deadline entrypoint are exempt from the process-start rules, never from this one: the public
    ``check`` names a ctypes import in each of them, as in any other file, however the file is named."""
    run_command("git", ["init", "-q", str(tmp_path)], timeout=60, check=True)
    (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
    (tmp_path / path).write_text(f"import os\n{source}")
    found = [finding.problem for finding in docker_calls.check([NAME_FORMS[form](tmp_path, path)], tmp_path) if "ctypes" in finding.problem]
    check(found == ["ctypes is imported. It can call the C library's process functions"], f"{path} ({form}): {found}")


@pytest.mark.parametrize("form", sorted(NAME_FORMS))
@pytest.mark.parametrize("path", [*sorted(docker_calls.EXEMPT), "scripts/lakehouse/any_module.py"])
def test_a_file_is_judged_by_the_same_rules_however_it_is_named(tmp_path: Path, path: str, form: str) -> None:
    """A Docker call is allowed in the exempt files and a finding in any other file, whichever form names the file."""
    run_command("git", ["init", "-q", str(tmp_path)], timeout=60, check=True)
    (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
    (tmp_path / path).write_text('import subprocess\n\nsubprocess.run(["docker", "ps"], check=True)\n')
    found = [finding.problem for finding in docker_calls.check([NAME_FORMS[form](tmp_path, path)], tmp_path)]
    check(bool(found) == (path not in docker_calls.EXEMPT), f"{path} ({form}): {found}")
