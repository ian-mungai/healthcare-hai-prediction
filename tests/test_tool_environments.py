"""Each installer of a private tool environment in ``.tools`` builds it with the configured builder at its final path and links the tool's name to it.

Contract: ``current()`` of the SQLFluff, DVC and lint-tool installers is true only when the environment's own python reports the version that
``requires-python`` declares, its saved requirements equal the lock export and its tool reports the pinned version. ``install()`` builds the environment
with the one configured builder (``HAI_PYTHON_BUILDER``, else ``config/python_builder.txt``; never a python found on PATH) in ``<destination>-<16 hex>``,
named by its inputs, links the destination to it by one rename and removes the folder the old link named only after that. A failure before the switch
leaves the old link and folder byte for byte; a rerun with the same inputs changes nothing; a half-built folder is removed and built again.
"""

from __future__ import annotations

import functools
import http.client
import json
import os
import re
import shutil
import sys
import tempfile
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from orchestration import launcher
from scripts.ingestion import scope
from scripts.lakehouse import (
    bronze_consumer_columns,
    bronze_consumer_declare,
    dbt_disabled_nodes,
    dbt_package_archive,
    feature_columns,
    package_fixture,
    run_project_evaluator,
    run_staging_e2e,
)
from scripts.loopback_trickle import shaping_server
from scripts.process import CompletedProcess, SubprocessError, run_command
from scripts.quality import (
    check_tools,
    ci_changed_files,
    dbt_manifest_labels,
    install_dvc,
    install_lint_tools,
    install_sqlfluff,
    lint_sources,
    lint_tools,
    lock_env,
    model_metadata,
    python_version,
)
from scripts.quality.run_worktree_checks_e2e import PACKAGE_ENTRY, synthetic_archive
from tests.support import DIST_INFO_SCRIPT, ROOT, check
from tests.test_install_script import git

PROJECT = python_version.version()
OTHER = f"3.{int(PROJECT.split('.')[1]) - 1}"
REPORTS = {"project": (f"Python {PROJECT}.2", True), "other": (f"Python {OTHER}.9", False), "none": ("", False)}


def executable(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)


def environment(folder: Path, tool: str, pinned: str, reports: str) -> None:
    """A tool environment whose python prints ``reports`` for ``--version`` and whose ``bin/<tool>`` reports ``pinned``."""
    executable(folder / "bin/python", f"#!/bin/sh\n[ \"$1\" = --version ] && echo '{reports}'\nexit 0\n")
    executable(folder / "bin" / tool, f"#!/bin/sh\necho '{tool}, version {pinned}'\n")


@pytest.mark.parametrize("case", sorted(REPORTS))
def test_dvc_environment_of_another_python_is_not_current(tmp_path: Path, case: str) -> None:
    reports, expected = REPORTS[case]
    exports = tmp_path / "exports"
    lock_env.write_files("dvc", exports)
    destination = tmp_path / "dvc"
    environment(destination, "dvc", install_dvc.pinned_version("dvc", exports / "requirements.txt"), reports)
    for name in ("requirements.txt", "build_requirements.txt"):
        (destination / name).write_bytes((exports / name).read_bytes())
    found = install_dvc.current(exports / "requirements.txt", exports / "build_requirements.txt", destination)
    check(found is expected, f"{case}: a DVC environment whose python reports {reports!r} must be current only at Python {PROJECT}: {found}")


@pytest.mark.parametrize("case", sorted(REPORTS))
def test_sqlfluff_environment_of_another_python_is_not_current(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    reports, expected = REPORTS[case]
    destination = tmp_path / "sqlfluff"
    environment(destination, "sqlfluff", install_sqlfluff.pinned_version(), reports)
    (destination / "requirements.txt").write_text(lock_env.export_files("sqlfluff")["requirements.txt"])
    monkeypatch.setattr(install_sqlfluff, "DESTINATION", destination)
    found = install_sqlfluff.current()
    check(found is expected, f"{case}: a SQLFluff environment whose python reports {reports!r} must be current only at Python {PROJECT}: {found}")


@pytest.mark.parametrize("case", sorted(REPORTS))
@pytest.mark.parametrize("tool", install_lint_tools.TOOLS)
def test_lint_tool_environment_of_another_python_is_not_current(monkeypatch: pytest.MonkeyPatch, tool: str, case: str) -> None:
    reports, expected = REPORTS[case]
    entry = install_lint_tools.pinned(tool)
    with tempfile.TemporaryDirectory(prefix="hai_lint_env_") as folder:
        root = Path(folder)
        destination = root / ".tools" / tool
        environment(destination, Path(entry["executable"]).name, entry["version"], reports)
        executable(root / entry["executable"], f"#!/bin/sh\necho '{tool} {entry['version']}'\n")
        (destination / "requirements.txt").write_text(lock_env.export_files(entry["group"])["requirements.txt"])
        monkeypatch.setattr(install_lint_tools, "ROOT", root)
        found = install_lint_tools.current(tool, entry)
    check(found is expected, f"{tool} {case}: an environment whose python reports {reports!r} must be current only at Python {PROJECT}: {found}")


# Every installer builds its environment with the one configured builder (HAI_PYTHON_BUILDER, else config/python_builder.txt), never a python found on PATH
# and never the interpreter that runs the installer. The environment is built at its final path, ``<destination>-<16 hex>`` beside the destination, named by
# the hash of its inputs (the builder's path, the version it reports and the saved exports), and the destination becomes a link to it, switched by one
# rename; the folder the old link named is removed only after the switch. The builder and the caller are stand-in interpreters on disk, so the real venv
# and pip never run: for ``-m venv <folder>`` the builder makes ``<folder>/bin/python`` (it reports the version the case gives and logs every other call),
# a ``pyvenv.cfg`` whose home is the builder's folder, a ``bin/pip`` whose first line names ``<folder>/bin/python`` with a ``pip.record`` of its checksum
# (as pip's RECORD holds its hash), a ``bin/activate`` that sets VIRTUAL_ENV to the shell-quoted folder (as CPython 3.13 writes it) and each tool program.
# PATH holds only links to the system programs the stand-ins use (and, in the PATH cases, a decoy python3.X), so the host's own python and pip are never
# reached. Every environment lives under a folder whose name holds an apostrophe.
BUILDER = r"""#!/bin/sh
[ "$1" = --version ] && echo 'Python {reports}' && exit 0
if [ "$1 $2" = "-m venv" ]; then
  [ -n "{fail_venv}" ] && exit 1
  mkdir -p "$3/bin"
  printf '#!/bin/sh\nif [ "$1" = --version ]; then [ -e "$0.broken" ] && echo "Python {other}.9" || echo "Python {makes}.4"; exit 0; fi\n' > "$3/bin/python"
  printf '[ "$1" != -I ] || exec /bin/sh "{dists}" "$0" "$@"\necho "{makes} $*" >> "{log}"\n' >> "$3/bin/python"
  printf '[ -z "{break_pip}" ] || : > "$0.broken"\n/bin/sh "{dists}" "$0" "$@"\n[ -z "{fail_pip}" ]\n' >> "$3/bin/python"
  chmod 755 "$3/bin/python"
  printf 'home = %s\n' "{home}" > "$3/pyvenv.cfg"
  printf '#!%s/bin/python\n' "$3" > "$3/bin/pip"
  cksum < "$3/bin/pip" > "$3/pip.record"
  printf "VIRTUAL_ENV='%s'\nexport VIRTUAL_ENV\n" "$(printf '%s' "$3" | sed "s/'/'\\\\''/g")" > "$3/bin/activate"
{tools}  echo "venv by {reports} at $3" >> "{log}"
fi
exit 0
"""
SYSTEM_PROGRAMS = ("mkdir", "chmod", "dirname", "cp", "cksum", "sed", "tr")
VARIABLE = "HAI_PYTHON_BUILDER"
TEST_PYTHON = sys.executable
INSTALLERS = ("dvc", "sqlfluff", *install_lint_tools.TOOLS)


@functools.cache
def program(tool: str) -> tuple[str, str]:
    """The name of a tool's program in its environment and the version the lock or manifest pins for it."""
    if tool == "dvc":
        return "dvc", install_dvc.pinned_version("dvc")
    if tool == "sqlfluff":
        return "sqlfluff", install_sqlfluff.pinned_version()
    entry = install_lint_tools.pinned(tool)
    return Path(entry["executable"]).name, entry["version"]


def builder(
    path: Path,
    reports: str,
    log: Path,
    makes: str = PROJECT,
    fail_venv: bool = False,
    fail_pip: bool = False,
    tool_version: str = "",
    home: str = "",
    break_pip: bool = False,
) -> Path:
    """A stand-in interpreter that reports ``Python <reports>``; its environments report ``makes``, their tool programs ``tool_version`` (by default each
    tool's pinned version) and their ``pyvenv.cfg`` names ``home`` (by default the stand-in's own folder). With ``break_pip`` an environment's python
    reports the previous minor Python after its first other call (the install)."""
    tools = "".join(
        f'  printf \'#!/bin/sh\\necho "{name} {tool_version or pinned}"\\n\' > "$3/bin/{name}"; chmod 755 "$3/bin/{name}"\n'
        for name, pinned in map(program, INSTALLERS)
    )
    dists = path.parent / "dist_info.sh"
    path.parent.mkdir(parents=True, exist_ok=True)
    dists.write_text(DIST_INFO_SCRIPT.replace("@MINOR@", makes))
    text = BUILDER.format(
        dists=dists,
        reports=reports,
        makes=makes,
        log=log,
        tools=tools,
        fail_venv="x" if fail_venv else "",
        fail_pip="x" if fail_pip else "",
        home=home or '$(dirname "$0")',
        break_pip="x" if break_pip else "",
        other=OTHER,
    )
    executable(path, text)
    return path


def system_folder(folder: Path) -> Path:
    """A folder of links to the system programs the stand-ins run, and nothing else (no python3.X)."""
    system = folder / "system"
    system.mkdir(exist_ok=True)
    for name in SYSTEM_PROGRAMS:
        found = shutil.which(name, path=f"/usr/bin{os.pathsep}/bin")
        check(found is not None, f"the system program {name} is missing")
        if found is not None and not (system / name).exists():
            (system / name).symlink_to(found)
    return system


class Case:
    """One installer run in a work folder whose name holds an apostrophe, with a stand-in builder configured and a caller of another Python."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str) -> None:
        self.tool, self.monkeypatch, self.tmp = tool, monkeypatch, tmp_path
        self.work = tmp_path / "it's here"
        self.work.mkdir()
        (self.work / "pyproject.toml").write_text(f'[project]\nrequires-python = "=={PROJECT}.*"\n')
        self.log = tmp_path / "calls.log"
        self.builder = tmp_path / "builder" / f"python{PROJECT}"
        builder(self.builder, f"{PROJECT}.4", self.log)
        caller = builder(tmp_path / "caller/python", f"{OTHER}.9", tmp_path / "caller.log", makes=OTHER)
        monkeypatch.setattr(sys, "executable", str(caller))
        monkeypatch.setenv("PATH", str(system_folder(tmp_path)))
        monkeypatch.setenv(VARIABLE, str(self.builder))
        self.destination = self.work / ".tools" / tool
        (self.work / "config").mkdir()
        shutil.copy(Path(__file__).resolve().parents[1] / "config/quality_tools.json", self.work / "config/quality_tools.json")

    def as_worktree(self) -> Path:
        """Reach the same ``.tools`` from a linked worktree: its ``.git`` is a file naming a folder under ``worktrees``, its ``.tools`` is a link to the
        owner checkout's, and the installers run with it as the repository root."""
        worktree = self.tmp / "linked worktree"
        worktree.mkdir()
        (worktree / ".git").write_text(f"gitdir: {self.work}/.git/worktrees/linked_worktree\n")
        (worktree / "pyproject.toml").write_text(f'[project]\nrequires-python = "=={PROJECT}.*"\n')
        (worktree / ".tools").symlink_to(self.work / ".tools")
        self.monkeypatch.setattr(python_version, "ROOT", worktree)
        self.monkeypatch.setattr(install_dvc, "ROOT", worktree)
        self.work = worktree
        self.destination = worktree / ".tools" / self.tool
        return worktree

    def run(self) -> str:
        """Run the installer; give what it returned."""
        if self.tool == "dvc":
            exports = self.tmp / "exports"
            if not exports.exists():
                lock_env.write_files("dvc", exports)
            return install_dvc.install(exports / "requirements.txt", exports / "build_requirements.txt", self.destination)
        if self.tool == "sqlfluff":
            self.monkeypatch.setattr(install_sqlfluff, "DESTINATION", self.destination)
            self.monkeypatch.setattr(install_sqlfluff, "ROOT", self.work)
            return install_sqlfluff.install()
        self.monkeypatch.setattr(install_lint_tools, "ROOT", self.work)
        return install_lint_tools.install(self.tool)

    def calls(self) -> list[str]:
        return self.log.read_text().splitlines() if self.log.exists() else []

    def builds(self) -> list[str]:
        """The folders the builder made, in order."""
        return [call.split(" at ", 1)[1] for call in self.calls() if call.startswith("venv by ")]

    def store(self) -> dict[str, bytes | str]:
        """Every file's bytes and every link's target in the folder that holds the destination and its environments."""
        folder = self.destination.parent
        return {
            str(path.relative_to(folder)): (f"-> {os.readlink(path)}" if path.is_symlink() else path.read_bytes())
            for path in sorted(folder.rglob("*"))
            if path.is_symlink() or path.is_file()
        }

    def target(self) -> Path:
        """The environment folder the destination links to."""
        check(self.destination.is_symlink(), f"{self.tool}: the destination must be a link: {self.destination}")
        return self.destination.parent / os.readlink(self.destination)


def environments(case: Case) -> list[str]:
    """The environment folders beside the destination."""
    return sorted(path.name for path in case.destination.parent.iterdir() if path.name.startswith(f"{case.destination.name}-"))


def activated(destination: Path) -> str:
    """VIRTUAL_ENV after sourcing the destination's activate script in a shell."""
    result = run_command(
        "/bin/sh", ["-c", '. "$ACTIVATE" && printf %s "$VIRTUAL_ENV"'], env={**os.environ, "ACTIVATE": str(destination / "bin/activate")}, timeout=30
    )
    check(result.returncode == 0, f"sourcing {destination}/bin/activate must work: {result.stderr}")
    return result.stdout


@pytest.mark.parametrize("tool", INSTALLERS)
def test_the_configured_builder_builds_the_environment_at_its_final_path_and_the_destination_links_to_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    """Register probes (apostrophe, RECORD, activate): nothing is moved or rewritten after the build, so every path venv and pip wrote is the folder the
    link names, even in a folder whose name holds an apostrophe."""
    case = Case(tmp_path, monkeypatch, tool)
    result = case.run()
    check(result.startswith("installed"), f"{tool}: the install must succeed: {result}")
    folder = case.target()
    check(re.fullmatch(rf"{re.escape(case.destination.name)}-[0-9a-f]{{16}}", folder.name) is not None, f"{tool}: the folder name: {folder.name}")
    check(case.builds() == [str(folder)], f"{tool}: the configured builder must build exactly the final folder: {case.calls()}")
    check(not (tmp_path / "caller.log").exists(), f"{tool}: the interpreter that runs the installer must never build")
    check(python_version.environment_version(case.destination) == PROJECT, f"{tool}: the environment must run Python {PROJECT}")
    check((folder / "bin/pip").read_text() == f"#!{folder}/bin/python\n", f"{tool}: pip names its own folder: {(folder / 'bin/pip').read_text()!r}")
    record = run_command("/bin/sh", ["-c", 'cksum < "$PIP_FILE"'], env={**os.environ, "PIP_FILE": str(folder / "bin/pip")}, timeout=30).stdout
    check(record == (folder / "pip.record").read_text(), f"{tool}: the recorded checksum of pip must match its bytes")
    check(activated(case.destination) == str(folder) and Path(activated(case.destination)).is_dir(), f"{tool}: activate names {activated(case.destination)}")
    check(environments(case) == [folder.name], f"{tool}: one environment folder and nothing else beside it: {environments(case)}")


@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_rerun_with_the_same_inputs_finds_the_environment_current_and_does_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str) -> None:
    case = Case(tmp_path, monkeypatch, tool)
    check(case.run().startswith("installed"), f"{tool}: the first install must succeed")
    before, calls = case.store(), case.calls()
    result = case.run()
    check(result.startswith("unchanged"), f"{tool}: a rerun must find the environment current: {result}")
    check(case.store() == before, f"{tool}: a rerun must change nothing")
    check(not any(call.startswith("venv by") for call in case.calls()[len(calls) :]), f"{tool}: nothing may be built again: {case.calls()}")


@pytest.mark.parametrize("tool", INSTALLERS)
def test_new_inputs_build_a_new_folder_and_switch_the_link_and_the_old_folder_stays_until_the_whole_run_is_done(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    """A patch release of the builder is a new input: a new folder is built and the link switches to it. The old folder stays whole (the rollback) until
    the whole install run has succeeded; ``clean`` is that last step and removes it then, and only it."""
    case = Case(tmp_path, monkeypatch, tool)
    case.run()
    old = case.target()
    builder(case.builder, f"{PROJECT}.5", case.log)
    result = case.run()
    new = case.target()
    check(result.startswith("installed") and new != old and case.builds()[-1] == str(new), f"{tool}: a new folder must be built: {result} {new}")
    check(environments(case) == sorted([old.name, new.name]), f"{tool}: the old folder must stay until the whole run has succeeded: {environments(case)}")
    check(python_version.environment_version(old) == PROJECT, f"{tool}: the old folder must be whole")
    check(activated(case.destination) == str(new) and new.is_dir(), f"{tool}: activate must name the new folder")
    listing = python_version.report(case.work)
    check(
        any(f"unreferenced {old}" in line for line in listing) and any(f"in use {new}" in line for line in listing), f"{tool}: the report names both: {listing}"
    )
    check(environments(case) == sorted([old.name, new.name]) and case.target() == new, f"{tool}: both folders stay: {environments(case)}")


STEPS = ("build", "install", "verify", "link", "switch")


@pytest.mark.parametrize("step", STEPS)
@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_failure_at_any_step_leaves_the_old_link_and_folder_byte_for_byte(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str, step: str) -> None:
    case = Case(tmp_path, monkeypatch, tool)
    case.run()
    old = case.target()
    before = case.store()
    builder(case.builder, f"{PROJECT}.5", case.log, fail_venv=step == "build", fail_pip=step == "install", tool_version="0.0.1" if step == "verify" else "")
    real_symlink, real_replace, real_rename = os.symlink, os.replace, os.rename

    def symlink(source: str | Path, target: str | Path, *arguments: object, **options: object) -> None:
        if step == "link":
            raise OSError("injected failure at link")
        real_symlink(source, target)

    def replace(source: str | Path, target: str | Path) -> None:
        if step == "switch" and str(target) == str(case.destination):
            raise OSError("injected failure at switch")
        real_replace(source, target)

    def rename(source: str | Path, target: str | Path) -> None:
        if step == "switch" and str(target) == str(case.destination):
            raise OSError("injected failure at switch")
        real_rename(source, target)

    monkeypatch.setattr(os, "symlink", symlink)
    monkeypatch.setattr(os, "replace", replace)
    monkeypatch.setattr(os, "rename", rename)
    with pytest.raises((SystemExit, OSError, SubprocessError)):
        case.run()
    check(case.store() == before, f"{tool} {step}: the old link and folder must stay byte for byte and nothing else may stay: {sorted(case.store())}")
    check(case.target() == old, f"{tool} {step}: the link must still name the old folder")


@pytest.mark.parametrize("tool", INSTALLERS)
def test_an_interrupt_right_after_the_switch_rolls_back_the_link_and_keeps_the_old_one(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str) -> None:
    """A KeyboardInterrupt right after os.replace rolls back the journaled switch, restores the old link, removes only the
    new folder, and leaves the old folder intact."""
    case = Case(tmp_path, monkeypatch, tool)
    case.run()
    old = case.target()
    before = case.store()
    builder(case.builder, f"{PROJECT}.5", case.log)
    real_replace = os.replace
    raised = False

    def replace(source: str | Path, target: str | Path) -> None:
        nonlocal raised
        real_replace(source, target)
        if not raised and str(target) == str(case.destination):
            raised = True
            raise KeyboardInterrupt

    monkeypatch.setattr(os, "replace", replace)
    with pytest.raises(KeyboardInterrupt):
        case.run()
    monkeypatch.setattr(os, "replace", real_replace)
    check(case.target() == old, f"{tool}: the link must be rolled back to the old folder: {case.target()}")
    check(case.store() == before, f"{tool}: the store and old folder must be restored cleanly: {sorted(case.store())}")
    check(activated(case.destination) == str(old), f"{tool}: activate must name the old folder")
    check(case.run().startswith("installed"), f"{tool}: the next run succeeds cleanly")


def packages(folder: Path) -> list[Path]:
    """The ``*.dist-info`` folders a stand-in pip left in the environment's site-packages."""
    return sorted((folder / "lib" / f"python{PROJECT}" / "site-packages").glob("*.dist-info"))


@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_locked_package_missing_from_the_linked_environment_is_rebuilt_in_a_new_folder_and_the_old_one_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    """Current means the installed distributions equal the lock, so a run with a missing locked package, a wrong version or an extra
    package builds a new folder (the next generation of the same key); a pip of its own and a rerun with nothing wrong change nothing."""
    case = Case(tmp_path, monkeypatch, tool)
    case.run()
    old = case.target()
    site = old / "lib" / f"python{PROJECT}" / "site-packages"
    (site / "pip-26.0.dist-info").mkdir()
    check(case.run().startswith("unchanged"), f"{tool}: the installer's own pip is not an extra package")
    for problem in ("missing", "version", "extra"):
        old = case.target()
        site = old / "lib" / f"python{PROJECT}" / "site-packages"
        leaf = packages(old)[0]
        if problem == "missing":
            shutil.rmtree(leaf)
        elif problem == "version":
            leaf.rename(leaf.with_name(leaf.name.split("-")[0] + "-0.0.1.dist-info"))
        else:
            (site / "unlocked_extra-1.0.dist-info").mkdir()
        result = case.run()
        new = case.target()
        check(result.startswith("installed") and new != old, f"{tool} {problem}: a new folder must be built: {result}")
        check(
            re.fullmatch(rf"{re.escape(case.destination.name)}-[0-9a-f]{{16}}-r\d+", new.name) is not None, f"{tool} {problem}: the generation name: {new.name}"
        )
        check(old.is_dir() and python_version.environment_version(new) == PROJECT, f"{tool} {problem}: the old folder stays and the new one runs")
        check(leaf.name in {path.name for path in packages(new)}, f"{tool} {problem}: the locked package is installed in the new folder")
        check(case.run().startswith("unchanged"), f"{tool} {problem}: the rebuilt environment is current")
        check(new.name in environments(case) and old.name in environments(case), f"{tool} {problem}: no generation is removed: {environments(case)}")


@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_linked_worktree_uses_the_owner_environment_read_only_and_never_builds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str) -> None:
    """From a linked worktree the installer builds, switches and removes nothing in the owner checkout's ``.tools``: a current
    environment is used as it is, and a missing or not current one stops with a named error."""
    case = Case(tmp_path, monkeypatch, tool)
    empty = case.work / ".tools"
    empty.mkdir(parents=True)
    case.as_worktree()
    with pytest.raises(SystemExit) as stopped:
        case.run()
    check("linked worktree" in str(stopped.value) and tool in str(stopped.value), f"{tool}: a missing environment must be named: {stopped.value}")
    check(
        not list(empty.iterdir()) and not case.calls(), f"{tool}: nothing may be created or run in the owner's folder: {list(empty.iterdir())} {case.calls()}"
    )


@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_linked_worktree_leaves_a_current_environment_and_refuses_one_that_is_not_current(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str) -> None:
    case = Case(tmp_path, monkeypatch, tool)
    check(case.run().startswith("installed"), f"{tool}: the owner checkout installs first")
    before, calls = case.store(), len(case.calls())
    case.as_worktree()
    check(case.run().startswith("unchanged"), f"{tool}: a current environment is used as it is")
    check(case.store() == before and len(case.calls()) == calls, f"{tool}: nothing may change or run")
    shutil.rmtree(packages(case.target())[0])
    before = case.store()
    with pytest.raises(SystemExit) as stopped:
        case.run()
    check(
        "linked worktree" in str(stopped.value) and "not current" in str(stopped.value), f"{tool}: the environment must be named not current: {stopped.value}"
    )
    check(case.store() == before and len(case.calls()) == calls, f"{tool}: no folder, link or call may follow in the owner's folder")


INTERRUPT = """
import os, shutil, sys
from pathlib import Path
from scripts.quality import install_dvc, install_lint_tools, install_sqlfluff, lock_env
tool, work, exports = sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])
shutil.copyfile = lambda *arguments, **options: os._exit(9)
if tool == "dvc":
    install_dvc.install(exports / "requirements.txt", exports / "build_requirements.txt", work / ".tools" / "dvc")
elif tool == "sqlfluff":
    install_sqlfluff.DESTINATION, install_sqlfluff.ROOT = work / ".tools" / "sqlfluff", work
    install_sqlfluff.install()
else:
    install_lint_tools.ROOT = work
    install_lint_tools.install(tool)
"""


@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_build_interrupted_by_the_end_of_its_process_stays_and_the_rerun_builds_the_next_free_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    """The installer's process ends in the middle of the install step (after pip, before the saved copy) and leaves a half-built folder and no link. Nothing
    deletes it later: the rerun leaves it whole and builds ``-r2`` beside it."""
    case = Case(tmp_path, monkeypatch, tool)
    lock_env.write_files("dvc", tmp_path / "exports")
    root = Path(__file__).resolve().parents[1]
    arguments = ["-c", INTERRUPT, tool, str(case.work), str(tmp_path / "exports")]
    stopped = run_command(TEST_PYTHON, arguments, cwd=root, env={**os.environ, "PYTHONPATH": str(root)}, timeout=120)
    check(stopped.returncode == 9, f"{tool}: the first run must end in the middle of its install: {stopped.returncode} {stopped.stderr[-500:]}")
    half = environments(case)
    check(len(half) == 1 and not os.path.lexists(case.destination), f"{tool}: a half-built folder and no link: {half}")
    (case.destination.parent / half[0] / "half.txt").write_text("left by the interrupted build\n")
    result = case.run()
    check(result.startswith("installed") and case.target().name == f"{half[0]}-r2", f"{tool}: the rerun must build the next free folder: {result}")
    check((case.destination.parent / half[0] / "half.txt").is_file(), f"{tool}: the half-built folder is left as it was")


BUILDERS = (
    "missing",
    "relative",
    "another Python",
    "no version",
    "inside the environment folder",
    "a link into the environment folder",
    "an alias through the environment folder",
    "a dot-dot after a link into the environment folder",
    "a link whose text holds a dot-dot after a link",
)


@pytest.mark.parametrize("problem", BUILDERS)
@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_missing_or_wrong_builder_stops_with_a_named_error_and_changes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str, problem: str
) -> None:
    """The builder is checked before anything changes: it must exist at an absolute path, report the project Python and lie, as named and with every link
    resolved, outside every environment folder. A project python3.X first on PATH is never used in its place."""
    case = Case(tmp_path, monkeypatch, tool)
    case.run()
    before, calls = case.store(), len(case.calls())
    decoy = tmp_path / "decoy"
    builder(decoy / f"python{PROJECT}", f"{PROJECT}.4", tmp_path / "decoy.log")
    monkeypatch.setenv("PATH", f"{decoy}{os.pathsep}{os.environ['PATH']}")
    inside = case.target() / "bin" / f"python{PROJECT}"
    configured = {
        "missing": str(tmp_path / "nowhere" / f"python{PROJECT}"),
        "relative": f"builder/python{PROJECT}",
        "another Python": str(builder(tmp_path / "old" / f"python{PROJECT}", f"{OTHER}.9", case.log)),
        "no version": str(builder(tmp_path / "silent" / f"python{PROJECT}", "", case.log)),
        "inside the environment folder": str(builder(inside, f"{PROJECT}.5", case.log)),
        "a link into the environment folder": str(tmp_path / "link" / f"python{PROJECT}"),
        "an alias through the environment folder": str(tmp_path / "alias" / f"python{PROJECT}"),
        "a dot-dot after a link into the environment folder": f"{tmp_path}/sideways/../bin/hop",
        "a link whose text holds a dot-dot after a link": str(tmp_path / "textual" / f"python{PROJECT}"),
    }[problem]
    if problem == "a link into the environment folder":
        builder(inside, f"{PROJECT}.5", case.log)
        (tmp_path / "link").mkdir()
        (tmp_path / "link" / f"python{PROJECT}").symlink_to(inside)
    if problem == "an alias through the environment folder":
        hop = case.target() / "bin" / "hop"
        hop.symlink_to(builder(tmp_path / "real" / f"python{PROJECT}", f"{PROJECT}.5", case.log))
        (tmp_path / "alias").mkdir()
        (tmp_path / "alias" / f"python{PROJECT}").symlink_to(hop)
    if problem in BUILDERS[-2:]:
        (case.target() / "lib").mkdir(exist_ok=True)
        (case.target() / "bin" / "hop").symlink_to(builder(tmp_path / "real" / f"python{PROJECT}", f"{PROJECT}.5", case.log))
        (tmp_path / "sideways").symlink_to(case.target() / "lib")
        (tmp_path / "textual").mkdir()
        (tmp_path / "textual" / f"python{PROJECT}").symlink_to(f"{tmp_path}/sideways/../bin/hop")
    before = case.store()
    monkeypatch.setenv(VARIABLE, configured)
    with pytest.raises(SystemExit) as stopped:
        case.run()
    message = str(stopped.value)
    check("the Python builder" in message and VARIABLE in message, f"{tool} {problem}: the setting must be named: {message}")
    check(configured not in message, f"{tool} {problem}: the configured value must not be shown: {message}")
    check(case.store() == before and len(case.calls()) == calls, f"{tool} {problem}: nothing may change or run: {case.calls()[calls:]}")
    check(not (tmp_path / "decoy.log").exists(), f"{tool} {problem}: a python on PATH must never be used")


@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_folder_at_the_destination_is_named_and_kept(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str) -> None:
    """An environment folder at the destination itself (an install from before environments were linked) cannot be switched by one rename: it is named
    with the command that moves it and kept byte for byte, and nothing is built."""
    case = Case(tmp_path, monkeypatch, tool)
    environment(case.destination, program(tool)[0], "0.0.0", f"Python {OTHER}.9")
    (case.destination / "marker.txt").write_text("the existing environment\n")
    before = case.store()
    with pytest.raises(SystemExit) as stopped:
        case.run()
    check(str(case.destination) in str(stopped.value) and "not a link" in str(stopped.value), f"{tool}: the folder must be named: {stopped.value}")
    check(case.store() == before and not case.builds(), f"{tool}: nothing may change or be built: {case.calls()}")


def destination_of(tool: str, folder: Path) -> Path:
    return {"dvc": folder / "dvc", "sqlfluff": folder / "sqlfluff"}.get(tool, folder / ".tools" / tool)


@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_saved_copy_that_cannot_be_read_is_not_current(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str) -> None:
    """A saved export the installer cannot read (the same size as the export, so it must be opened) makes the environment not current, so the installer
    rebuilds it; never a traceback."""
    destination = destination_of(tool, tmp_path)
    environment(destination, tool, "0.0.0", f"Python {PROJECT}.2")
    saved = destination / "requirements.txt"
    group = "dvc" if tool == "dvc" else "sqlfluff" if tool == "sqlfluff" else install_lint_tools.pinned(tool)["group"]
    saved.write_text(lock_env.export_files(group)["requirements.txt"])
    saved.chmod(0)
    try:
        if tool == "dvc":
            exports = tmp_path / "exports"
            lock_env.write_files("dvc", exports)
            found = install_dvc.current(exports / "requirements.txt", exports / "build_requirements.txt", destination)
        elif tool == "sqlfluff":
            monkeypatch.setattr(install_sqlfluff, "DESTINATION", destination)
            found = install_sqlfluff.current()
        else:
            entry = install_lint_tools.pinned(tool)
            executable(tmp_path / entry["executable"], f"#!/bin/sh\necho '{tool} {entry['version']}'\n")
            monkeypatch.setattr(install_lint_tools, "ROOT", tmp_path)
            found = install_lint_tools.current(tool, entry)
    finally:
        saved.chmod(0o600)
    check(found is False, f"{tool}: a saved copy that cannot be read is not current: {found}")


@pytest.mark.parametrize("tool", ["sqlfluff", *install_lint_tools.TOOLS])
def test_a_tool_program_that_cannot_run_is_not_current(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str) -> None:
    """A tool program that cannot be started (not executable) makes the environment not current, as DVC's already does, never a traceback."""
    destination = destination_of(tool, tmp_path)
    environment(destination, tool, "0.0.0", f"Python {PROJECT}.2")
    if tool == "sqlfluff":
        (destination / "requirements.txt").write_text(lock_env.export_files("sqlfluff")["requirements.txt"])
        (destination / "bin/sqlfluff").chmod(0o644)
        monkeypatch.setattr(install_sqlfluff, "DESTINATION", destination)
        found = install_sqlfluff.current()
    else:
        entry = install_lint_tools.pinned(tool)
        (destination / "requirements.txt").write_text(lock_env.export_files(entry["group"])["requirements.txt"])
        program = tmp_path / entry["executable"]
        executable(program, f"#!/bin/sh\necho '{tool} {entry['version']}'\n")
        program.chmod(0o644)
        monkeypatch.setattr(install_lint_tools, "ROOT", tmp_path)
        found = install_lint_tools.current(tool, entry)
    check(found is False, f"{tool}: a tool program that cannot run is not current: {found}")


@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_new_environment_of_another_python_is_removed_before_any_install(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str) -> None:
    """A builder that reports the project Python but makes an environment of another one: the new environment is checked before pip runs, removed, and
    the old link and folder stay byte for byte."""
    case = Case(tmp_path, monkeypatch, tool)
    case.run()
    before, calls = case.store(), len(case.calls())
    builder(case.builder, f"{PROJECT}.5", case.log, makes=OTHER)
    with pytest.raises(SystemExit) as stopped:
        case.run()
    check(f"runs Python {OTHER}, not the project Python {PROJECT}" in str(stopped.value), f"{tool}: the version found must be named: {stopped.value}")
    later = case.calls()[calls:]
    check(len(later) == 1 and later[0].startswith("venv by"), f"{tool}: pip must not run in it: {later}")
    check(case.store() == before, f"{tool}: the new folder must be removed and the old link and folder kept")


@pytest.mark.parametrize("home", ["inside", "none"])
@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_new_environment_on_an_interpreter_inside_an_environment_folder_is_never_linked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str, home: str
) -> None:
    """The new environment's base interpreter (its pyvenv.cfg home) must lie outside every environment folder, which builds replace; one inside the
    folder the old link names, or none, stops the build and the old link and folder stay byte for byte."""
    case = Case(tmp_path, monkeypatch, tool)
    case.run()
    before = case.store()
    named = str(case.target() / "bin") if home == "inside" else " "
    builder(case.builder, f"{PROJECT}.5", case.log, home=named)
    with pytest.raises(SystemExit) as stopped:
        case.run()
    check("runs on an interpreter that is not outside" in str(stopped.value), f"{tool} {home}: {stopped.value}")
    check(case.store() == before, f"{tool} {home}: the old link and folder must stay byte for byte")


@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_linked_environment_of_the_current_inputs_that_fails_its_checks_is_rebuilt_in_a_new_folder_and_the_old_one_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    """The folder the link names carries the current key but its tool reports the wrong version: the run builds the next generation of that key beside it
    (a folder is never built again over the one the link names) and the old folder stays."""
    case = Case(tmp_path, monkeypatch, tool)
    case.run()
    old = case.target()
    name = program(tool)[0]
    executable(old / "bin" / name, f"#!/bin/sh\necho '{name} 0.0.1'\n")
    result = case.run()
    new = case.target()
    check(result.startswith("installed") and new != old and old.is_dir(), f"{tool}: a new folder must be built beside the old one: {result}")
    check(case.run().startswith("unchanged"), f"{tool}: the rebuilt environment is current")


@pytest.mark.parametrize("gone", ["the current folder", "an older folder"])
@pytest.mark.parametrize("tool", INSTALLERS)
def test_a_link_whose_folder_is_gone_is_built_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str, gone: str) -> None:
    """The link names a folder that no longer exists (removed by hand), of the current inputs or of older ones: there is nothing to keep, so the folder
    of the current inputs is built and linked, never a stop that asks to remove a folder that is not there."""
    case = Case(tmp_path, monkeypatch, tool)
    case.run()
    if gone == "an older folder":
        builder(case.builder, f"{PROJECT}.5", case.log)
    shutil.rmtree(case.target())
    result = case.run()
    check(result.startswith("installed") and case.target().is_dir(), f"{tool} {gone}: the environment must be built again: {result}")
    check(environments(case) == [case.target().name], f"{tool} {gone}: one folder: {environments(case)}")


@pytest.mark.parametrize("tool", INSTALLERS)
def test_the_new_environment_is_checked_again_after_its_install(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str) -> None:
    """An install that leaves the new environment's python reporting another Python: the check after the install stops the build before the switch, the
    new folder is removed and the old link and folder stay byte for byte."""
    case = Case(tmp_path, monkeypatch, tool)
    case.run()
    before = case.store()
    builder(case.builder, f"{PROJECT}.5", case.log, break_pip=True)
    with pytest.raises(SystemExit) as stopped:
        case.run()
    check(
        f"runs Python {OTHER}, not the project Python {PROJECT}" in str(stopped.value),
        f"{tool}: the version found after the install must be named: {stopped.value}",
    )
    check(case.store() == before, f"{tool}: the old link and folder must stay byte for byte")


def test_standalone_multi_step_installers_do_not_publish_on_partial_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Standalone: a missing dbt package archive and a second lint-tool pip failure leave all public links untouched."""
    root = tmp_path / "standalone"
    (root / "config").mkdir(parents=True)
    (root / "dbt").mkdir()
    (root / "dbt/package-lock.yml").write_text("packages: []\n")
    repo_root = Path(__file__).resolve().parents[1]
    shutil.copy(repo_root / "pyproject.toml", root)
    shutil.copy(repo_root / "config/quality_tools.json", root / "config")
    tools = root / ".tools"
    tools.mkdir()

    tool_config = json.loads((root / "config/quality_tools.json").read_text())
    requirements: dict[str, dict[str, str]] = {"sqlfluff": {"sqlfluff": "1.2.3"}}
    for lint_tool in install_lint_tools.TOOLS:
        pinned_tool = tool_config["tools"][lint_tool]
        requirements[pinned_tool["group"]] = {lint_tool: pinned_tool["version"]}

    uv_bin = tools / "bin/uv"
    uv_bin.parent.mkdir(parents=True)
    uv_bin.write_text(
        f"#!{sys.executable} -B\n"
        "import sys\n"
        f"locked = {requirements!r}\n"
        f"if sys.argv[1] == '--version': print('uv {tool_config['tools']['uv']['version']}')\n"
        "elif sys.argv[1] == 'export':\n"
        "    for name, version in locked[sys.argv[sys.argv.index('--only-group')+1]].items():\n"
        "        print(f'{name}=={version}')\n"
        "else: sys.exit(88)\n"
    )
    uv_bin.chmod(0o755)

    for name in ("sqlfluff", *install_lint_tools.TOOLS):
        old = tools / f"{name}-a000000000000000"
        old.mkdir()
        (old / "marker").write_text("preserve")
        (tools / name).symlink_to(old.name)

    standin = tmp_path / "builder"
    standin.write_text(
        f'#!/bin/sh\nif [ "$1 $2" = "-m venv" ]; then exec "{sys.executable}" -B -m venv --without-pip "$3"; fi\nexec "{sys.executable}" -B "$@"\n'
    )
    standin.chmod(0o755)
    (root / "config/python_builder.txt").write_text(f"{standin}\n")
    monkeypatch.delenv(VARIABLE, raising=False)
    monkeypatch.chdir(root)

    def add_metadata(folder: Path, dist: str, version: str) -> None:
        site = folder / f"lib/python{PROJECT}/site-packages"
        metadata = site / f"{dist.replace('-', '_')}-{version}.dist-info/METADATA"
        metadata.parent.mkdir(parents=True, exist_ok=True)
        metadata.write_text(f"Metadata-Version: 2.1\nName: {dist}\nVersion: {version}\n")

    def make_exec(folder: Path, name: str, version: str) -> None:
        target = folder / "bin" / name
        target.write_text(f"#!{folder / 'bin/python'}\n{version}\n")
        target.chmod(0o755)

    def pip_standin(program: str, args: list[str], **kwargs: object) -> CompletedProcess[str]:
        """Answer the installers' program runs without starting one: each tool's version and pip."""
        if args == ["--version"]:
            return CompletedProcess([program, *args], 0, Path(program).read_text().splitlines()[-1] + "\n", "")
        check(tuple(args[:3]) == ("-m", "pip", "install"), f"an unexpected program run: {program} {args}")
        folder = Path(program).parent.parent
        if folder.name.startswith("check-jsonschema"):
            return run_command(sys.executable, ["-c", "import sys; sys.stderr.write('fixture pip failure'); sys.exit(9)"], timeout=30)
        for line in Path(args[args.index("-r") + 1]).read_text().splitlines():
            dist, version = line.split("==")
            add_metadata(folder, dist, version)
            make_exec(folder, {"import-linter": "lint-imports"}.get(dist, dist), version)
        return run_command(sys.executable, ["-c", "pass"], timeout=30)

    monkeypatch.setattr(python_version, "ROOT", root)
    monkeypatch.setattr(lock_env, "UV", str(uv_bin))
    real_version = python_version.version
    real_export = lock_env.export_files
    real_write = lock_env.write_files
    monkeypatch.setattr(python_version, "version", lambda given=root: real_version(given))
    monkeypatch.setattr(lock_env, "export_files", lambda group, given=root: real_export(group, given))
    monkeypatch.setattr(lock_env, "write_files", lambda group, path, given=root: real_write(group, path, given))
    monkeypatch.setattr(install_sqlfluff, "ROOT", root)
    monkeypatch.setattr(install_sqlfluff, "DESTINATION", tools / "sqlfluff")
    monkeypatch.setattr(install_sqlfluff, "run_command", pip_standin)
    monkeypatch.setattr(install_lint_tools, "ROOT", root)
    monkeypatch.setattr(install_lint_tools, "MANIFEST", root / "config/quality_tools.json")
    monkeypatch.setattr(install_lint_tools, "run_command", pip_standin)

    before = {name: os.readlink(tools / name) for name in ("sqlfluff", *install_lint_tools.TOOLS)}
    for module, names in ((install_sqlfluff, ("sqlfluff",)), (install_lint_tools, install_lint_tools.TOOLS)):
        monkeypatch.setattr(sys, "argv", [module.__name__])
        with pytest.raises(SystemExit):
            module.main()
        for name in names:
            check(os.readlink(tools / name) == before[name], f"{name} link switched despite failure: {os.readlink(tools / name)}")
            check((tools / before[name] / "marker").read_text() == "preserve", f"{name} old folder disturbed")
            check([p.name for p in tools.glob(f"{name}-*")] == [before[name]], f"{name} left uncleaned generation: {list(tools.glob(f'{name}-*'))}")


def test_a_download_that_ended_early_is_refused_by_name(monkeypatch: pytest.MonkeyPatch) -> None:
    """The bytes of a package source are taken only when all that it announced arrived. The stand-in answers over loopback without TLS."""
    whole = b"synthetic package bytes" * 3
    monkeypatch.setattr(dbt_package_archive.http.client, "HTTPSConnection", http.client.HTTPConnection)
    for shape, taken in (("whole", True), ("pieces", True), ("no_length", True), ("dropped_late", False), ("dropped_early", False)):
        with shaping_server(lambda *_: (200, whole), shape) as url:
            address = url.replace("http://", "https://") + "/package.tar.gz"
            if taken:
                check(dbt_package_archive.download(address) == whole, f"{shape}: the whole package must arrive")
                continue
            with pytest.raises(dbt_package_archive.ArchiveError, match="ended before all of it arrived"):
                dbt_package_archive.download(address)


def test_the_sqlfluff_installer_takes_the_dbt_packages_from_the_pinned_archive_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The installed packages equal the archive that the record pins by SHA-256. No program downloads them, a rerun changes nothing and a missing or changed
    archive stops the installer with the installed packages as they were."""
    root = tmp_path / "checkout"
    synthetic_archive(root)
    archive = next((root / dbt_package_archive.ARCHIVES).rglob("*.tar"))
    monkeypatch.setattr(dbt_package_archive, "ROOT", root)
    monkeypatch.setattr(install_sqlfluff, "ROOT", root)
    monkeypatch.setattr(install_sqlfluff, "prepare", lambda token: ("unchanged  sqlfluff 1.2.3", None))
    monkeypatch.setattr(sys, "argv", ["install_sqlfluff"])
    started: list[str] = []

    def no_program(program: str, args: list[str], **kwargs: object) -> CompletedProcess[str]:
        """Record a program run and fail it, as a machine without a network does."""
        started.append(Path(program).name)
        return CompletedProcess([program, *args], 47, "no program may install packages\n", "")

    monkeypatch.setattr(install_sqlfluff, "run_command", no_program)
    expected = {f"{pinned_set(root).name}/sample_package/dbt_project.yml": b"name: sample_package\nversion: '1.0.0'\n"}
    for attempt in ("first", "second"):
        code, installed = install_sqlfluff.main(), package_files(root / dbt_package_archive.SETS)
        check(code == 0 and installed == expected, f"{attempt} run: the folder must hold the archive's packages only: {sorted(installed)}")
    check(started == [], f"no program may install packages: {started}")
    modes = {path.stat().st_mode & 0o777 if path.is_file() else -(path.stat().st_mode & 0o777) for path in [pinned_set(root), *pinned_set(root).rglob("*")]}
    check(modes == {0o444, -0o755}, f"not read-only files in ordinary folders (folders negative): {sorted(map(oct, modes))}")

    content = archive.read_bytes()
    for case in ("changed", "missing"):
        if case == "changed":
            archive.write_bytes(content[:-1] + b"x")
        else:
            archive.unlink()
        with pytest.raises(SystemExit) as stopped:
            install_sqlfluff.main()
        check("scripts.lakehouse.dbt_package_archive fetch" in str(stopped.value), f"{case} archive: the error must name the fetch command: {stopped.value}")
        installed = package_files(root / dbt_package_archive.SETS)
        check(installed == expected, f"{case} archive: the installed packages must stay as they were: {sorted(installed)}")


TWO_PACKAGES = {"first_package": {"macros/first.sql": b"-- first\n"}, "dbt_utils": {"macros/second.sql": b"-- second\n"}}
# Other sets of pins, each beside what makes it differ from TWO_PACKAGES.
OTHER_PACKAGES = {
    "the same lock with other macro text": {**TWO_PACKAGES, "dbt_utils": {"macros/second.sql": b"-- another text\n"}},
    "another lock": {"first_package": TWO_PACKAGES["first_package"], "other_package": {}},
    "a package missing": {"first_package": TWO_PACKAGES["first_package"]},
    "a package more": {**TWO_PACKAGES, "third_package": {}},
}
# Installs the packages of the checkout argv[1] as the installer does. "kill" ends the process at the change number argv[3] that it makes to the disk, with no
# cleanup. "pause" stops it before the first name of a package folder is given, writes the file argv[3]/staged and goes on when argv[3]/go exists.
CONTROLLED_INSTALL = """
import os, sys, time
from pathlib import Path
from scripts.lakehouse import dbt_package_archive
from scripts.quality import install_sqlfluff
root, how, given = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
install_sqlfluff.ROOT = dbt_package_archive.ROOT = root
changes = 0
def controlled(real, names):
    def call(*arguments, **options):
        global changes
        changes += 1
        if how == "kill" and changes == int(given):
            os._exit(9)
        if how == "pause" and names and not (Path(given) / "staged").exists():
            (Path(given) / "staged").touch()
            end = time.monotonic() + 100
            while not (Path(given) / "go").exists() and time.monotonic() < end:
                time.sleep(0.02)
        return real(*arguments, **options)
    return call
for holder, name in ((os, "rename"), (os, "replace"), (Path, "mkdir"), (Path, "write_bytes"), (Path, "chmod")):
    setattr(holder, name, controlled(getattr(holder, name), holder is os))
install_sqlfluff.install_packages()
"""


def controlled_install(root: Path, how: str, given: str, timeout: int = 120) -> CompletedProcess[str]:
    return run_command(sys.executable, ["-c", CONTROLLED_INSTALL, str(root), how, given], cwd=ROOT, timeout=timeout)


def pinned_set(root: Path) -> Path:
    """Where the packages that the checkout ``root`` pins belong: the folder with the hash of their archive."""
    return root.resolve() / dbt_package_archive.SETS / json.loads((root / dbt_package_archive.RECORD).read_text())["archive"]["sha256"]


def install_set(root: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Install the packages that the checkout ``root`` locks, as the installer does, and return the folder that dbt then gets for the project of ``root``."""
    monkeypatch.setattr(dbt_package_archive, "ROOT", root)
    monkeypatch.setattr(install_sqlfluff, "ROOT", root)
    install_sqlfluff.install_packages()
    return dbt_package_archive.project_packages(root / "dbt")


def state(folder: Path) -> dict[str, tuple[int, int, bytes]]:
    """The inode, the mode and the bytes of a folder and of everything below it."""
    found = [folder, *folder.rglob("*")]
    return {str(path.relative_to(folder)): (path.lstat().st_ino, path.lstat().st_mode, path.read_bytes() if path.is_file() else b"") for path in found}


def package_consumers(root: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    """What each program that gives dbt a package folder for the project of ``root`` says about it: empty when it starts dbt with the set that ``root`` pins.
    The programs that they start are stand-ins that record the folder they are given and fail."""
    monkeypatch.setattr(dbt_package_archive, "ROOT", root)
    answers = {"check_tools": " ".join(check_tools.archive_problems(root))}
    programs, given = root / ".tools/sqlfluff/bin", root / "given_folder"
    for name in ("python", "dbt", "sqlfluff"):
        executable(programs / name, f"#!/bin/sh\nprintf '%s' \"$DBT_PACKAGES_INSTALL_PATH\" > '{given}'\nexit 1\n")
    (root / "dbt/macros").mkdir(exist_ok=True)
    (root / "dbt/macros/sample.sql").write_text("-- a macro file\n")
    for module in (bronze_consumer_declare, dbt_disabled_nodes, lint_sources, run_project_evaluator):
        monkeypatch.setattr(module, "ROOT", root)
    for module in (bronze_consumer_declare, dbt_disabled_nodes, run_project_evaluator):
        monkeypatch.setattr(module, "DBT", programs / "dbt")
    monkeypatch.setattr(run_project_evaluator, "PROJECT", root / "dbt")
    monkeypatch.setattr(lint_sources, "selected_suffix", lambda *_args, **_kwargs: ["dbt/models/sample.sql"])

    def changed_files() -> None:
        """The changed-file check reports a refusal as the error of its step."""
        error = ci_changed_files.run_step(root, {"name": "sqlfluff", "files": ["./dbt/models/sample.sql"]}, 30)["error"]
        if error:
            raise dbt_package_archive.ArchiveError(error)

    def admitted_copy() -> None:
        """The feature checks run dbt on a scratch copy of the project."""
        with tempfile.TemporaryDirectory() as folder:
            feature_columns.admission(root, Path(folder), root)

    def fixture_build() -> None:
        """The staging runner gives the launcher the folder for a fixture case, which has a copy of the project."""

        def launch(_template: str, _launch: str, _arguments: list[str], params: dict[str, Any], _case: str) -> None:
            given.write_text(params["packages_host"])
            raise dbt_package_archive.ArchiveError("the launch was recorded")

        with tempfile.TemporaryDirectory() as folder:
            pinned_copy(root / "dbt", Path(folder) / "case/project")
            for name, value in (("CASES", Path(folder)), ("REPO_ROOT", root), ("launch", launch)):
                monkeypatch.setattr(run_staging_e2e, name, value)
            run_staging_e2e.dbt_build("case", "fixture", project=True)

    for name, read, stops in (
        ("feature_columns", admitted_copy, feature_columns.BuildError),
        ("model_metadata", lambda: model_metadata.compiled_lineage(root, {"name": "sample"}, {}, {}, {}, False), model_metadata.CannotRun),
        (
            "bronze_consumer_declare",
            lambda: bronze_consumer_declare.compile_project(root / "dbt", root / "target"),
            bronze_consumer_columns.ConsumerColumnsError,
        ),
        ("dbt_disabled_nodes", lambda: dbt_disabled_nodes.compile_manifest(root / "dbt", root / "target"), dbt_disabled_nodes.DisabledNodesError),
        ("run_project_evaluator", lambda: run_project_evaluator.dbt(["ls"]), dbt_package_archive.ArchiveError),
        ("lint_sources_sql", lint_sources.sql, dbt_package_archive.ArchiveError),
        ("lint_sources_macros", lambda: lint_sources.macro_usage(["dbt/macros/sample.sql"]), dbt_package_archive.ArchiveError),
        ("ci_changed_files", changed_files, dbt_package_archive.ArchiveError),
        ("run_staging_e2e", fixture_build, dbt_package_archive.ArchiveError),
    ):
        given.unlink(missing_ok=True)
        answers[name] = "the program was not started and gave no reason"
        try:
            read()
        except stops as error:
            answers[name] = str(error)
        if given.exists():
            folder = given.read_text()
            answers[name] = "" if folder == str(pinned_set(root)) else f"dbt was given the folder {folder!r}"
    return answers


def pinned_copy(source: Path, target: Path) -> None:
    """A scratch copy of a project with its package record beside it, as a checkout has it."""
    shutil.copytree(source, target)
    record = target.parent / dbt_package_archive.RECORD
    record.parent.mkdir(parents=True)
    shutil.copy(source.parent / dbt_package_archive.RECORD, record)


# The steps of the generated sequences: the packages that the checkout pins from then on, and the change to the disk that kills their installation (0: none).
INSTALL_STEPS = [(packages, 0) for packages in (TWO_PACKAGES, *OTHER_PACKAGES.values())] + [(OTHER_PACKAGES["a package more"], stop) for stop in (4, 14)]


@pytest.mark.parametrize("first", range(len(INSTALL_STEPS)))
def test_no_sequence_of_installations_changes_a_package_folder_that_a_program_got(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, first: int) -> None:
    """A program keeps the folder that it got for its whole run. Every sequence of two steps, followed by a return to the first pins, changes none of these
    folders: each keeps its inodes, modes and bytes, the same pins give the same folder again and only a killed installation leaves its staging."""
    for second, step in enumerate(INSTALL_STEPS):
        root = tmp_path / str(second)
        got: dict[Path, dict[str, tuple[int, int, bytes]]] = {}
        steps = [(TWO_PACKAGES, 0), INSTALL_STEPS[first], step, (TWO_PACKAGES, 0)]
        for number, (packages, stop) in enumerate(steps):
            synthetic_archive(root, packages)
            if stop:
                controlled_install(root, "kill", str(stop))
            else:
                folder = install_set(root, monkeypatch)
                check(package_files(folder) == pinned_files(packages), f"step {number} of {steps}: not the pinned packages in {folder}")
                got.setdefault(folder, state(folder))
            changed = [folder.name for folder, before in got.items() if state(folder) != before]
            check(not changed, f"step {number} of {steps} changed a folder that a program got: {changed}")
        installed = [packages for packages, stop in steps if not stop]
        check(len(got) == len([packages for place, packages in enumerate(installed) if packages not in installed[:place]]), f"{steps} gave {sorted(got)}")
        killed = len(installed) < len(steps)
        beside = [path.name for path in (root / dbt_package_archive.SETS).iterdir() if path not in got]
        check(all(killed and name.startswith(".staging_") for name in beside), f"{steps} left {beside} beside the sets")


def test_a_program_that_reads_its_packages_sees_one_set_while_the_pins_change_and_change_back(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """dbt lists the package folder first and reads the macros later. New macro text and a revision with fewer packages each give a folder of their own, the
    first one stays as it was and no program asks for a package to be moved. The earlier revision gives the first folder again."""
    root = tmp_path / "checkout"
    synthetic_archive(root, TWO_PACKAGES)
    first = install_set(root, monkeypatch)
    before, listed = state(first), sorted(path for path in first.rglob("*") if path.is_file())
    folders = []
    for packages in (OTHER_PACKAGES["the same lock with other macro text"], OTHER_PACKAGES["a package missing"], TWO_PACKAGES):
        synthetic_archive(root, packages)
        folders.append(install_set(root, monkeypatch))
        read = {path.relative_to(first).as_posix(): path.read_bytes() for path in listed}
        check(read == pinned_files(TWO_PACKAGES), f"the program read two versions: {read}")
        check(state(first) == before, "the folder that a program got first was changed")
        check(package_files(folders[-1]) == pinned_files(packages), f"not the pinned packages: {sorted(package_files(folders[-1]))}")
        answers = package_consumers(root, monkeypatch)
        check(not any(answers.values()), f"a program does not take the set: {answers}")
    check(folders[2] == first and len(set(folders)) == 3, f"not one folder for each archive: {folders}")


def test_two_checkouts_with_one_linked_store_never_meet(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The store of a checkout may be a link to that of another one. A name in it stands for one archive in both, so the borrower with fewer packages gets a
    set of its own, a change of the lender's pins leaves the borrower's set alone and no program tells either of them to change a package."""
    lender, borrower = tmp_path / "lender", tmp_path / "borrower"
    synthetic_archive(lender, OTHER_PACKAGES["a package more"])
    synthetic_archive(borrower, TWO_PACKAGES)
    store = lender / dbt_package_archive.SETS
    store.mkdir(parents=True)
    (borrower / dbt_package_archive.SETS).symlink_to(store)
    lent = install_set(lender, monkeypatch)
    lent_before = state(lent)
    borrowed = install_set(borrower, monkeypatch)
    borrowed_before = state(borrowed.resolve())
    synthetic_archive(lender, OTHER_PACKAGES["the same lock with other macro text"])
    install_set(lender, monkeypatch)
    check(state(lent) == lent_before and state(borrowed.resolve()) == borrowed_before, "a set changed while another checkout installed")
    check(package_files(borrowed) == pinned_files(TWO_PACKAGES) and len(list(store.iterdir())) == 3, f"not one set for each archive: {sorted(store.iterdir())}")
    for root in (lender, borrower):
        answers = package_consumers(root, monkeypatch)
        check(not any(answers.values()), f"{root.name} does not take its set: {answers}")


def test_an_installation_does_not_wait_for_a_stopped_one(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The first process has written its packages and stands before it gives the folder its name. The second one publishes the set meanwhile. The first then
    takes that set and removes only its own staging."""
    root, signals = tmp_path / "checkout", tmp_path / "signals"
    synthetic_archive(root, TWO_PACKAGES)
    signals.mkdir()
    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(controlled_install, root, "pause", str(signals), 240)
        try:
            end = time.monotonic() + 90
            while not (signals / "staged").exists():
                check(time.monotonic() < end and not first.done(), "the first installation did not reach the rename")
                time.sleep(0.02)
            second = controlled_install(root, "run", "", 60)
            check(second.returncode == 0, f"the second installation failed: {second.stderr[-600:]}")
            folder = pinned_set(root)
            published = state(folder)
            beside = [path for path in folder.parent.iterdir() if path != folder]
            check(len(beside) == 1, f"not the staging of the stopped installation alone: {beside}")
        finally:
            (signals / "go").touch()
        resumed = first.result()
    check(resumed.returncode == 0, f"the resumed installation failed: {resumed.stderr[-600:]}")
    check(state(folder) == published and package_files(folder) == pinned_files(TWO_PACKAGES), "the resumed installation changed the published set")
    check(list(folder.parent.iterdir()) == [folder], f"something was left beside the set: {sorted(folder.parent.iterdir())}")
    check(install_set(root, monkeypatch) == folder, "the set was not used again")


@pytest.mark.parametrize("quarter", range(4))
def test_an_installation_that_is_killed_at_any_change_to_the_disk_leaves_no_incomplete_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, quarter: int
) -> None:
    """Each run ends the process at the next one of its changes to the disk. The folder that a program would get is then absent or complete, and the next
    installation completes it."""
    ended, whole = 0, tmp_path / "whole"
    synthetic_archive(whole, TWO_PACKAGES)
    place = install_set(whole, monkeypatch).relative_to(whole)
    for number in range(quarter + 1, 60, 4):
        root = tmp_path / str(number)
        synthetic_archive(root, TWO_PACKAGES)
        code = controlled_install(root, "kill", str(number)).returncode
        folder = root / place
        check(not folder.exists() or package_files(folder) == pinned_files(TWO_PACKAGES), f"change {number}: an incomplete set was left at {folder}")
        check(
            install_set(root, monkeypatch) == folder and package_files(folder) == pinned_files(TWO_PACKAGES),
            f"change {number}: the next installation did not complete the set",
        )
        if code == 0:
            break
        check(code == 9, f"change {number}: the installation failed on its own: exit {code}")
        ended += 1
    check(ended > 1 and code == 0, f"the kills did not cover the installation: {ended} kills, last exit {code}")


def test_git_removes_a_worktree_together_with_its_package_set(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A worktree that holds the set of the archive that this repository pins, which Git ignores, needs no step before its removal and no force."""
    main, worktree = tmp_path / "main", tmp_path / "worktree"
    for name in (dbt_package_archive.LOCK, dbt_package_archive.RECORD, Path("dbt/dbt_project.yml"), Path(".gitignore")):
        (main / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / name, main / name)
    for arguments in (["init", "-q"], ["add", "-A"], ["commit", "-q", "-m", "fixture"], ["worktree", "add", "-q", "--detach", str(worktree)]):
        git(main, *arguments)
    archive = dbt_package_archive.verify(ROOT)
    (worktree / archive.relative_to(ROOT)).parent.mkdir(parents=True)
    shutil.copy(archive, worktree / archive.relative_to(ROOT))
    folder = install_set(worktree, monkeypatch)
    names = {row["name"] for row in dbt_package_archive.locked_packages(ROOT / dbt_package_archive.LOCK)}
    check(folder.is_relative_to(worktree.resolve()) and {path.name for path in folder.iterdir()} == names, f"not the pinned set in the worktree: {folder}")
    git(main, "worktree", "remove", str(worktree))
    check(not os.path.lexists(worktree) and sorted(tmp_path.iterdir()) == [main], f"something was left: {sorted(tmp_path.iterdir())}")
    check(not list((main / ".git/worktrees").glob("*")), "Git still lists the worktree")


def rewrite(folder: Path) -> None:
    """Change a macro as a person does who makes the file writable first."""
    path = folder / "dbt_utils/macros/second.sql"
    path.chmod(0o644)
    path.write_text("-- a change by hand\n")


def add(folder: Path) -> None:
    (folder / "dbt_utils/macros/third.sql").write_text("-- a macro more\n")


def lose(folder: Path) -> None:
    (folder / "dbt_utils/macros/second.sql").unlink()


def link_away(relative: str) -> Callable[[Path], None]:
    """Move one part of the set, or the whole set for ".", to another place and put a link there."""

    def change(folder: Path) -> None:
        part, away = folder / relative, folder.parents[4] / "moved"
        part.rename(away)
        part.symlink_to(away)

    return change


def replace_with(make: Callable[[Path], object]) -> Callable[[Path], None]:
    """Put something else at the name of the set."""

    def change(folder: Path) -> None:
        folder.rename(folder.parents[4] / "moved")
        make(folder)

    return change


# Each change by hand to a published set, beside what the refusal names.
HAND_CHANGES: dict[str, tuple[Callable[[Path], None], str]] = {
    "a changed file": (rewrite, "dbt_utils differs in 1 files, the first is dbt_utils/macros/second.sql"),
    "a file less": (lose, "dbt_utils differs in 1 files, the first is dbt_utils/macros/second.sql"),
    "a file more": (add, "dbt_utils differs in 1 files, the first is dbt_utils/macros/third.sql"),
    "a package more": (lambda folder: (folder / "third_package").mkdir(), "third_package is not a locked package"),
    "a linked file": (link_away("dbt_utils/macros/second.sql"), "dbt_utils differs in 1 files, the first is dbt_utils/macros/second.sql"),
    "a linked package": (link_away("dbt_utils"), "dbt_utils is missing"),
    "a linked set": (link_away("."), "it is a link or no folder"),
    "an empty folder": (replace_with(Path.mkdir), "dbt_utils is missing; first_package is missing"),
    "a file": (replace_with(Path.touch), "it is a link or no folder"),
    "a link to nothing": (replace_with(lambda folder: folder.symlink_to("nowhere")), "it is a link or no folder"),
}


@pytest.mark.parametrize("change", HAND_CHANGES)
def test_a_set_that_was_changed_by_hand_is_refused_until_the_person_removes_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: str) -> None:
    """Every program and the installer give the same text, no program repairs the set, and the command in the text removes exactly it, so that the next
    command writes it again. A link is refused because its target may be a folder that another program changes."""
    root = tmp_path / "check out"
    synthetic_archive(root, TWO_PACKAGES)
    folder = install_set(root, monkeypatch)
    beside = folder.with_name("0" * 64)
    shutil.copytree(folder, beside)
    make, found = HAND_CHANGES[change]
    make(folder)
    before = state(folder)
    answers = package_consumers(root, monkeypatch)
    with pytest.raises(SystemExit) as stopped:
        install_set(root, monkeypatch)
    answers["install_sqlfluff"] = str(stopped.value)
    command = f"rm -rf '{folder}'"
    text = (
        f"{folder} is not the package set of its archive: {found}. Nothing was changed. "
        f"Remove it when no command runs in any checkout that uses this store ({command}) and repeat this command"
    )
    wrong = {name: answer for name, answer in answers.items() if text not in answer}
    check(not wrong, f"not refused with the one text {text!r}: {wrong}")
    check(state(folder) == before, "a program changed the refused set")
    (tmp_path / "remove.sh").write_text(command + "\n")
    removed = run_command("sh", ["remove.sh"], cwd=tmp_path, timeout=60)
    check(removed.returncode == 0 and not os.path.lexists(folder) and beside.is_dir(), f"the command did not remove the set alone: {removed.stderr}")
    check(package_files(install_set(root, monkeypatch)) == pinned_files(TWO_PACKAGES), "the set was not written again")
    moved = tmp_path / "check out/moved"
    check(not change.startswith("a linked") or moved.exists(), "the command removed the target of the link")


# Runs the file in argv as the job's container does, where no checkout lies above it.
RUN_THE_JOB = """
import runpy, sys
sys.argv = sys.argv[1:]
module = runpy.run_path(sys.argv[0])
module["main"].__globals__["ROOT"] = module["Path"]("/")
sys.exit(module["main"]())
"""


def test_the_job_names_a_changed_set_by_its_place_in_the_checkout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The dbt_deps job sees the store under the name of its mount and runs outside a checkout, so its text names the folder that the person has."""
    root, mount = tmp_path / "checkout", tmp_path / "mount"
    synthetic_archive(root, TWO_PACKAGES)
    record = root / dbt_package_archive.RECORD
    arguments = ["install", "--lock", str(root / "dbt/package-lock.yml"), "--record", str(record), "--destination", str(mount)]
    arguments += ["--archive", str(next((root / dbt_package_archive.ARCHIVES).rglob("*.tar"))), "--root", str(root)]
    arguments += ["--record-sha256", dbt_package_archive.sha(record.read_bytes())]
    job = tmp_path / "opt/hai/dbt_package_archive.py"
    job.parent.mkdir(parents=True)
    shutil.copy(ROOT / "scripts/lakehouse/dbt_package_archive.py", job)
    first = run_command(sys.executable, ["-c", RUN_THE_JOB, str(job), *arguments], cwd=tmp_path, timeout=120)
    folder = mount / pinned_set(root).name
    check(first.returncode == 0 and package_files(folder) == pinned_files(TWO_PACKAGES), f"the job did not publish the set: {first.stderr}")
    rewrite(folder)
    second = run_command(sys.executable, ["-c", RUN_THE_JOB, str(job), *arguments], cwd=tmp_path, timeout=120)
    shown = pinned_set(root).relative_to(root.resolve())
    check(second.returncode == 1 and f"(cd to the checkout; rm -rf {shown})" in second.stderr, f"not the folder of the person: {second}")


def test_a_store_that_cannot_be_written_stops_every_dbt_start_with_its_reason(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every program may be the first that needs the set, so each reports a failed write as its own error."""
    root = tmp_path / "checkout"
    synthetic_archive(root, TWO_PACKAGES)
    executable(root / dbt_package_archive.SETS, "a file in the place of the store\n")
    answers = package_consumers(root, monkeypatch)
    wrong = {name: answer for name, answer in answers.items() if f"{pinned_set(root)} cannot be written or read (" not in answer}
    check(not wrong, f"not refused with the folder and the reason: {wrong}")


def test_every_dbt_start_gets_the_pinned_set_whatever_folder_the_environment_names(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The environment of the caller can name another package folder. dbt never gets it: each program publishes or finds the set that the project pins."""
    root = tmp_path / "checkout"
    synthetic_archive(root, TWO_PACKAGES)
    monkeypatch.setenv("DBT_PACKAGES_INSTALL_PATH", str(tmp_path / "another_folder"))
    answers = package_consumers(root, monkeypatch)
    check(not any(answers.values()), f"a program does not take the set: {answers}")
    check(package_files(pinned_set(root)) == pinned_files(TWO_PACKAGES), f"not the pinned packages: {sorted(package_files(pinned_set(root)))}")


def test_the_dbt_project_of_this_repository_does_not_parse_without_the_setting(tmp_path: Path) -> None:
    """A dbt that no program started has no package folder to fall back on, so it cannot read one that nobody compared."""
    environment = {name: value for name, value in os.environ.items() if name != dbt_package_archive.SETTING}
    environment |= {"DBT_TARGET_PATH": str(tmp_path / "target"), "DBT_LOG_PATH": str(tmp_path / "logs"), "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    arguments = ["parse", "--project-dir", str(ROOT / "dbt"), "--profiles-dir", str(ROOT / "dbt"), "--target", "lint", "--no-partial-parse"]
    parsed = run_command(str(ROOT / ".tools/sqlfluff/bin/dbt"), arguments, cwd=tmp_path, env=environment, timeout=300)
    output = parsed.stdout + parsed.stderr
    named = "Env var required but not provided: 'DBT_PACKAGES_INSTALL_PATH'" in output
    check(parsed.returncode != 0 and named, f"exit {parsed.returncode} without the reason: {output[-600:]}")


SETTING_ONLY = "{{ env_var('DBT_PACKAGES_INSTALL_PATH') }}"
# Forms of the entry, each with the entries that take it: "pinned" for a project with a lock, "synthetic" for a project without packages.
ENTRY_FORMS = {
    "the setting alone": (PACKAGE_ENTRY, {"pinned", "synthetic"}),
    "double quotes in the template": ("packages-install-path: '{{env_var(\"DBT_PACKAGES_INSTALL_PATH\")}}'", {"pinned", "synthetic"}),
    "the setting with a default": ("packages-install-path: \"{{ env_var('DBT_PACKAGES_INSTALL_PATH', '../data/analytics/dbt/dbt_packages') }}\"", set()),
    "a folded value": (f"packages-install-path: >-\n  {SETTING_ONLY}", {"pinned", "synthetic"}),
    "an alias of the setting": (f'vars: {{a: &a "{SETTING_ONLY}"}}\npackages-install-path: *a', {"pinned", "synthetic"}),
    "the setting after another folder": (f'packages-install-path: other\npackages-install-path: "{SETTING_ONLY}"', {"pinned", "synthetic"}),
    "the setting over a merged folder": (
        f'packages-install-path: "{SETTING_ONLY}"\nvars: &m {{packages-install-path: other}}\n<<: *m',
        {"pinned", "synthetic"},
    ),
    "no entry": ("", {"synthetic"}),
    "an empty entry": ("packages-install-path:", set()),
    "an empty text": ('packages-install-path: ""', set()),
    "another folder": ("packages-install-path: other", set()),
    "a number": ("packages-install-path: 5", set()),
    "another folder after the setting": (f'packages-install-path: "{SETTING_ONLY}"\npackages-install-path: other', set()),
    "an alias of another folder": ("vars: {a: &a other}\npackages-install-path: *a", set()),
    "a merged folder": ("vars: &m {packages-install-path: other}\n<<: *m", set()),
    "a folder below the setting": (f'packages-install-path: "{SETTING_ONLY}/other"', set()),
    "a blank before the setting": (f'packages-install-path: " {SETTING_ONLY}"', set()),
    "a filter on the setting": ("packages-install-path: \"{{ env_var('DBT_PACKAGES_INSTALL_PATH') | replace('a', 'b') }}\"", set()),
    "another variable": ("packages-install-path: \"{{ env_var('OTHER_PATH') }}\"", set()),
    "a default that is computed": ("packages-install-path: \"{{ env_var('DBT_PACKAGES_INSTALL_PATH', var('x', 'y')) }}\"", set()),
    "the name with underscores": (f'packages-install-path: "{SETTING_ONLY}"\npackages_install_path: other', {"pinned", "synthetic"}),
}
# Prints the package folder that the installed dbt takes from the project file of each folder in argv, or null when dbt refuses the file.
FOLDERS_OF_DBT = """
import json, os, sys
from argparse import Namespace
from dbt.config.project import PartialProject
from dbt.config.renderer import DbtProjectYamlRenderer
from dbt.exceptions import DbtProjectError
from dbt.flags import set_from_args
from dbt_common.context import set_invocation_context
set_invocation_context(os.environ)
set_from_args(Namespace(), {})
found = {}
for folder in sys.argv[1:]:
    try:
        found[folder] = PartialProject.from_project_root(folder).render(DbtProjectYamlRenderer(None, {})).packages_install_path
    except DbtProjectError:
        found[folder] = None
print(json.dumps(found))
"""


def test_an_accepted_project_file_makes_the_installed_dbt_read_the_checked_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The check reads the project file itself, so its answer for each form of the entry is compared with the folder that the installed dbt takes from it."""
    monkeypatch.setattr(dbt_package_archive, "ROOT", tmp_path)
    projects = {}
    for number, (form, (entry, _takers)) in enumerate(ENTRY_FORMS.items()):
        root = projects[form] = tmp_path / str(number)
        synthetic_archive(root, TWO_PACKAGES)
        (root / "dbt/dbt_project.yml").write_text(f"name: sample\nversion: '1.0'\nprofile: sample\n{entry}\n")
    given = "/the/checked/folder"
    environment = {**os.environ, "DBT_PACKAGES_INSTALL_PATH": given, "OTHER_PATH": "/another/folder"}
    python = ROOT / ".tools/sqlfluff/bin/python"
    read = run_command(str(python), ["-c", FOLDERS_OF_DBT, *(str(root / "dbt") for root in projects.values())], cwd=tmp_path, env=environment, timeout=240)
    check(read.returncode == 0, f"the installed dbt gave no answer: {read.stderr[-600:]}")
    folders = json.loads(read.stdout.splitlines()[-1])
    wrong = {}
    for form, root in projects.items():
        takers = set()
        for taker in ("pinned", "synthetic"):
            if taker == "synthetic":
                (root / "dbt/package-lock.yml").unlink()
            try:
                (dbt_package_archive.synthetic_setting if taker == "synthetic" else dbt_package_archive.dbt_setting)(root / "dbt")
                takers.add(taker)
            except dbt_package_archive.ArchiveError as error:
                check("dbt/dbt_project.yml" in str(error) and PACKAGE_ENTRY.strip() in str(error), f"{form}: the file or the line is not named: {error}")
        folder = folders[str(root / "dbt")]
        safe = {"pinned": {given, None}, "synthetic": {given, "dbt_packages", None}}
        if takers != ENTRY_FORMS[form][1] or any(folder not in safe[taker] for taker in takers):
            wrong[form] = (sorted(takers), folder)
    check(not wrong, f"forms with the entries that took them and the folder that dbt reads: {wrong}")


@pytest.mark.parametrize(
    ("entry", "found"), [("", "has no packages-install-path"), ("packages-install-path: other_packages\n", "packages-install-path is 'other_packages'")]
)
def test_a_project_file_that_names_another_package_folder_stops_every_dbt_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, entry: str, found: str
) -> None:
    """The folder that a program checks and gives in the environment has no effect on such a project, so no program starts dbt on it."""
    root = tmp_path / "checkout"
    synthetic_archive(root, TWO_PACKAGES)
    project = root / "dbt/dbt_project.yml"
    project.write_text(f"name: sample\n{entry}")
    answers = package_consumers(root, monkeypatch)
    wrong = {name: answer for name, answer in answers.items() if "dbt_project.yml" not in answer or found not in answer or PACKAGE_ENTRY.strip() not in answer}
    check(not wrong, f"not refused with the file, the value and the line: {wrong}")


@pytest.mark.parametrize(
    ("entry", "folder"), [("", "dbt_packages"), ("packages-install-path: other_packages\n", "other_packages"), (PACKAGE_ENTRY, "dbt_packages")]
)
def test_the_installed_dbt_never_parses_a_project_with_changed_package_macros(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, entry: str, folder: str) -> None:
    """A real parse of a project that holds a changed copy of its package. dbt reads the pinned macro when the entry is the setting. Without the entry, or with
    another folder in it, dbt would read the changed one, so the parse is refused."""
    pinned, changed = ("{% macro text() %}" + word + "{% endmacro %}" for word in ("pinned", "changed"))
    synthetic_archive(tmp_path, {"shared": {"macros/text.sql": pinned.encode()}})
    monkeypatch.setattr(dbt_package_archive, "ROOT", tmp_path)
    project, work = tmp_path / "dbt", tmp_path / "work"
    work.mkdir()
    (project / "dbt_project.yml").write_text(f"name: sample\nversion: '1.0'\nprofile: sample\n{entry}")
    (project / "profiles.yml").write_text("sample:\n  target: lint\n  outputs:\n    lint: {type: duckdb, path: ':memory:'}\n")
    executable(project / "models/value.sql", "select '{{ shared.text() }}' as value\n")
    executable(project / folder / "shared/dbt_project.yml", "name: shared\nversion: '1.0.0'\n")
    executable(project / folder / "shared/macros/text.sql", changed)
    try:
        answer = dbt_manifest_labels.parse_manifest(project, project, work)["macros"]["macro.shared.text"]["macro_sql"]
    except dbt_package_archive.ArchiveError as error:
        answer = str(error)
    if entry == PACKAGE_ENTRY:
        check(answer == pinned, f"dbt read another macro than the pinned one: {answer}")
    else:
        check(str(project / "dbt_project.yml") in answer and PACKAGE_ENTRY.strip() in answer, f"dbt read the macros of {folder}: {answer}")
        check(not any(work.iterdir()) and not pinned_set(tmp_path).exists(), f"dbt was started or packages were installed: {sorted(work.iterdir())}")


# What can stand at the package folder of a project without a lock, beside whether the project is accepted.
PACKAGE_FOLDERS: dict[str, tuple[Callable[[Path, Path], object], bool]] = {
    "no folder": (lambda _folder, _package: None, True),
    "an empty folder": (lambda folder, _package: folder.mkdir(), True),
    "a package": (lambda folder, package: shutil.copytree(package, folder / "extra"), False),
    "a file": (lambda folder, _package: folder.touch(), False),
    "a link to packages": (lambda folder, package: folder.symlink_to(package.parent), False),
    "a link to an empty folder": (lambda folder, package: folder.symlink_to(package.parents[1] / "empty"), False),
    "a link to nothing": (lambda folder, _package: folder.symlink_to("nowhere"), False),
}


@pytest.mark.parametrize("entry", ["", PACKAGE_ENTRY], ids=["no entry", "the entry"])
@pytest.mark.parametrize("stands", PACKAGE_FOLDERS)
def test_the_installed_dbt_never_parses_a_project_without_a_lock_with_a_package(tmp_path: Path, stands: str, entry: str) -> None:
    """A real parse of a project that declares no package and has no lock. dbt reads each package that lies in the folder ``dbt_packages`` of such a project, so
    the parse is refused unless nothing is there. It gives the macros of the project otherwise."""
    project, work, package = tmp_path / "project", tmp_path / "work", tmp_path / "packages/extra"
    work.mkdir()
    (tmp_path / "empty").mkdir()
    executable(project / "dbt_project.yml", f"name: sample\nversion: '1.0'\nprofile: sample\n{entry}")
    executable(project / "profiles.yml", "sample:\n  target: lint\n  outputs:\n    lint: {type: duckdb, path: ':memory:'}\n")
    executable(project / "macros/own.sql", "{% macro own() %}1{% endmacro %}")
    executable(package / "dbt_project.yml", "name: extra\nversion: '1.0.0'\n")
    executable(package / "macros/unexpected.sql", "{% macro unexpected() %}1{% endmacro %}")
    make, accepted = PACKAGE_FOLDERS[stands]
    make(project / "dbt_packages", package)
    try:
        macros = dbt_manifest_labels.parse_manifest(project, project, work, synthetic=True)["macros"]
        answer = ", ".join(name for name in macros if name.startswith(("macro.sample.", "macro.extra.")))
    except dbt_package_archive.ArchiveError as error:
        answer = str(error)
    if accepted:
        check(answer == "macro.sample.own", f"not the macros of the project alone: {answer}")
    else:
        check(
            f"{project.resolve() / 'dbt_packages'} must be empty or absent for a project without a lock" in answer,
            f"dbt read a folder that nothing pins: {answer}",
        )
        check(not any(work.iterdir()), f"dbt was started: {sorted(work.iterdir())}")


def test_a_scratch_folder_keeps_the_pins_of_the_project_that_was_copied_first(tmp_path: Path) -> None:
    """The record beside a copy belongs to its project, so a project of another checkout is not copied beside it."""
    main, other = tmp_path / "main", tmp_path / "other"
    synthetic_archive(main, TWO_PACKAGES)
    synthetic_archive(other)
    scratch = tmp_path / "scratch"
    for name in ("first", "second"):
        copy = dbt_package_archive.copy_project(main / "dbt", scratch / name)
        check((copy.parent / dbt_package_archive.RECORD).read_bytes() == (main / dbt_package_archive.RECORD).read_bytes(), "the copy has other pins")
    with pytest.raises(dbt_package_archive.ArchiveError):
        dbt_package_archive.copy_project(other / "dbt", scratch / "third")
    check(not (scratch / "third").exists(), "a refused project was copied")


def test_dbt_deps_installs_into_the_checkout_whose_lock_it_reads(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``dbt deps`` in a linked worktree installs what that worktree locks, so it never replaces the packages of the main checkout."""
    linked = tmp_path / "linked"
    monkeypatch.setattr(launcher.run_lock, "main_checkout", lambda _: tmp_path / "main")
    given: list[str] = []

    class Client:
        """A launcher client that records the package folder of the attempt."""

        config = SimpleNamespace(root=linked, registry=SimpleNamespace(kind="real"))

        def allocate(self) -> str:
            return "allocation"

        def release_allocation(self, _allocation: str) -> None:
            """Nothing is held."""

        def principal_alloc(self, _allocation: str) -> dict[str, Any]:
            return {}

        def run_attempt(self, _principal: Any, _template: str, _launch: str, _arguments: Any, params: dict[str, Any], checkout: Path) -> Any:
            given.extend((params["packages_host"], str(checkout)))
            return SimpleNamespace(stdout="", stderr="", exit_code=0)

    client: Any = Client()
    code = launcher.dbt_command(client, ["deps"])
    check(code == 0 and given == [str(linked / dbt_package_archive.SETS), str(linked)], f"exit {code}: {given}")


def test_a_parse_of_another_project_gets_the_packages_that_it_pins(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The scope report parses any project folder. dbt gets what that project locks and not what the checkout of the report locks, and only a project that names
    no packages can be parsed without them."""
    here, other = tmp_path / "here", tmp_path / "other"
    synthetic_archive(here)
    synthetic_archive(other, TWO_PACKAGES)
    project, seen = other / "dbt", tmp_path / "seen"
    (project / "dbt_project.yml").write_text(f"name: other\n{PACKAGE_ENTRY}vars:\n  copy_tables: {{}}\n")
    program = tmp_path / "dbt_program"
    executable(program, f"#!/bin/sh\ncp -R \"$DBT_PACKAGES_INSTALL_PATH\" '{seen}'\nexit 1\n")
    monkeypatch.setattr(dbt_manifest_labels, "DBT", program)
    monkeypatch.setattr(dbt_package_archive, "ROOT", here)
    monkeypatch.setattr(scope, "ROOT", here)
    arguments = ["--out", str(tmp_path / "scope.json"), "--project", str(project), "--table-map", str(ROOT / scope.TABLE_MAP)]
    check(scope.main(arguments) == 2 and seen.is_dir(), "dbt was not started")
    check(package_files(seen) == pinned_files(TWO_PACKAGES), f"not the packages of the parsed project: {sorted(package_files(seen))}")

    shutil.rmtree(seen)
    (project / "dbt_packages").mkdir()
    check(scope.main([*arguments, "--no-packages"]) == 2 and not seen.exists(), "a project with a lock was parsed without its packages")
    (project / "package-lock.yml").unlink()
    check(scope.main([*arguments, "--no-packages"]) == 2 and seen.is_dir() and not package_files(seen), "a synthetic project was not parsed")


def test_a_fixture_build_gets_the_packages_that_the_project_of_the_case_pins(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A case keeps the project that it was made from, and its build gets the set of that project, also when the checkout pins other packages by then."""
    root, before, cases = tmp_path / "checkout", tmp_path / "before", tmp_path / "cases"
    synthetic_archive(root, OTHER_PACKAGES["another lock"])
    synthetic_archive(before, TWO_PACKAGES)
    shutil.copytree(before / dbt_package_archive.ARCHIVES, root / dbt_package_archive.ARCHIVES, dirs_exist_ok=True)
    pinned_copy(before / "dbt", cases / "case/project")
    given: list[Path] = []

    def launch(_template: str, _launch: str, _arguments: list[str], params: dict[str, Any], _case: str) -> None:
        given.append(Path(params["packages_host"]))
        raise CaseReady

    install_set(root, monkeypatch)
    for name, value in (("REPO_ROOT", root), ("CASES", cases), ("launch", launch)):
        monkeypatch.setattr(run_staging_e2e, name, value)
    with pytest.raises(CaseReady):
        run_staging_e2e.dbt_build("case", "fixture", project=True)
    check(given == [pinned_set(root).with_name(pinned_set(before).name)], f"not the set of the case: {given}")
    check(package_files(given[0]) == pinned_files(TWO_PACKAGES), f"dbt would run with other packages: {sorted(package_files(given[0]))}")


class CaseReady(Exception):
    """The fixture kit has the project and the packages of a case and goes on to its bronze files."""


def fixture_kit(root: Path, out: Path, monkeypatch: pytest.MonkeyPatch) -> Callable[[], None]:
    """The fixture kit in the checkout ``root`` with its folder at ``out``: a call makes one case and stops when its packages are ready."""
    (root / "dbt/seeds").mkdir()

    def ready(*_arguments: object) -> str:
        raise CaseReady

    for module, name, value in (
        (package_fixture, "OUT", out),
        (package_fixture, "ROOT", root),
        (run_staging_e2e, "fixture_csv", ready),
    ):
        monkeypatch.setattr(module, name, value)
    no_client: Any = None

    def make() -> None:
        with pytest.raises(CaseReady):
            package_fixture.make_case("case", package_fixture.Session(no_client, "none"))

    return make


def package_files(folder: Path) -> dict[str, bytes]:
    return {path.relative_to(folder).as_posix(): path.read_bytes() for path in folder.rglob("*") if path.is_file()}


def pinned_files(packages: Any) -> dict[str, bytes]:
    """The files of an installation of ``packages`` that ``synthetic_archive`` pinned."""
    return {
        f"{name}/{path}": content
        for name, listed in packages.items()
        for path, content in {"dbt_project.yml": f"name: {name}\nversion: '1.0.0'\n".encode(), **listed}.items()
    }


def test_the_fixture_kit_compares_the_packages_of_the_case_before_each_dbt_command(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The kit builds the project of its own checkout with the set that this project pins, not with what the main checkout pins. A project file, a set or an
    archive that changes after the case was made stops the next dbt command."""
    main, root, out = tmp_path / "main", tmp_path / "checkout", tmp_path / "out"
    synthetic_archive(main, OTHER_PACKAGES["another lock"])
    synthetic_archive(root, TWO_PACKAGES)
    monkeypatch.setattr(dbt_package_archive, "ROOT", root)
    monkeypatch.setattr(launcher.run_lock, "main_checkout", lambda _: main)
    fixture_kit(root, out, monkeypatch)()
    case = package_fixture.Case("case", next(out.glob("case--*")))
    folder = Path(case.params["packages_host"])
    check(folder == pinned_set(root) and package_files(folder) == pinned_files(TWO_PACKAGES), f"not the packages of the kit's checkout: {folder}")

    project = case.folder / "project/dbt_project.yml"
    text = project.read_text()
    project.write_text(text.replace(PACKAGE_ENTRY, "packages-install-path: other_packages\n"))
    with pytest.raises(package_fixture.FixtureError, match="packages-install-path is 'other_packages'"):
        _ = case.params
    project.write_text(text)
    rewrite(folder)
    with pytest.raises(package_fixture.FixtureError, match="is not the package set of its archive"):
        _ = case.params
    next((root / dbt_package_archive.ARCHIVES).rglob("*.tar")).unlink()
    with pytest.raises(package_fixture.FixtureError, match="have no verified archive"):
        _ = case.params


def staging_runner(root: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The staging runner in the checkout ``root``, which holds the snapshot of an earlier run. Returns the folder of that snapshot."""
    cases = root / "data/analytics/dbt/e2e"
    executable(cases / "_dbt_snapshot/dbt/models/earlier.sql", "select 1 as a\n")
    for name, value in (("REPO_ROOT", root), ("CASES", cases), ("DBT_SNAPSHOT", cases / "_dbt_snapshot/dbt")):
        monkeypatch.setattr(run_staging_e2e, name, value)
    return cases / "_dbt_snapshot"


def removals(allowed: Path, monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    """Record each recursive removal from now on, and fail before one of any other folder than ``allowed``."""
    remove, targets = shutil.rmtree, []

    def recorded(target: Path, *arguments: Any, **options: Any) -> None:
        targets.append(Path(target))
        check(Path(target) == allowed and not allowed.is_symlink(), f"the removal would reach {target}")
        remove(target, *arguments, **options)

    monkeypatch.setattr(shutil, "rmtree", recorded)
    return targets


def recorded_kit(out: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Callable[[str], Exception], list[Path]]:
    """The fixture kit with its folder at ``out``: a call makes a case of the given name up to its project and gives what stopped it. Each removal is recorded
    and none is done."""
    targets: list[Path] = []

    def ready(*_arguments: object) -> None:
        raise CaseReady

    monkeypatch.setattr(package_fixture, "OUT", out)
    monkeypatch.setattr(run_staging_e2e, "fixture_project", ready)
    monkeypatch.setattr(shutil, "rmtree", lambda target, **_options: targets.append(Path(target)))
    no_client: Any = None

    def make(name: str) -> Exception:
        with pytest.raises((CaseReady, package_fixture.FixtureError)) as stop:
            package_fixture.make_case(name, package_fixture.Session(no_client, "none"))
        return stop.value

    return make, targets


@pytest.mark.parametrize(
    "name", ["check_a_x/../../other", "check_a_*/../../other", "*", "check_a_?--0123abcd/..", "[a-z]*", "..", ".hidden", "", "two words", "check_a\n"]
)
def test_the_fixture_kit_refuses_a_case_name_that_is_not_one_plain_word(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    """A part of the name is typed by a person, and the kit removes the earlier folders of a name. A path or a pattern in it is refused before any removal."""
    out = tmp_path / "out"
    for folder in (out / "check_a_x", out / "check_a_y--0123abcd", tmp_path / "other--0123abcd"):
        folder.mkdir(parents=True)
    before = sorted(tmp_path.rglob("*"))
    make, targets = recorded_kit(out, monkeypatch)
    stop = make(name)
    check(targets == [], f"the removal would reach {[str(target.resolve().relative_to(tmp_path.resolve())) for target in targets]}")
    check("is not one plain word" in str(stop) and sorted(tmp_path.rglob("*")) == before, f"the name was not refused first: {stop!r}")


def test_the_fixture_kit_removes_only_the_earlier_folders_of_its_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An earlier folder is a real folder directly in the kit's folder, with the name, two hyphens and 8 hexadecimal digits. Anything else stays."""
    out = tmp_path / "out"
    for name in ("case--0123abcd", "case--notes", "case--0123abcde", "case--x--0123abcd", "other--0123abcd", "records/case--89abcdef"):
        (out / name).mkdir(parents=True)
    (out / "case--11111111").write_text("a file\n")
    (out / "case--22222222").symlink_to(out / "other--0123abcd", target_is_directory=True)
    make, targets = recorded_kit(out, monkeypatch)
    stop = make("case")
    check(isinstance(stop, CaseReady), f"the kit did not go on to the project: {stop!r}")
    check(targets == [out / "case--0123abcd"], f"not the earlier folder of the case alone: {sorted(target.name for target in targets)}")


def test_a_snapshot_after_a_case_of_the_fixture_kit_leaves_the_checkout_alone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The kit and the staging runner can work in one process. The kit makes its case from the project of its checkout, and the runner then still replaces its
    own snapshot and nothing else."""
    root = tmp_path / "checkout"
    synthetic_archive(root, TWO_PACKAGES)
    monkeypatch.setattr(dbt_package_archive, "ROOT", root)
    marker = root / "work_of_a_person.txt"
    marker.write_text("not in Git\n")
    snapshot, out = staging_runner(root, monkeypatch), root / "data/package_fixture"
    fixture_kit(root, out, monkeypatch)()
    made = next(out.glob("case--*")) / "project"
    check(not (made / "models/earlier.sql").exists() and (made / "dbt_project.yml").is_file(), "the kit did not take the project of its checkout")
    targets = removals(snapshot, monkeypatch)
    run_staging_e2e.snapshot_dbt()
    check(targets == [snapshot] and marker.read_text() == "not in Git\n", f"not the snapshot alone was removed: {targets}")
    check(package_files(snapshot / "dbt") == package_files(root / "dbt"), f"not a new snapshot of the project: {sorted(package_files(snapshot))}")


@pytest.mark.parametrize("place", ["the project of the checkout", "a folder beside the snapshot", "a link in the place of the snapshot"])
def test_the_staging_runner_refuses_to_remove_any_folder_but_its_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, place: str) -> None:
    """The removal is recursive, so a target that another module or a link moved is refused before anything is removed."""
    root = tmp_path / "checkout"
    synthetic_archive(root, TWO_PACKAGES)
    snapshot = staging_runner(root, monkeypatch)
    if place == "a link in the place of the snapshot":
        snapshot.rename(root / "moved")
        snapshot.symlink_to(root / "moved")
    else:
        moved = root / "dbt" if place == "the project of the checkout" else snapshot.parent / "dbt"
        monkeypatch.setattr(run_staging_e2e, "DBT_SNAPSHOT", moved)
    before = state(root)
    targets = removals(snapshot, monkeypatch)
    with pytest.raises(RuntimeError, match="not the snapshot folder of the fixture cases. Nothing was removed"):
        run_staging_e2e.snapshot_dbt()
    check(not targets and state(root) == before, f"a removal was started or the checkout was changed: {targets}")


def test_the_project_evaluator_takes_its_packages_from_the_pinned_archive(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The evaluator run publishes the archive's packages, runs no ``dbt deps`` and stops before dbt when the set differs or the archive is missing."""
    root = tmp_path / "checkout"
    synthetic_archive(root, TWO_PACKAGES)
    executable(root / "dbt_program", "")
    monkeypatch.setattr(dbt_package_archive, "ROOT", root)
    for name, value in (("ROOT", root), ("DBT", root / "dbt_program"), ("PROJECT", root / "dbt"), ("WORK", root / "work")):
        monkeypatch.setattr(run_project_evaluator, name, value)
    commands: list[str] = []

    def dbt(program: str, args: list[str], **kwargs: Any) -> CompletedProcess[str]:
        """Answer the dbt commands of the run: the evaluator node is listed only on request, and the build has one passing result."""
        commands.append(args[0])
        check(kwargs["env"]["DBT_PACKAGES_INSTALL_PATH"] == str(pinned_set(root)), f"dbt was given {kwargs['env']['DBT_PACKAGES_INSTALL_PATH']}")
        if args[0] == "build":
            (root / "work/target").mkdir(parents=True)
            (root / "work/target/run_results.json").write_text('{"results": [{"status": "pass", "unique_id": "test.dbt_project_evaluator.rule"}]}')
        return CompletedProcess([program, *args], 0, "a_node\n" if "--vars" in args else "", "")

    monkeypatch.setattr(run_project_evaluator, "run_command", dbt)
    monkeypatch.setattr(sys, "argv", ["run_project_evaluator", "--output", str(tmp_path / "report.json")])
    code = run_project_evaluator.main()
    check(code == 0 and commands == ["ls", "ls", "build"], f"exit {code}, dbt commands {commands}: {(tmp_path / 'report.json').read_text()}")
    check(package_files(pinned_set(root)) == pinned_files(TWO_PACKAGES), f"not the archive's packages: {sorted(package_files(pinned_set(root)))}")

    for stop in (lambda: rewrite(pinned_set(root)), next((root / dbt_package_archive.ARCHIVES).rglob("*.tar")).unlink):
        stop()
        commands.clear()
        check(run_project_evaluator.main() == 1 and commands == [], f"the run must stop before dbt: {commands}")


def test_lint_tools_partial_switch_failure_rolls_back_already_switched_link(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """If switching check-jsonschema fails after import-linter switched, import-linter rolls back to its old target."""
    root = tmp_path / "batch"
    (root / "config").mkdir(parents=True)
    repo_root = Path(__file__).resolve().parents[1]
    shutil.copy(repo_root / "pyproject.toml", root)
    shutil.copy(repo_root / "config/quality_tools.json", root / "config")
    tools = root / ".tools"
    tools.mkdir()
    log = tmp_path / "calls.log"
    b = builder(tmp_path / "builder" / f"python{PROJECT}", f"{PROJECT}.4", log)
    monkeypatch.setenv("PATH", str(system_folder(tmp_path)))
    monkeypatch.setenv(VARIABLE, str(b))
    monkeypatch.setattr(python_version, "ROOT", root)
    monkeypatch.setattr(install_lint_tools, "ROOT", root)
    monkeypatch.setattr(install_lint_tools, "MANIFEST", root / "config/quality_tools.json")

    for name in install_lint_tools.TOOLS:
        old = tools / f"{name}-0000000000000000"
        old.mkdir()
        (old / "marker").write_text("old")
        (tools / name).symlink_to(old.name)

    def fake_prepare(name: str, token: str) -> tuple[str, tuple[Path, Path, os.stat_result] | None]:
        dest = tools / name
        gen = tools / f"{name}-1111111111111111"
        python_version.create_generation(gen, token)
        (gen / "marker").write_text("new")
        return f"installed  {name}", (dest, gen, os.lstat(gen))

    monkeypatch.setattr(install_lint_tools, "prepare", fake_prepare)
    real_replace = os.replace

    def fail_second_switch(source: str | Path, target: str | Path) -> None:
        if str(target) == str(tools / "check-jsonschema"):
            raise OSError("injected switch failure")
        real_replace(source, target)

    monkeypatch.setattr(os, "replace", fail_second_switch)
    monkeypatch.setattr(sys, "argv", ["install_lint_tools"])
    with pytest.raises(OSError, match="injected switch failure"):
        install_lint_tools.main()
    for name in install_lint_tools.TOOLS:
        check(os.readlink(tools / name) == f"{name}-0000000000000000", f"{name} not rolled back: {os.readlink(tools / name)}")
        check([p.name for p in tools.glob(f"{name}-*")] == [f"{name}-0000000000000000"], f"{name} leftover: {list(tools.glob(f'{name}-*'))}")
        check(not (tools / f"{name}.switch-journal").exists(), f"{name} journal left behind")


@pytest.mark.parametrize("tool", INSTALLERS)
def test_stale_journal_blocks_standalone_installers_at_start(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str) -> None:
    """Stale journals beside a tool link block standalone installers at start without building or rolling back."""
    case = Case(tmp_path, monkeypatch, tool)
    check(case.run().startswith("installed"), f"{tool}: install A must succeed")
    old = case.target().name
    builder(case.builder, f"{PROJECT}.5", case.log)
    check(case.run().startswith("installed"), f"{tool}: install B must succeed")
    new = case.target().name
    check(old != new, "A and B must differ")

    journal = case.destination.with_name(f"{case.destination.name}.switch-journal")
    payload = {"link": str(case.destination), "old": old, "new": new, "token": "f" * 32}
    journal.write_text(json.dumps(payload), encoding="utf-8")
    before = case.store()
    calls_before = len(case.calls())

    builder(case.builder, f"{PROJECT}.6", case.log)
    with pytest.raises(SystemExit) as stopped:
        case.run()
    message = str(stopped.value)
    check(case.target().name == new and (case.destination.parent / old).is_dir(), f"{tool}: link must remain on B and A must stay: {message}")
    check(case.store() == before, f"{tool}: stale journal refusal must change nothing")
    check(len(case.calls()) == calls_before, f"{tool}: no build may run before stale-journal refusal: {case.calls()[calls_before:]}")
    check(old in message and new in message and "--resolve-journal" in message and "keep-current|keep-old" in message, f"{tool}: {message}")


@pytest.mark.parametrize("name", install_lint_tools.TOOLS)
def test_a_stale_journal_on_any_lint_tool_stops_the_batch_before_it_builds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    """The default batch checks every tool link for a journal before it builds the first one."""
    case = Case(tmp_path, monkeypatch, name)
    (case.work / ".tools").mkdir()
    journal = case.destination.with_name(f"{name}.switch-journal")
    journal.write_text(json.dumps({"link": str(case.destination), "old": "a", "new": "b", "token": "f" * 32}), encoding="utf-8")
    monkeypatch.setattr(python_version, "ROOT", case.work)
    monkeypatch.setattr(install_lint_tools, "ROOT", case.work)
    monkeypatch.setattr(sys, "argv", ["install_lint_tools"])
    with pytest.raises(SystemExit) as stopped:
        install_lint_tools.main()
    check("--resolve-journal" in str(stopped.value), f"{stopped.value}")
    check(case.calls() == [] and sorted(path.name for path in (case.work / ".tools").iterdir()) == [journal.name], f"nothing may be built: {case.calls()}")


@pytest.mark.parametrize("action", ["--confirm", "--rollback"])
def test_an_installer_inside_an_install_run_journals_with_the_run_token(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, action: str) -> None:
    """Inside an install run (the token is in HAI_INSTALL_RUN_TOKEN) an installer leaves its journal for that run to confirm or roll back."""
    case = Case(tmp_path, monkeypatch, "dvc")
    check(case.run().startswith("installed"), "install A must succeed")
    old = case.target().name
    token = "9" * 32
    monkeypatch.setenv("HAI_INSTALL_RUN_TOKEN", token)
    builder(case.builder, f"{PROJECT}.5", case.log)
    check(case.run().startswith("installed"), "install B must succeed")
    new = case.target().name
    journal = case.destination.with_name("dvc.switch-journal")
    check(journal.is_file() and json.loads(journal.read_text(encoding="utf-8")).get("token") == token, "the journal carries the run's token")

    env = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1])}
    command = ["-m", "scripts.quality.python_version", action, ".tools/dvc", "--token", token]
    result = run_command(TEST_PYTHON, command, cwd=case.work, env=env, timeout=60)
    check(result.returncode == 0 and not journal.exists(), f"{action}: {result.returncode} {result.stderr}")
    check(case.target().name == (new if action == "--confirm" else old), f"{action}: {case.target().name}")
    check((case.work / ".tools" / old).is_dir(), f"{action}: the prior generation stays")
    check((case.work / ".tools" / new).is_dir() == (action == "--confirm"), f"{action}: only a rollback removes this run's new generation")


@pytest.mark.parametrize("choice", ["keep-current", "keep-old"])
def test_standalone_sigterm_after_switch_leaves_journal_and_resolves(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, choice: str) -> None:
    """A standalone installer killed by SIGTERM right after os.replace leaves its journal; the next run refuses until --resolve-journal runs."""
    case = Case(tmp_path, monkeypatch, "dvc")
    exports = tmp_path / "exports"
    lock_env.write_files("dvc", exports)
    check(case.run().startswith("installed"), "install A must succeed")
    gen_a = case.target().name
    builder(case.builder, f"{PROJECT}.5", case.log)

    runner = tmp_path / "sigterm_dvc.py"
    runner.write_text(
        "import os, signal, sys\n"
        "from pathlib import Path\n"
        "from scripts.quality import install_dvc, python_version\n"
        "real_replace = os.replace\n"
        "dest = Path(sys.argv[1])\n"
        "def sigterm_after_switch(src, dst):\n"
        "    real_replace(src, dst)\n"
        "    if str(dst) == str(dest):\n"
        "        os.kill(os.getpid(), signal.SIGTERM)\n"
        "os.replace = sigterm_after_switch\n"
        "python_version.ROOT = Path(sys.argv[2])\n"
        "install_dvc.ROOT = Path(sys.argv[2])\n"
        "install_dvc.DESTINATION = dest\n"
        "install_dvc.install(Path(sys.argv[3]), Path(sys.argv[4]), dest)\n",
        encoding="utf-8",
    )
    repo_root = Path(__file__).resolve().parents[1]
    env = {
        **os.environ,
        "PYTHONPATH": str(repo_root),
        "PATH": f"{system_folder(tmp_path)}{os.pathsep}{os.environ['PATH']}",
        VARIABLE: str(case.builder),
    }
    killed = run_command(
        TEST_PYTHON,
        [str(runner), str(case.destination), str(case.work), str(exports / "requirements.txt"), str(exports / "build_requirements.txt")],
        cwd=case.work,
        env=env,
        timeout=60,
    )
    check(killed.returncode != 0, f"expected SIGTERM nonzero exit: {killed.returncode} {killed.stderr}")
    gen_b = case.target().name
    journal = case.destination.with_name("dvc.switch-journal")
    check(gen_b != gen_a and journal.is_file(), f"SIGTERM after switch left link {gen_b} and journal")

    with pytest.raises(SystemExit) as refused:
        case.run()
    check("--resolve-journal" in str(refused.value), f"{refused.value}")

    resolve = run_command(
        TEST_PYTHON,
        ["-m", "scripts.quality.python_version", "--resolve-journal", ".tools/dvc", choice],
        cwd=case.work,
        env={**os.environ, "PYTHONPATH": str(repo_root)},
        timeout=60,
    )
    check(resolve.returncode == 0, f"{choice}: {resolve.stdout} {resolve.stderr}")
    check(not journal.exists(), f"{choice}: journal removed")
    expected_name = gen_b if choice == "keep-current" else gen_a
    check(case.target().name == expected_name, f"{choice}: link must point to {expected_name}, got {case.target().name}")
    check((case.work / ".tools" / gen_a).is_dir() and (case.work / ".tools" / gen_b).is_dir(), f"{choice}: no generation removed")

    builder(case.builder, f"{PROJECT}.6", case.log)
    check(case.run().startswith("installed"), f"{choice}: next install after resolution must succeed")


@pytest.mark.parametrize(
    ("place", "reported", "refusal"),
    [
        (".tools/checkov/bin/checkov", "{pinned}", ""),
        (".tools/checkov/bin/checkov", "0.0.1", "checkov must be version {pinned}, found '0.0.1'"),
        (".tools/checkov/bin/checkov", "{pinned}rc1", "checkov must be version {pinned}, found '{pinned}rc1'"),
        (".tools/bin/checkov", "{pinned}", "checkov {pinned} is not installed at {root}/.tools/checkov/bin/checkov"),
    ],
)
def test_checkov_runs_only_from_its_own_environment_at_exactly_the_pinned_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, place: str, reported: str, refusal: str
) -> None:
    """The Terraform static checks start the program that ``lint_tools.program`` gives, so another copy or another version must stop them."""
    (tmp_path / "config").mkdir()
    shutil.copy(ROOT / "config/quality_tools.json", tmp_path / "config")
    pinned = lint_tools.pin("checkov")["version"]
    executable = tmp_path / place
    executable.parent.mkdir(parents=True)
    executable.write_text(f"#!/bin/sh\necho {reported.format(pinned=pinned)}\n", encoding="utf-8")
    executable.chmod(0o755)
    monkeypatch.setattr(lint_tools, "ROOT", tmp_path)
    if not refusal:
        check(lint_tools.program("checkov") == str(executable), "the pinned program of its own environment must be used")
        return
    with pytest.raises(ValueError) as refused:
        lint_tools.program("checkov")
    expected = refusal.format(pinned=pinned, root=tmp_path)
    check(expected in str(refused.value), f"expected {expected!r}: {refused.value}")
