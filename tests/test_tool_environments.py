"""Each installer of a private tool environment in ``.tools`` builds it with the configured builder at its final path and links the tool's name to it.

Contract: ``current()`` of the SQLFluff, DVC and lint-tool installers is true only when the environment's own python reports the version that
``requires-python`` declares, its saved requirements equal the lock export and its tool reports the pinned version. ``install()`` builds the environment
with the one configured builder (``HAI_PYTHON_BUILDER``, else ``config/python_builder.txt``; never a python found on PATH) in ``<destination>-<16 hex>``,
named by its inputs, links the destination to it by one rename and removes the folder the old link named only after that. A failure before the switch
leaves the old link and folder byte for byte; a rerun with the same inputs changes nothing; a half-built folder is removed and built again.
"""

from __future__ import annotations

import functools
import json
import os
import re
import shutil
import sys
import tempfile
from pathlib import Path

import pytest

from scripts.process import CompletedProcess, SubprocessError, run_command
from scripts.quality import install_dvc, install_lint_tools, install_sqlfluff, lock_env, python_version
from tests.support import DIST_INFO_SCRIPT, check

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
    """Register b949687 finding 1: a KeyboardInterrupt right after os.replace rolls back the journaled switch, restores the old link, removes only the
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
    """Register finding 5: current means the installed distributions equal the lock, so a run with a missing locked package, a wrong version or an extra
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
    """Register finding 4: from a linked worktree the installer builds, switches and removes nothing in the owner checkout's ``.tools``: a current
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
    """Register b949687 finding 2 (check_callers standalone): dbt deps failure and second lint-tool pip failure leave all public links untouched."""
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
        """Answer the installers' program runs without starting one: each tool's version, the dbt packages step (it fails) and pip."""
        if args == ["--version"]:
            return CompletedProcess([program, *args], 0, Path(program).read_text().splitlines()[-1] + "\n", "")
        if Path(program).name == "dbt":
            return CompletedProcess([program, *args], 47, "fixture dbt deps failure\n", "")
        check(tuple(args[:3]) == ("-m", "pip", "install"), f"an unexpected program run: {program} {args}")
        folder = Path(program).parent.parent
        if folder.name.startswith("check-jsonschema"):
            return run_command(sys.executable, ["-c", "import sys; sys.stderr.write('fixture pip failure'); sys.exit(9)"], timeout=30)
        for line in Path(args[args.index("-r") + 1]).read_text().splitlines():
            dist, version = line.split("==")
            add_metadata(folder, dist, version)
            make_exec(folder, {"import-linter": "lint-imports"}.get(dist, dist), version)
            if dist == "sqlfluff":
                make_exec(folder, "dbt", version)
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
    monkeypatch.setattr(install_sqlfluff, "DBT_PROJECT", root / "dbt")
    monkeypatch.setattr(install_sqlfluff, "DBT_WORK", root / "dbt/scratch")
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


def test_lint_tools_partial_switch_failure_rolls_back_already_switched_link(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Register b949687 finding 2: if switching check-jsonschema fails after import-linter switched, import-linter rolls back to its old target."""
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
