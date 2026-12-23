"""The retention report of the linked environments (register findings H1, M1 and L2 of Python 3.13 design 2, round 3; owner decision A, Dec 11 2026, rule 42).

Nothing here removes anything. The helper's ``--report`` runs as ``scripts/install.sh`` runs it as its last step: it lists every entry of ``.venvs`` and
``.tools``, says which generation folders a link reaches (compared by filesystem identity, with every link on the way followed, so an alias of any shape, a
link through an intermediate link and a case alias count) and names the others as unreferenced. It prints no deletion command, renames nothing and
never claims a folder is unused when it could not read every place a link might be. Every case runs in a disposable scratch checkout.
"""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

import pytest

from scripts.process import CompletedProcess, run_command
from scripts.quality import python_version
from tests.support import check, environment_without_builder

ROOT = Path(__file__).resolve().parents[1]
OLD = "0123456789abcdef"
NEW = "fedcba9876543210"
OLDEST = "00000000deadbeef"
FORBIDDEN = ("rm -", "rm ", "removed", "removes", "removal", "remove ", "delete", "deleting", "deletion", "unlink", "cleanup")


def checkout(tmp_path: Path) -> Path:
    """A scratch checkout (its name holds an apostrophe and a space): the project's version, the real tool manifest and empty ``.venvs`` and ``.tools``."""
    root = tmp_path / "it's a checkout"
    (root / "config").mkdir(parents=True)
    (root / "pyproject.toml").write_text(f'[project]\nrequires-python = "=={python_version.version()}.*"\n')
    shutil.copy(ROOT / "config/quality_tools.json", root / "config/quality_tools.json")
    (root / ".venvs").mkdir()
    (root / ".tools").mkdir()
    return root


def generation(parent: Path, name: str, data: str = "environment") -> Path:
    """A real folder named ``name`` with one file and one nested folder in it."""
    folder = parent / name
    (folder / "nested").mkdir(parents=True)
    (folder / "marker").write_text(data)
    (folder / "nested" / "file").write_text(data)
    return folder


def report(root: Path) -> CompletedProcess[str]:
    """The helper's ``--report``, run as the install script runs it: from the checkout, on the helper's own module."""
    return run_command(
        sys.executable,
        ["-m", "scripts.quality.python_version", "--report"],
        cwd=root,
        env={**environment_without_builder(), "PYTHONPATH": str(ROOT)},
        timeout=60,
    )


def tree(root: Path) -> dict[str, bytes | str]:
    """Every file's bytes, every link's text and every folder under ``root``."""
    return {
        str(path.relative_to(root)): (f"-> {os.readlink(path)}" if path.is_symlink() else path.read_bytes() if path.is_file() else "folder")
        for path in sorted(root.rglob("*"))
    }


def line_of(result: CompletedProcess[str], name: str) -> str:
    """The report line that names ``name``; empty when none does."""
    return next((line for line in result.stdout.splitlines() if f"/{name}:" in line), "")


def unchanged(root: Path, before: dict[str, bytes | str], result: CompletedProcess[str]) -> None:
    """The report succeeded, changed nothing and printed no deletion text, a deletion command or a claim to have removed anything."""
    check(result.returncode == 0, f"{result.returncode} {result.stdout} {result.stderr}")
    check(tree(root) == before, f"nothing changes: {sorted(tree(root))}")
    text = (result.stdout + result.stderr).lower()
    check(not any(word in text for word in FORBIDDEN), f"no deletion text or command is printed: {text}")


def test_an_unreferenced_generation_is_reported_and_kept_and_no_deletion_is_printed(tmp_path: Path) -> None:
    root = checkout(tmp_path)
    old, current = generation(root / ".tools", f"dvc-{OLD}"), generation(root / ".tools", f"dvc-{NEW}")
    (root / ".tools/dvc").symlink_to(current.name)
    before = tree(root)
    result = report(root)
    unchanged(root, before, result)
    check("unreferenced" in line_of(result, old.name), f"the candidate is named as unreferenced: {result.stdout}")
    check("in use" in line_of(result, current.name), f"the linked one is named as in use: {result.stdout}")


def test_a_second_link_into_a_generation_keeps_it_in_use_whatever_the_link_shape(tmp_path: Path) -> None:
    """Register H1, first reproduction: a link to a file inside the generation, and one under a preserved subfolder, both make it in use."""
    root = checkout(tmp_path)
    old = generation(root / ".tools", f"dvc-{OLD}", "old")
    (root / ".tools/alternate-dvc-entry").symlink_to(f"{old.name}/marker")
    (root / ".tools/preserved").mkdir()
    sole = generation(root / ".tools", f"dvc-{NEW}", "sole")
    (root / ".tools/preserved/backup").symlink_to(f"../{sole.name}")
    before = tree(root)
    result = report(root)
    unchanged(root, before, result)
    check("in use" in line_of(result, old.name) and "in use" in line_of(result, sole.name), f"both are in use: {result.stdout}")


def test_a_link_through_an_intermediate_link_keeps_the_generation_that_holds_that_link(tmp_path: Path) -> None:
    """Register H1, second reproduction: ``.venv`` names ``.venvs/<generation>/hop``, a link to a folder outside; the generation holds the intermediate link."""
    root = checkout(tmp_path)
    name = f"py{python_version.version().replace('.', '')}-{OLD}"
    old = generation(root / ".venvs", name)
    outside = tmp_path / "outside"
    outside.mkdir()
    (old / "hop").symlink_to(outside)
    (root / ".venv").symlink_to(f".venvs/{name}/hop")
    before = tree(root)
    result = report(root)
    unchanged(root, before, result)
    check("in use" in line_of(result, name), f"the generation that holds the intermediate link is in use: {result.stdout}")


def case_insensitive(folder: Path) -> bool:
    (folder / "probe_case").mkdir()
    return (folder / "PROBE_CASE").exists()


def test_a_case_alias_is_the_same_folder_by_identity(tmp_path: Path) -> None:
    """Register H1, third reproduction: ``.tools/dvc`` names ``DVC-FEDCBA9876543210``, which the volume identifies as the lower-case generation."""
    root = checkout(tmp_path)
    if not case_insensitive(tmp_path):
        pytest.skip("this volume is case sensitive: the two spellings are two folders")
    sole = generation(root / ".tools", f"dvc-{NEW}")
    (root / ".tools/dvc").symlink_to(f"DVC-{NEW.upper()}")
    before = tree(root)
    result = report(root)
    unchanged(root, before, result)
    check("in use" in line_of(result, sole.name), f"the sole active generation is in use: {result.stdout}")


def test_a_place_that_cannot_be_listed_makes_the_report_name_what_it_cannot_tell(tmp_path: Path) -> None:
    """Register H1, fourth reproduction: the only link lives under a folder the report cannot read. No generation is called unreferenced then."""
    if os.geteuid() == 0:
        pytest.skip("root reads every folder")
    root = checkout(tmp_path)
    old = generation(root / ".venvs", f"py{python_version.version().replace('.', '')}-{OLD}")
    (root / ".tools/preserved").mkdir()
    (root / ".tools/preserved/link").symlink_to(f"../../.venvs/{old.name}")
    (root / ".tools/preserved").chmod(0)
    try:
        result = report(root)
        (root / ".tools/preserved").chmod(0o755)
        check(result.returncode == 0 and "Traceback" not in result.stderr, f"no traceback and no failure: {result.returncode} {result.stderr}")
        check(old.is_dir(), "nothing was changed")
        line = line_of(result, old.name)
        check("unreferenced" not in line and "cannot" in line, f"the report says it cannot tell: {result.stdout}")
    finally:
        (root / ".tools/preserved").chmod(0o755)


def test_an_occupied_retirement_name_is_listed_with_no_instruction(tmp_path: Path) -> None:
    """Register M1: a folder named ``<generation>.removing`` that a link names is listed, with no command to delete it and no claim that it is unused."""
    root = checkout(tmp_path)
    generation(root / ".tools", f"dvc-{OLD}")
    taken = generation(root / ".tools", f"dvc-{OLD}.removing", "linked")
    (root / ".tools/archived-dvc").symlink_to(taken.name)
    before = tree(root)
    result = report(root)
    unchanged(root, before, result)
    check("unused" not in result.stdout.lower() and taken.name in result.stdout, f"the folder is named and not called unused: {result.stdout}")


def test_every_other_entry_is_listed_as_kept(tmp_path: Path) -> None:
    """Register L2: the report lists each ordinary entry (an archive link, a folder of the user's own, a leftover new link), as the documents say."""
    root = checkout(tmp_path)
    keep = generation(root / ".tools", f"dvc-{NEW}")
    (root / ".tools/dvc").symlink_to(keep.name)
    (root / ".tools/archive").symlink_to(keep.name)
    generation(root / ".tools", "my-own-notes", "mine")
    (root / ".tools/dvc.switch-1-ab").symlink_to(keep.name)
    generation(root / ".venvs", "something-else")
    before = tree(root)
    result = report(root)
    unchanged(root, before, result)
    for name in ("archive", "my-own-notes", "dvc.switch-1-ab", "something-else"):
        check(name in result.stdout, f"{name} is listed: {result.stdout}")


@pytest.mark.parametrize("parent", [".tools", ".venvs"])
def test_a_store_that_is_a_link_or_a_file_is_named_and_nothing_in_it_is_judged(tmp_path: Path, parent: str) -> None:
    root = checkout(tmp_path)
    shutil.rmtree(root / parent)
    outside = tmp_path / "elsewhere"
    generation(outside, f"dvc-{OLD}")
    (root / parent).symlink_to(outside)
    before = tree(root)
    result = report(root)
    unchanged(root, before, result)
    check("unreferenced" not in result.stdout and parent in result.stdout, f"the store is named, nothing in it is called unreferenced: {result.stdout}")


def test_a_linked_worktree_reports_nothing_about_the_owners_folders(tmp_path: Path) -> None:
    root = checkout(tmp_path)
    (root / ".git").write_text("gitdir: /main/.git/worktrees/name\n")
    generation(root / ".tools", f"dvc-{OLD}")
    before = tree(root)
    result = report(root)
    unchanged(root, before, result)
    check("unreferenced" not in result.stdout, f"{result.stdout}")
