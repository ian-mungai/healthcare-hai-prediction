"""The one upgrade script that moves a checkout from folder environments to linked ones (register finding 6, Python 3.13 design 2, round 1).

Every case copies the layout into a scratch folder: ``.venv`` and some ``.tools/<tool>`` as real folders (as before the upgrade), some already links, and
folders the script must never touch. The script runs with ``--root`` on that copy; nothing in the repository's own ``.venv`` or ``.tools`` is read.
"""

from __future__ import annotations

import json
import os
import shlex
import shutil
import sys
from pathlib import Path

import pytest

from scripts.process import CompletedProcess, run_command
from scripts.quality import check_tools
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
DIGEST = "0123456789abcdef"


def layout(tmp_path: Path) -> Path:
    """A scratch checkout: the real manifest, and the environments an old install left (real folders with a marker file each)."""
    root = tmp_path / "it's a scratch checkout"
    (root / "config").mkdir(parents=True)
    shutil.copy(ROOT / "config/quality_tools.json", root / "config/quality_tools.json")
    for place in (".venv", ".tools/dvc", ".tools/import-linter", ".tools/yamllint", ".tools/bin", ".tools/evidently", ".tools/markdownlint-cli2"):
        (root / place).mkdir(parents=True)
        (root / place / "marker").write_text(f"{place}\n")
    (root / f".tools/sqlfluff-{DIGEST}").mkdir()
    (root / ".tools/sqlfluff").symlink_to(f"sqlfluff-{DIGEST}")
    return root


def tree(root: Path) -> dict[str, bytes | str]:
    return {
        str(path.relative_to(root)): (f"-> {os.readlink(path)}" if path.is_symlink() else path.read_bytes() if path.is_file() else "folder")
        for path in sorted(root.rglob("*"))
    }


def run(root: Path, *arguments: str) -> CompletedProcess[str]:
    return run_command(sys.executable, ["-m", "scripts.quality.upgrade_environments", "--root", str(root), *arguments], cwd=ROOT, timeout=60)


def test_it_covers_every_environment_the_manifest_lists_and_the_leftover_yamllint() -> None:
    names = check_tools.lock_environments(json.loads((ROOT / "config/quality_tools.json").read_text())["tools"])
    expected = {".venv", *(f".tools/{name}" for name in names), ".tools/yamllint"}
    from scripts.quality import upgrade_environments

    check(set(upgrade_environments.environments(ROOT)) == expected, f"{upgrade_environments.environments(ROOT)} {expected}")


def test_a_dry_run_changes_nothing_and_names_each_step(tmp_path: Path) -> None:
    root = layout(tmp_path)
    before = tree(root)
    result = run(root)
    check(result.returncode == 0, f"{result.returncode} {result.stderr}")
    check(tree(root) == before, "a dry run must change nothing")
    for named in (".venv", ".tools/dvc", ".tools/import-linter", ".tools/yamllint"):
        check(f"{named}.retired" in result.stdout, f"the step for {named} is shown: {result.stdout}")
    check(".tools/sqlfluff" in result.stdout and "already a link" in result.stdout, f"a link is named and skipped: {result.stdout}")
    check("dry run" in result.stdout, result.stdout)


def test_apply_renames_only_real_folders_aside_and_leaves_links_and_other_folders(tmp_path: Path) -> None:
    root = layout(tmp_path)
    result = run(root, "--apply")
    check(result.returncode == 0, f"{result.returncode} {result.stdout} {result.stderr}")
    for named in (".venv", ".tools/dvc", ".tools/import-linter", ".tools/yamllint"):
        check(not os.path.lexists(root / named) and (root / f"{named}.retired/marker").read_text() == f"{named}\n", f"{named} was renamed aside whole")
    check((root / ".tools/sqlfluff").is_symlink(), "an existing link stays")
    for named in (".tools/bin", ".tools/evidently", ".tools/markdownlint-cli2"):
        check((root / named / "marker").exists(), f"{named} is not an environment the manifest lists and stays")
    check("bash scripts/install.sh" in result.stdout, "the next step is named")
    check(
        "rm " not in result.stdout and "kept" in result.stdout and (root / ".venv.retired").is_dir(), "the retired folders are listed, with no deletion command"
    )


def test_a_replay_changes_nothing_and_never_moves_a_new_link_aside(tmp_path: Path) -> None:
    root = layout(tmp_path)
    check(run(root, "--apply").returncode == 0, "the first run")
    (root / ".venvs").mkdir()
    (root / ".venvs" / f"py313-{DIGEST}").mkdir()
    (root / ".venv").symlink_to(f".venvs/py313-{DIGEST}")
    before = tree(root)
    result = run(root, "--apply")
    check(result.returncode == 0 and tree(root) == before, f"a replay with a new .venv link changes nothing: {result.returncode} {result.stderr}")
    check(os.readlink(root / ".venv") == f".venvs/py313-{DIGEST}" and (root / ".venv.retired/marker").exists(), "the link and the backup stay")


def test_an_occupied_backup_name_stops_the_whole_run_before_any_rename(tmp_path: Path) -> None:
    root = layout(tmp_path)
    (root / ".tools/dvc.retired").mkdir()
    before = tree(root)
    result = run(root, "--apply")
    check(result.returncode == 1 and ".tools/dvc.retired" in result.stderr, f"the occupied name is named: {result.stderr}")
    check(tree(root) == before, "nothing may be renamed when one backup name is taken")


def test_an_environment_that_is_a_file_is_named_and_stops_the_run(tmp_path: Path) -> None:
    root = layout(tmp_path)
    shutil.rmtree(root / ".tools/yamllint")
    (root / ".tools/yamllint").write_text("a file\n")
    before = tree(root)
    result = run(root, "--apply")
    check(result.returncode == 1 and ".tools/yamllint" in result.stderr and tree(root) == before, f"{result.stderr}")


def test_a_linked_worktree_is_refused(tmp_path: Path) -> None:
    root = layout(tmp_path)
    (root / ".git").write_text("gitdir: /main/.git/worktrees/name\n")
    before = tree(root)
    result = run(root, "--apply")
    check(result.returncode == 1 and "worktree" in result.stderr and tree(root) == before, f"{result.stderr}")


def test_the_backup_names_are_ignored_by_git() -> None:
    ignored = (ROOT / ".gitignore").read_text().splitlines()
    check("/.venv.retired" in ignored, f"the root backup must be ignored: {ignored}")


def test_the_upgrade_runs_on_a_bare_interpreter_with_no_installed_package(tmp_path: Path) -> None:
    """Register M1: the configured builder has no PyYAML. The script and every module it imports use only the standard library: here the project's
    interpreter runs it without its site packages (``-S``), so nothing installed is importable."""
    root = layout(tmp_path)
    bare = run_command(sys.executable, ["-S", "-m", "scripts.quality.upgrade_environments", "--root", str(root)], cwd=ROOT, timeout=60)
    check(bare.returncode == 0 and ".venv.retired" in bare.stdout, f"{bare.returncode} {bare.stdout} {bare.stderr}")
    imported = run_command(
        sys.executable,
        [
            "-S",
            "-c",
            "import sys, scripts.quality.upgrade_environments; print(sorted(m for m in sys.modules if m in {'yaml', 'pytest', 'packaging', 'tomli'}))",
        ],
        cwd=ROOT,
        timeout=60,
    )
    check(imported.stdout.strip() == "[]", f"no third-party module is loaded: {imported.stdout} {imported.stderr}")
    help_text = run_command(sys.executable, ["-S", "-m", "scripts.quality.upgrade_environments", "--help"], cwd=ROOT, timeout=60)
    check(help_text.returncode == 0 and "--apply" in help_text.stdout, f"{help_text.stderr}")


def test_the_upgrade_lists_the_same_environments_as_the_check_that_names_the_tools() -> None:
    from scripts.quality import upgrade_environments

    names = check_tools.lock_environments(json.loads((ROOT / "config/quality_tools.json").read_text())["tools"])
    check(sorted(upgrade_environments.environments(ROOT)) == sorted([".venv", *(f".tools/{name}" for name in names), ".tools/yamllint"]), "the same list")


@pytest.mark.parametrize("parent", [".tools", ".venvs"])
@pytest.mark.parametrize("shape", ["a file", "a link to a folder", "a link to a missing folder"])
def test_a_parent_folder_that_is_not_a_real_folder_stops_the_run_before_any_rename(tmp_path: Path, parent: str, shape: str) -> None:
    """Register M4: ``.tools`` (and ``.venvs`` when present) must be a real folder of the checkout, not a file and not a link, or no environment is
    renamed: through a link the rename would move a folder that something else holds."""
    root = layout(tmp_path)
    outside = tmp_path / "held elsewhere"
    (outside / "dvc").mkdir(parents=True)
    (outside / "dvc" / "marker").write_text("held\n")
    if parent == ".tools":
        shutil.rmtree(root / parent)
    if shape == "a file":
        (root / parent).write_text("a file\n")
    elif shape == "a link to a folder":
        (root / parent).symlink_to(outside)
    else:
        (root / parent).symlink_to(tmp_path / "missing")
    before = tree(root)
    held = tree(outside)
    result = run(root, "--apply")
    check(
        result.returncode == 1 and parent in result.stderr and "nothing was renamed" in result.stderr, f"{parent} {shape}: {result.returncode} {result.stderr}"
    )
    check(tree(root) == before and tree(outside) == held, f"{parent} {shape}: nothing is renamed, through the link or not")
    dry = run(root)
    check(dry.returncode == 1 and tree(root) == before, f"{parent} {shape}: a dry run refuses too: {dry.stderr}")


def test_an_absent_tools_folder_is_not_a_problem(tmp_path: Path) -> None:
    root = layout(tmp_path)
    shutil.rmtree(root / ".tools")
    result = run(root, "--apply")
    check(result.returncode == 0 and (root / ".venv.retired").is_dir(), f"{result.returncode} {result.stderr}")


def test_the_upgrade_prints_no_deletion_and_removes_nothing_in_a_path_with_an_apostrophe_and_a_space(tmp_path: Path) -> None:
    """Register L1 and owner decision A, Dec 11 2026, rule 42: the script lists each retired folder as kept, with its path quoted as one shell word, prints no
    command that deletes and removes nothing. Every retired folder is still whole afterwards."""
    root = layout(tmp_path)
    result = run(root, "--apply")
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip().startswith("kept ")]
    check(len(lines) == 4, f"one kept line per retired folder: {result.stdout}")
    for line in lines:
        syntax = run_command("/bin/bash", ["-n", "/dev/stdin"], input_text="echo " + line.removeprefix("kept ") + "\n", timeout=30)
        check(syntax.returncode == 0, f"{line!r} is one quoted word: {syntax.stderr}")
        check(shlex.split(line)[-1].startswith(str(root)) and shlex.split(line)[-1].endswith(".retired"), f"one path per line: {line!r}")
    text = (result.stdout + result.stderr).lower()
    check("rm " not in text and "delete " not in text and "remove " not in text, f"no deletion text: {text}")
    check(sorted(path.name for path in root.iterdir() if path.name.endswith(".retired")) == [".venv.retired"], "the retired .venv folder is whole")
    check((root / ".tools/bin/marker").exists() and (root / ".tools/dvc.retired").is_dir(), "nothing was removed")
