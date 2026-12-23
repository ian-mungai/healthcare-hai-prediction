"""Only a run's own generation is ever removed, a mutating helper acts only in its own checkout and a failed publication puts every link back (register
findings 1 to 4 of the review of tree 9a4b3ce; owner rule 42).

Every case runs in a scratch folder with plain files and links. Only the helper itself runs as a program.
"""

from __future__ import annotations

import errno
import json
import os
import sys
from pathlib import Path

import pytest

from scripts.process import CompletedProcess, run_command
from scripts.quality import python_version
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "a" * 32
OTHER_TOKEN = "b" * 32
GENERATION_A = ".venvs/py313-a000000000000001"
GENERATION_B = ".venvs/py313-b000000000000002"


def helper(root: Path, *arguments: str) -> CompletedProcess[str]:
    command = ["-m", "scripts.quality.python_version", *arguments]
    return run_command(sys.executable, command, cwd=root, env={**os.environ, "PYTHONPATH": str(ROOT)}, timeout=60)


def checkout(root: Path, current: str = GENERATION_B) -> tuple[Path, Path]:
    """A scratch checkout with an older and a newer generation that no run of this test made, and ``.venv`` naming ``current``."""
    (root / ".venvs").mkdir(parents=True)
    (root / ".tools").mkdir()
    old, new = root / GENERATION_A, root / GENERATION_B
    old.mkdir()
    new.mkdir()
    (root / ".venv").symlink_to(current)
    return old, new


def journals(root: Path) -> list[str]:
    return sorted(path.name for path in root.rglob("*.switch-journal"))


def can_start(root: Path, *links: str) -> None:
    result = helper(root, "--check-journals", *links)
    check(result.returncode == 0, f"the next run must start: {result.stderr}")


@pytest.mark.parametrize("alias", ["", "compat"])
def test_a_rollback_of_a_switch_to_an_older_generation_keeps_it(tmp_path: Path, alias: str) -> None:
    old, new = checkout(tmp_path)
    if alias:
        (tmp_path / alias).symlink_to(GENERATION_A)
    switched = helper(tmp_path, "--switch", ".venv", GENERATION_A, "--token", TOKEN)
    check(switched.returncode == 0, switched.stderr)

    rolled = helper(tmp_path, "--rollback", ".venv", "--token", TOKEN)
    check(rolled.returncode == 0 and os.readlink(tmp_path / ".venv") == GENERATION_B, f"{rolled.returncode} {rolled.stderr}")
    check(old.is_dir() and new.is_dir(), f"the older generation is not this run's: {rolled.stderr}")
    check(f"kept {old}" in rolled.stderr and journals(tmp_path) == [], rolled.stderr)
    can_start(tmp_path, ".venv")


def test_discard_needs_a_token_and_removes_only_what_that_run_created(tmp_path: Path) -> None:
    old, _ = checkout(tmp_path)
    without = helper(tmp_path, "--discard", GENERATION_A)
    check(without.returncode != 0 and "--token" in without.stderr and old.is_dir(), f"{without.returncode} {without.stderr}")
    unmarked = helper(tmp_path, "--discard", GENERATION_A, "--token", TOKEN)
    check(unmarked.returncode == 0 and old.is_dir() and f"kept {old}" in unmarked.stderr, f"{unmarked.returncode} {unmarked.stderr}")

    made = tmp_path / ".venvs/py313-c000000000000003"
    marked = helper(tmp_path, "--create-generation", str(made), "--token", TOKEN)
    check(marked.returncode == 0 and made.is_dir(), marked.stderr)
    other = helper(tmp_path, "--discard", str(made), "--token", OTHER_TOKEN)
    check(other.returncode == 0 and made.is_dir(), f"another run's token removes nothing: {other.stderr}")
    mine = helper(tmp_path, "--discard", str(made), "--token", TOKEN)
    check(mine.returncode == 0 and not made.exists(), f"this run's own generation is removed: {mine.stderr}")


def test_an_existing_empty_generation_can_never_be_claimed(tmp_path: Path) -> None:
    old, _ = checkout(tmp_path)
    marked = helper(tmp_path, "--mark", GENERATION_A, "--token", TOKEN)
    created = helper(tmp_path, "--create-generation", GENERATION_A, "--token", TOKEN)
    check(
        marked.returncode != 0 and created.returncode != 0 and "already exists" in created.stderr, f"{marked.returncode} {created.returncode} {created.stderr}"
    )
    discarded = helper(tmp_path, "--discard", GENERATION_A, "--token", TOKEN)
    check(discarded.returncode == 0 and old.is_dir() and f"kept {old}" in discarded.stderr, f"{discarded.returncode} {discarded.stderr}")
    check(list(old.iterdir()) == [], "nothing was written into it")


@pytest.mark.parametrize("shape", ["folder", "link", "dangling link", "file"])
def test_the_create_helper_refuses_any_path_that_exists(tmp_path: Path, shape: str) -> None:
    old, _ = checkout(tmp_path)
    taken = tmp_path / ".venvs/py313-c000000000000003"
    if shape == "folder":
        taken.mkdir()
    elif shape == "file":
        taken.write_text("kept")
    else:
        taken.symlink_to(old.name if shape == "link" else "nothing-here")
    before = sorted(str(path.relative_to(tmp_path)) for path in tmp_path.rglob("*"))
    with pytest.raises(FileExistsError):
        python_version.create_generation(taken, TOKEN)
    refused = helper(tmp_path, "--create-generation", str(taken), "--token", TOKEN)
    check(refused.returncode != 0 and "already exists" in refused.stderr, f"{refused.returncode} {refused.stderr}")
    check(sorted(str(path.relative_to(tmp_path)) for path in tmp_path.rglob("*")) == before, "nothing was made or marked")


def test_a_created_generation_whose_record_cannot_be_written_is_taken_away_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    checkout(tmp_path)

    def full(*arguments: object, **options: object) -> None:
        raise OSError(errno.ENOSPC, "injected")

    monkeypatch.setattr(Path, "open", full)
    made = tmp_path / ".venvs/py313-c000000000000003"
    with pytest.raises(OSError, match="injected"):
        python_version.create_generation(made, TOKEN)
    check(not os.path.lexists(made), "no unmarked folder is left to block the name")


def test_a_copied_marker_counts_for_nothing(tmp_path: Path) -> None:
    checkout(tmp_path)
    made = tmp_path / ".venvs/py313-c000000000000003"
    python_version.create_generation(made, TOKEN)
    copy = tmp_path / ".venvs/py313-d000000000000004"
    copy.mkdir()
    for path in made.iterdir():
        (copy / path.name).write_bytes(path.read_bytes())
    result = helper(tmp_path, "--discard", str(copy), "--token", TOKEN)
    check(result.returncode == 0 and copy.is_dir(), f"a copy of the marker names another folder: {result.stderr}")


def test_a_rollback_removes_a_generation_only_when_the_journal_names_the_same_folder(tmp_path: Path) -> None:
    checkout(tmp_path, current=GENERATION_A)
    made = tmp_path / ".venvs/py313-c000000000000003"
    check(helper(tmp_path, "--create-generation", str(made), "--token", TOKEN).returncode == 0, "created")
    check(helper(tmp_path, "--switch", ".venv", ".venvs/py313-c000000000000003", "--token", TOKEN).returncode == 0, "switched")
    journal = tmp_path / ".venv.switch-journal"
    data = json.loads(journal.read_text(encoding="utf-8"))
    info = os.lstat(made)
    check(data["generation"] == str(Path(".venvs/py313-c000000000000003")) and data["identity"] == [info.st_dev, info.st_ino], f"{data}")
    journal.write_text(json.dumps({**data, "identity": [info.st_dev, info.st_ino + 1]}), encoding="utf-8")
    rolled = helper(tmp_path, "--rollback", ".venv", "--token", TOKEN)
    check(rolled.returncode == 0 and made.is_dir() and os.readlink(tmp_path / ".venv") == GENERATION_A, f"{rolled.stderr}")


@pytest.mark.parametrize("name", ["compat", ".compat"])
def test_keep_old_refuses_when_a_checkout_root_alias_would_stop_resolving(tmp_path: Path, name: str) -> None:
    (tmp_path / "pyproject.toml").write_text(f'[project]\nrequires-python = "=={python_version.version()}.*"\n', encoding="utf-8")
    old, new = checkout(tmp_path)
    for generation in (old, new):
        (generation / "bin").mkdir()
        program = generation / "bin/python"
        program.write_text(f'#!/bin/sh\necho "Python {python_version.version()}.7"\n', encoding="utf-8")
        program.chmod(0o755)
        (generation / "pyvenv.cfg").write_text(f"home = {tmp_path.parent / 'external-python'}\n", encoding="utf-8")
    (new / "only-new").mkdir()
    (tmp_path / name).symlink_to(".venv/only-new")
    journal = tmp_path / ".venv.switch-journal"
    journal.write_text(json.dumps({"link": str(tmp_path / ".venv"), "old": GENERATION_A, "new": GENERATION_B, "token": TOKEN}), encoding="utf-8")

    refused = helper(tmp_path, "--resolve-journal", ".venv", "keep-old")
    check(refused.returncode != 0 and name in refused.stderr, f"{refused.returncode} {refused.stderr}")
    check(os.readlink(tmp_path / ".venv") == GENERATION_B and (tmp_path / name).is_dir() and journal.is_file(), "nothing changed")


def owner_and_worktree(tmp_path: Path) -> tuple[Path, Path, Path]:
    """An owner checkout with a pending switch of ``.tools/dvc`` to a generation its run made, an owner alias of it and a linked worktree."""
    owner = tmp_path / "owner checkout"
    checkout(owner)
    (owner / ".tools/dvc-a000000000000001").mkdir()
    made = owner / ".tools/dvc-c000000000000003"
    check(helper(owner, "--create-generation", str(made), "--token", TOKEN).returncode == 0, "created")
    (owner / ".tools/dvc").symlink_to("dvc-a000000000000001")
    check(helper(owner, "--switch", ".tools/dvc", made.name, "--token", TOKEN).returncode == 0, "switched")
    (owner / "alias").symlink_to(".tools/dvc")
    worktree = tmp_path / "linked worktree"
    worktree.mkdir()
    (worktree / ".git").write_text("gitdir: /main/.git/worktrees/name\n")
    (worktree / ".tools").symlink_to(owner / ".tools")
    return owner, worktree, made


def owner_state(owner: Path) -> tuple[str, list[str], str]:
    return (
        os.readlink(owner / ".tools/dvc"),
        sorted(str(path.relative_to(owner)) for path in owner.rglob("*")),
        (owner / ".tools/dvc.switch-journal").read_text(encoding="utf-8"),
    )


@pytest.mark.parametrize(
    "arguments",
    [
        ["--rollback", ".tools/dvc", "--token", TOKEN],
        ["--confirm", ".tools/dvc", "--token", TOKEN],
        ["--switch", ".tools/dvc", "dvc-a000000000000001", "--token", TOKEN],
        ["--discard", ".tools/dvc-c000000000000003", "--token", TOKEN],
        ["--resolve-journal", ".tools/dvc", "keep-old"],
        ["--create-generation", ".tools/dvc-d000000000000004", "--token", TOKEN],
    ],
)
def test_a_mutating_helper_in_a_linked_worktree_changes_nothing_of_the_owner(tmp_path: Path, arguments: list[str]) -> None:
    owner, worktree, _ = owner_and_worktree(tmp_path)
    before = owner_state(owner)
    refused = helper(worktree, *arguments)
    check(refused.returncode != 0 and "another checkout" in refused.stderr, f"{refused.returncode} {refused.stderr}")
    check(f"owner checkout' && python -m scripts.quality.python_version {arguments[0]} .tools/dvc" in refused.stderr, refused.stderr)
    check(owner_state(owner) == before, "the owner checkout is unchanged")


def test_a_switch_to_a_folder_outside_the_checkout_changes_nothing(tmp_path: Path) -> None:
    root, outside = tmp_path / "checkout", tmp_path / "other"
    checkout(root)
    checkout(outside)
    refused = helper(root, "--switch", ".venv", str(outside / GENERATION_A), "--token", TOKEN)
    check(refused.returncode != 0 and "another checkout" in refused.stderr, f"{refused.returncode} {refused.stderr}")
    check(os.readlink(root / ".venv") == GENERATION_B and journals(tmp_path) == [], "nothing changed")


def dangling_batch(tmp_path: Path) -> tuple[list[tuple[Path, Path, os.stat_result]], Path, Path]:
    """Two tool links to publish, the first one dangling before the run."""
    tools = tmp_path / ".tools"
    tools.mkdir()
    first, second = tools / "first", tools / "second"
    first.symlink_to("missing-generation")
    (tools / "second-a000000000000001").mkdir()
    second.symlink_to("second-a000000000000001")
    batches = []
    for link in (first, second):
        folder = tools / f"{link.name}-c000000000000003"
        python_version.create_generation(folder, TOKEN)
        batches.append((link, folder, os.lstat(folder)))
    return batches, first, second


def publication_is_undone(tmp_path: Path, first: Path, second: Path) -> None:
    check(os.readlink(first) == "missing-generation", f"the dangling link holds its old text again: {os.readlink(first)}")
    check(os.readlink(second) == "second-a000000000000001" and second.is_dir(), f"{os.readlink(second)}")
    check(journals(tmp_path) == [], f"no journal of this run stays: {journals(tmp_path)}")
    check(not list((tmp_path / ".tools").glob("*-c000000000000003")), "this run's generations are removed")
    check((tmp_path / ".tools/second-a000000000000001").is_dir(), "the prior generation is whole")
    can_start(tmp_path, ".tools/first", ".tools/second")


def test_a_failed_publication_puts_a_dangling_link_back_and_does_not_block_the_next_run(tmp_path: Path) -> None:
    batches, first, second = dangling_batch(tmp_path)
    (tmp_path / ".tools/second.switch-link").mkdir()
    with pytest.raises(SystemExit) as refused:
        python_version.publish_environments(batches, token=TOKEN)
    check("second.switch-link" in str(refused.value), f"{refused.value}")
    publication_is_undone(tmp_path, first, second)


@pytest.mark.parametrize("stop", ["EIO", "interrupt"])
@pytest.mark.parametrize("failing", ["first", "second"])
def test_a_confirmation_that_fails_part_way_rolls_the_whole_batch_back(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failing: str, stop: str) -> None:
    batches, first, second = dangling_batch(tmp_path)
    real_unlink = Path.unlink
    failed: list[Path] = []

    def once(path: Path, missing_ok: bool = False) -> None:
        if path.name == f"{failing}.switch-journal" and not failed:
            failed.append(path)
            if stop == "interrupt":
                raise KeyboardInterrupt
            raise OSError(errno.EIO, "injected", str(path))
        real_unlink(path, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", once)
    with pytest.raises(SystemExit if stop == "EIO" else KeyboardInterrupt) as refused:
        python_version.publish_environments(batches, token=TOKEN)
    check(bool(failed) and (stop != "EIO" or "OSError" in str(refused.value)), f"{refused.value!r}")
    publication_is_undone(tmp_path, first, second)


def read_fails(monkeypatch: pytest.MonkeyPatch, name: str, times: int) -> list[Path]:
    """The first ``times`` reads of the journal ``name`` raise EIO; the list gets each failed path."""
    real_read = Path.read_text
    failed: list[Path] = []

    def read(path: Path, encoding: str | None = None, errors: str | None = None, newline: str | None = None) -> str:
        if path.name == name and len(failed) < times:
            failed.append(path)
            raise OSError(errno.EIO, "injected", str(path))
        return real_read(path, encoding=encoding, errors=errors, newline=newline)

    monkeypatch.setattr(Path, "read_text", read)
    return failed


@pytest.mark.parametrize("failing", ["first", "second"])
def test_a_journal_read_that_fails_during_confirmation_rolls_the_whole_batch_back(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failing: str) -> None:
    batches, first, second = dangling_batch(tmp_path)
    failed = read_fails(monkeypatch, f"{failing}.switch-journal", 1)
    with pytest.raises(SystemExit) as refused:
        python_version.publish_environments(batches, token=TOKEN)
    check(bool(failed) and f"{failing}.switch-journal" in str(refused.value), f"{refused.value!r}")
    publication_is_undone(tmp_path, first, second)


@pytest.mark.parametrize("failing", ["first", "second"])
def test_a_deferred_confirmation_that_cannot_read_a_journal_rolls_the_whole_batch_back(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failing: str) -> None:
    """The install run's ``--confirm`` runs in its own process, so it reads the journals; a read that fails is never a journal of another run."""
    batches, first, second = dangling_batch(tmp_path)
    python_version.publish_environments(batches, token=TOKEN, defer_confirm=True)
    failed = read_fails(monkeypatch, f"{failing}.switch-journal", 1)
    with pytest.raises(SystemExit) as refused:
        python_version.confirm_links([first, second], tmp_path, TOKEN)
    check(bool(failed) and f"{failing}.switch-journal" in str(refused.value), f"{refused.value!r}")
    publication_is_undone(tmp_path, first, second)


@pytest.mark.parametrize("action", ["confirm_links", "rollback_links"])
def test_a_journal_that_stays_unreadable_is_reported_by_its_path_and_the_rest_is_rolled_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, action: str
) -> None:
    batches, first, second = dangling_batch(tmp_path)
    python_version.publish_environments(batches, token=TOKEN, defer_confirm=True)
    read_fails(monkeypatch, "second.switch-journal", 99)
    with pytest.raises(SystemExit) as refused:
        getattr(python_version, action)([first, second], tmp_path, TOKEN)
    check(str(tmp_path / ".tools/second.switch-journal") in str(refused.value), f"{refused.value}")
    check(os.readlink(first) == "missing-generation" and journals(tmp_path) == ["second.switch-journal"], f"{journals(tmp_path)}")
    check(os.readlink(second) == "second-c000000000000003" and second.is_dir(), "the unread switch is left as it is")


def test_a_journal_that_cannot_be_removed_is_reported_by_its_path_after_the_rollback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    batches, first, second = dangling_batch(tmp_path)
    real_unlink = Path.unlink

    def never(path: Path, missing_ok: bool = False) -> None:
        if path.name == "second.switch-journal":
            raise OSError(errno.EIO, "injected", str(path))
        real_unlink(path, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", never)
    with pytest.raises(SystemExit) as refused:
        python_version.publish_environments(batches, token=TOKEN)
    check(str(tmp_path / ".tools/second.switch-journal") in str(refused.value), f"{refused.value}")
    check(os.readlink(first) == "missing-generation" and os.readlink(second) == "second-a000000000000001", "both links are back")
    check(journals(tmp_path) == ["second.switch-journal"], f"{journals(tmp_path)}")


def test_a_folder_that_cannot_be_judged_during_a_rollback_keeps_no_journal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    batches, first, second = dangling_batch(tmp_path)
    python_version.publish_environments(batches, token=TOKEN, defer_confirm=True)

    def unjudged(folder: Path, *arguments: object) -> None:
        raise OSError(errno.EIO, "injected", str(folder))

    monkeypatch.setattr(python_version, "discard_generation", unjudged)
    with pytest.raises(SystemExit) as refused:
        python_version.rollback_links([second, first], tmp_path, TOKEN)
    check("injected" in str(refused.value) and journals(tmp_path) == [], f"{refused.value} {journals(tmp_path)}")
    check(os.readlink(first) == "missing-generation" and os.readlink(second) == "second-a000000000000001", "both links are back")
    can_start(tmp_path, ".tools/first", ".tools/second")


@pytest.mark.parametrize("name", [".venv", ".tools/dvc"])
def test_the_report_names_a_pending_journal_with_its_link_and_targets(tmp_path: Path, name: str) -> None:
    (tmp_path / "pyproject.toml").write_text(f'[project]\nrequires-python = "=={python_version.version()}.*"\n', encoding="utf-8")
    checkout(tmp_path)
    journal = tmp_path / f"{name}.switch-journal"
    journal.write_text(json.dumps({"link": str(tmp_path / name), "old": "old-target", "new": "new-target", "token": TOKEN}), encoding="utf-8")
    result = helper(tmp_path, "--report")
    lines = [line for line in result.stdout.splitlines() if journal.name in line]
    check(result.returncode == 0 and len(lines) == 1, f"{result.stdout} {result.stderr}")
    check("pending switch journal" in lines[0] and f"link {name}" in lines[0], lines[0])
    check("old target: old-target" in lines[0] and "new target: new-target" in lines[0], lines[0])
    check("new link" not in lines[0] and "earlier run" not in lines[0], lines[0])


def run_main(monkeypatch: pytest.MonkeyPatch, root: Path, *arguments: str) -> int:
    """The command line run in this process, so an injected read failure reaches its first read."""
    monkeypatch.chdir(root)
    monkeypatch.setattr(sys, "argv", ["python_version.py", *arguments])
    return python_version.main()


def published(tmp_path: Path) -> tuple[Path, Path]:
    batches, first, second = dangling_batch(tmp_path)
    python_version.publish_environments(batches, token=TOKEN, defer_confirm=True)
    return first, second


def tree_state(root: Path) -> list[tuple[str, str]]:
    """Every path under ``root`` with a link's text or a file's content."""
    found = []
    for path in root.rglob("*"):
        content = os.readlink(path) if path.is_symlink() else path.read_bytes().hex() if path.is_file() else ""
        found.append((str(path.relative_to(root)), content))
    return sorted(found)


BATCH_LINKS = (".tools/first", ".tools/second")


def test_a_confirm_command_whose_first_read_of_a_journal_fails_rolls_the_whole_batch_back(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    first, second = published(tmp_path)
    failed = read_fails(monkeypatch, "second.switch-journal", 1)
    with pytest.raises(SystemExit) as refused:
        run_main(monkeypatch, tmp_path, "--confirm", *BATCH_LINKS, "--token", TOKEN)
    check(bool(failed) and "second.switch-journal" in str(refused.value), f"{refused.value!r}")
    publication_is_undone(tmp_path, first, second)


def test_a_rollback_command_whose_first_read_of_a_journal_fails_changes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    published(tmp_path)
    before = tree_state(tmp_path)
    failed = read_fails(monkeypatch, "second.switch-journal", 1)
    with pytest.raises(SystemExit) as refused:
        run_main(monkeypatch, tmp_path, "--rollback", *BATCH_LINKS, "--token", TOKEN)
    check(bool(failed) and "second.switch-journal" in str(refused.value) and "nothing was changed" in str(refused.value), f"{refused.value!r}")
    check(tree_state(tmp_path) == before, "both links, journals and generations are as they were")


@pytest.mark.parametrize("action", ["--confirm", "--rollback"])
def test_a_confirm_or_rollback_command_that_reads_every_journal_succeeds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, action: str) -> None:
    first, second = published(tmp_path)
    check(run_main(monkeypatch, tmp_path, action, *BATCH_LINKS, "--token", TOKEN) == 0, action)
    if action == "--rollback":
        publication_is_undone(tmp_path, first, second)
        return
    check(os.readlink(first) == "first-c000000000000003" and os.readlink(second) == "second-c000000000000003", "both switches are confirmed")
    check(journals(tmp_path) == [], f"{journals(tmp_path)}")


def test_a_confirm_command_in_a_linked_worktree_that_cannot_read_a_journal_changes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    owner, worktree, _ = owner_and_worktree(tmp_path)
    before = owner_state(owner)
    failed = read_fails(monkeypatch, "dvc.switch-journal", 1)
    with pytest.raises(SystemExit) as refused:
        run_main(monkeypatch, worktree, "--confirm", ".tools/dvc", "--token", TOKEN)
    message = str(refused.value)
    check(bool(failed) and "another checkout" in message and "--confirm .tools/dvc" in message and "rolled back" not in message, message)
    check(owner_state(owner) == before, "the owner checkout is unchanged")


@pytest.mark.parametrize("action", ["--confirm", "--rollback"])
def test_a_journal_that_names_a_generation_of_another_checkout_is_not_acted_on(tmp_path: Path, action: str) -> None:
    root, outside = tmp_path / "checkout", tmp_path / "other"
    checkout(root)
    checkout(outside)
    record = {"old": GENERATION_A, "new": str(outside / GENERATION_B), "token": TOKEN}
    (root / ".venv.switch-journal").write_text(json.dumps(record), encoding="utf-8")
    before = tree_state(tmp_path)
    refused = helper(root, action, ".venv", "--token", TOKEN)
    check(refused.returncode != 0 and "another checkout" in refused.stderr, f"{refused.returncode} {refused.stderr}")
    check(tree_state(tmp_path) == before, "nothing changed in either checkout")


def test_a_rollback_command_removes_the_temporary_link_beside_a_link_with_no_pending_switch(tmp_path: Path) -> None:
    checkout(tmp_path)
    (tmp_path / ".venv.switch-link").symlink_to(GENERATION_A)
    rolled = helper(tmp_path, "--rollback", ".venv", "--token", TOKEN)
    check(rolled.returncode == 0 and not os.path.lexists(tmp_path / ".venv.switch-link"), f"{rolled.returncode} {rolled.stderr}")
    check(os.readlink(tmp_path / ".venv") == GENERATION_B, "the link itself is untouched")
