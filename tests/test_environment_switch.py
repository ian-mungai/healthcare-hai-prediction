"""The helpers behind the linked environments: the portable link switch, the link chain of a builder, the distribution check against a lock, the clean of
superseded folders and the linked-worktree test (register findings 1 to 5 of Python 3.13 design 2, round 1).

Every case runs in a scratch folder with plain files and links. No program but the helper itself runs, so no platform's ``mv`` or ``ln`` is involved.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
from pathlib import Path
from typing import Any

import pytest

from scripts.process import CompletedProcess, run_command
from scripts.quality import install_markdownlint, install_tools, python_version
from tests.support import check, environment_without_builder, listing_python

ROOT = Path(__file__).resolve().parents[1]
DIGEST = "0123456789abcdef"


def folder(path: Path, marker: str = "") -> Path:
    path.mkdir(parents=True)
    if marker:
        (path / "marker").write_text(marker)
    return path


def built_by(path: Path, marker: str = "", token: str = "a" * 32) -> Path:
    """A generation folder as a build of the run with ``token`` makes it: created with its record and then filled."""
    path.parent.mkdir(parents=True, exist_ok=True)
    python_version.create_generation(path, token)
    if marker:
        (path / "marker").write_text(marker)
    return path


def test_switch_link_makes_a_new_link_and_replaces_an_existing_one_in_one_rename(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    folder(tmp_path / "env-a")
    folder(tmp_path / "env-b")
    link = tmp_path / "env"
    python_version.switch_link(link, "env-a")
    check(os.readlink(link) == "env-a", "the first switch makes the link")
    calls: list[tuple[str, str]] = []
    real_replace = os.replace

    def recording_replace(source: str, target: str) -> None:
        calls.append((str(source), str(target)))
        real_replace(source, target)

    monkeypatch.setattr(os, "replace", recording_replace)
    python_version.switch_link(link, "env-b")
    check(os.readlink(link) == "env-b" and len(calls) == 1 and calls[0][1] == str(link), f"one rename over the link: {calls}")
    check(Path(calls[0][0]).parent == tmp_path and Path(calls[0][0]).name != "env.switch", f"a unique temporary name beside the link: {calls}")
    check(sorted(path.name for path in tmp_path.iterdir()) == ["env", "env-a", "env-b"], f"no temporary link stays: {list(tmp_path.iterdir())}")


def test_switch_link_never_runs_another_program(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """No ``mv -h``, no ``ln -sfn``: nothing a platform spells differently."""
    folder(tmp_path / "env-a")
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    python_version.switch_link(tmp_path / "env", "env-a")
    check(os.readlink(tmp_path / "env") == "env-a", "the switch works with an empty PATH")


def test_switch_link_that_fails_leaves_the_old_link_and_no_temporary_link(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    folder(tmp_path / "env-a")
    folder(tmp_path / "env-b")
    link = tmp_path / "env"
    python_version.switch_link(link, "env-a")

    def fail(source: str, target: str) -> None:
        raise OSError("injected")

    monkeypatch.setattr(os, "replace", fail)
    with pytest.raises(OSError, match="injected"):
        python_version.switch_link(link, "env-b")
    check(
        os.readlink(link) == "env-a" and sorted(path.name for path in tmp_path.iterdir()) == ["env", "env-a", "env-b"], "the old link stays, no new link stays"
    )


def test_switch_link_names_a_real_folder_at_the_link_and_keeps_it(tmp_path: Path) -> None:
    folder(tmp_path / "env-a")
    folder(tmp_path / "env", "kept")
    with pytest.raises(SystemExit) as stopped:
        python_version.switch_link(tmp_path / "env", "env-a")
    check("not a link" in str(stopped.value) and (tmp_path / "env/marker").read_text() == "kept", f"{stopped.value}")
    check(sorted(path.name for path in tmp_path.iterdir()) == ["env", "env-a"], "no temporary link stays")


def test_the_command_line_switch_is_the_same_helper(tmp_path: Path) -> None:
    folder(tmp_path / "env-a")
    result = helper(tmp_path, "--switch", str(tmp_path / "env"), "env-a")
    check(result.returncode == 0 and os.readlink(tmp_path / "env") == "env-a", f"{result.returncode} {result.stderr}")
    result = helper(tmp_path, "--switch", str(tmp_path / "env"), "nowhere")
    check(result.returncode == 1 and os.readlink(tmp_path / "env") == "env-a", f"a target that is not a folder is refused: {result.returncode} {result.stderr}")


def test_the_link_chain_names_every_hop_and_a_hop_inside_a_folder_is_reached(tmp_path: Path) -> None:
    store = folder(tmp_path / "store" / "bin")
    real = tmp_path / "real" / "python"
    real.parent.mkdir()
    real.write_text("x")
    (store / "hop").symlink_to(real)
    (tmp_path / "alias").mkdir()
    (tmp_path / "alias" / "python").symlink_to(store / "hop")
    chain = python_version.link_chain(tmp_path / "alias" / "python")
    check(tmp_path / "alias" in chain and store / "hop" in chain and real in chain and chain[-1] == real, f"{chain}")
    check(python_version.reaches(tmp_path / "alias" / "python", [tmp_path / "store"]), "the middle hop lies in the folder")
    check(not python_version.reaches(real, [tmp_path / "store"]), "the real interpreter does not")
    (tmp_path / "dirlink").symlink_to(tmp_path / "store")
    check(python_version.reaches(tmp_path / "dirlink" / "bin" / "x", [tmp_path / "store"]), "a link to a folder, followed by a name inside it")
    (tmp_path / "loop").symlink_to(tmp_path / "loop")
    with pytest.raises(SystemExit):
        python_version.reaches(tmp_path / "loop", [tmp_path / "store"])


LOCK = """\
alpha==1.0.0 ; (platform_machine == 'arm64' and sys_platform == 'darwin') or (platform_machine == 'x86_64' and sys_platform == 'linux') \\
    --hash=sha256:00
beta-two==2.0 \\
    --hash=sha256:11
only_elsewhere==3.0 ; sys_platform == 'win32' \\
    --hash=sha256:22
"""


def environment_with(tmp_path: Path, *dists: str) -> Path:
    site = tmp_path / "env" / "lib" / f"python{python_version.version()}" / "site-packages"
    for dist in dists:
        (site / f"{dist}.dist-info").mkdir(parents=True)
    listing_python(tmp_path / "env", python_version.version())
    return tmp_path / "env"


@pytest.mark.parametrize("marker", ["sys_platform == 'win32'", "(platform_machine == 'x86_64' and sys_platform == 'linux') or sys_platform == 'win32'"])
def test_a_marker_is_read_by_its_own_grammar_and_a_form_it_does_not_know_is_refused(marker: str) -> None:
    check(python_version.marker_holds(marker) in {True, False}, "a closed form is decided")
    with pytest.raises(SystemExit):
        python_version.marker_holds("python_version >= '3.9' and extra == 'x'")
    with pytest.raises(SystemExit):
        python_version.marker_holds("__import__('os').system('x') == 'y'")


def test_distributions_must_equal_the_lock_both_ways(tmp_path: Path) -> None:
    lock = tmp_path / "requirements.txt"
    lock.write_text(LOCK)
    on_this_platform = python_version.marker_holds("platform_machine == 'arm64' and sys_platform == 'darwin'") or python_version.marker_holds(
        "platform_machine == 'x86_64' and sys_platform == 'linux'"
    )
    expected = ["alpha-1.0.0", "beta_two-2.0"] if on_this_platform else ["beta_two-2.0"]
    good = environment_with(tmp_path, *expected, "pip-26.0")
    check(
        python_version.distribution_problems(good, [lock]) == [], f"equal, with the installer's own pip: {python_version.distribution_problems(good, [lock])}"
    )


@pytest.mark.parametrize("problem", ["missing", "version", "extra", "twice"])
def test_a_missing_wrong_extra_or_doubled_distribution_is_a_problem(tmp_path: Path, problem: str) -> None:
    lock = tmp_path / "requirements.txt"
    lock.write_text("beta-two==2.0 \\\n    --hash=sha256:11\n")
    dists = {
        "missing": [],
        "version": ["beta_two-1.0"],
        "extra": ["beta_two-2.0", "unlocked-1.0"],
        "twice": ["beta_two-2.0", "beta_two-1.0"],
    }[problem]
    found = python_version.distribution_problems(environment_with(tmp_path, *dists), [lock])
    check(len(found) >= 1 and "pip" not in " ".join(found), f"{problem}: {found}")
    check(python_version.distribution_problems(environment_with(tmp_path / "ok", "beta_two-2.0"), [lock]) == [], "the control is clean")


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("gitdir: /main/.git/worktrees/name\n", True),
        ("gitdir: /main/.git/modules/sub\n", False),
        ("not a git file\n", False),
        ("", False),
    ],
)
def test_a_linked_worktree_has_a_git_file_naming_a_worktrees_folder(tmp_path: Path, text: str, expected: bool) -> None:
    (tmp_path / ".git").write_text(text)
    check(python_version.linked_worktree(tmp_path) is expected, f"{text!r}")
    check(python_version.linked_worktree(tmp_path / "none") is False, "no .git at all")
    other = tmp_path / "plain"
    (other / ".git").mkdir(parents=True)
    check(python_version.linked_worktree(other) is False, "a .git folder is the owner checkout")


def worktree(tmp_path: Path) -> Path:
    root = tmp_path / "linked worktree"
    (root / ".tools").mkdir(parents=True)
    (root / ".git").write_text("gitdir: /main/.git/worktrees/name\n")
    return root


def test_a_linked_worktree_installs_no_pinned_tool_binaries_into_the_shared_tools_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The same class as the environments: ``.tools`` belongs to the owner checkout, so the binary installer refuses there and writes nothing."""
    root = worktree(tmp_path)
    monkeypatch.setattr(install_tools, "ROOT", root)
    monkeypatch.setattr(sys, "argv", ["install_tools.py", "--manifest", str(tmp_path / "none.json")])
    with pytest.raises(SystemExit) as stopped:
        install_tools.main()
    check(stopped.value.code == 1 and not list((root / ".tools").iterdir()), f"{stopped.value.code} {list((root / '.tools').iterdir())}")


def test_a_linked_worktree_installs_no_markdownlint_into_the_shared_tools_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = worktree(tmp_path)
    monkeypatch.setattr(install_markdownlint, "ROOT", root)
    monkeypatch.setattr(install_markdownlint, "DESTINATION", root / ".tools/markdownlint-cli2")
    monkeypatch.setattr(install_markdownlint, "current", lambda: False)
    with pytest.raises(SystemExit) as stopped:
        install_markdownlint.install()
    check("linked worktree" in str(stopped.value) and not list((root / ".tools").iterdir()), f"{stopped.value}")


STAND_IN = '#!/bin/sh\n[ "$1" = --version ] && echo "Python $BUILDER_BANNER"\nexit 0\n'


def builder_checkout(tmp_path: Path) -> tuple[Path, Path]:
    """A scratch checkout and its old environment generation, whose ``bin/python`` is a link to the real stand-in interpreter ``real/python``."""
    root = tmp_path / "it's a checkout"
    (root / "config").mkdir(parents=True)
    (root / "pyproject.toml").write_text(f'[project]\nrequires-python = "=={python_version.version()}.*"\n')
    real = tmp_path / "real" / "python"
    real.parent.mkdir()
    real.write_text(STAND_IN)
    real.chmod(0o755)
    old = folder(root / ".venvs" / f"py313-{DIGEST}")
    (old / "bin").mkdir()
    (old / "lib").mkdir()
    (old / "bin" / "python").symlink_to(real)
    return root, real


def check_builder(root: Path, configured: Path | str) -> tuple[int, str]:
    """``--check-builder`` as ``scripts/install.sh`` runs it, for a builder named in the configuration file."""
    (root / "config" / "python_builder.txt").write_text(f"{configured}\n")
    environment = {**environment_without_builder(), "PYTHONPATH": str(ROOT), "BUILDER_BANNER": f"{python_version.version()}.7"}
    result = run_command(sys.executable, ["-m", "scripts.quality.python_version", "--check-builder"], cwd=root, env=environment, timeout=60)
    return result.returncode, result.stdout + result.stderr


def test_a_builder_that_reaches_an_environment_folder_through_a_link_and_then_a_dot_dot_is_refused(tmp_path: Path) -> None:
    """Register M3: the system follows ``alias`` into the old generation before it applies ``..``, so ``alias/../bin/python`` is the old generation's
    ``bin/python``, which the next cleanup removes. The path as typed and the same shape inside a link's text are both resolved in the system's order."""
    root, real = builder_checkout(tmp_path)
    (root / "alias").symlink_to(".venvs/py313-" + DIGEST + "/lib")
    code, output = check_builder(root, real)
    check(code == 0, f"the control: the real interpreter is a good builder: {output}")
    typed = root / "alias" / ".." / "bin" / "python"
    code, output = check_builder(root, typed)
    check(code != 0 and "config/python_builder.txt" in output and str(typed) not in output, f"typed with a dot-dot after a link: {code} {output}")
    (root / "hop").symlink_to("alias/../bin/python")
    code, output = check_builder(root, root / "hop")
    check(code != 0 and "config/python_builder.txt" in output and str(root / "hop") not in output, f"a link whose text holds the dot-dot: {code} {output}")
    code, output = check_builder(root, root / ".venvs" / f"py313-{DIGEST}" / "bin" / "python")
    check(code != 0, f"the control: a builder named inside the folder is refused: {output}")


def test_a_dot_dot_that_stays_outside_the_environment_folders_is_a_good_builder(tmp_path: Path) -> None:
    """The system's order does not refuse more than it must: a link outside the folders followed by a dot-dot is a path to the real interpreter."""
    root, real = builder_checkout(tmp_path)
    (tmp_path / "farm").mkdir()
    (tmp_path / "farm" / "inner").symlink_to(real.parent)
    (tmp_path / "farm" / "python").symlink_to(real)
    code, output = check_builder(root, tmp_path / "farm" / "inner" / ".." / "farm" / "python")
    check(code == 0 and output.startswith("Python"), f"{code} {output}")


@pytest.mark.parametrize("typed", ["alias/../bin/python", "plain/bin/python"])
def test_inside_follows_the_links_in_the_systems_order(tmp_path: Path, typed: str) -> None:
    """``--inside`` is the shell installer's test of the interpreter a new environment runs on, with the same resolution as the builder check."""
    root, _ = builder_checkout(tmp_path)
    (root / "alias").symlink_to(".venvs/py313-" + DIGEST + "/lib")
    (root / "plain").mkdir()
    (root / "plain" / "bin").mkdir()
    environment = {**environment_without_builder(), "PYTHONPATH": str(ROOT)}
    result = run_command(sys.executable, ["-m", "scripts.quality.python_version", "--inside", str(root / typed)], cwd=root, env=environment, timeout=60)
    check(result.returncode == (0 if typed.startswith("alias") else 1), f"{typed}: {result.returncode} {result.stderr}")


def installed(root_folder: Path, lock: str, *dists: str) -> tuple[int, str]:
    """``--installed`` as the shell installer runs it: an environment holding ``dists`` against a requirements file."""
    root_folder.mkdir(parents=True, exist_ok=True)
    requirements = root_folder / "requirements.txt"
    requirements.write_text(lock)
    environment = root_folder / "environment"
    site = environment / "lib" / f"python{python_version.version()}" / "site-packages"
    for dist in dists:
        (site / f"{dist}.dist-info").mkdir(parents=True)
    site.mkdir(parents=True, exist_ok=True)
    listing_python(environment, python_version.version())
    result = run_command(sys.executable, ["-m", "scripts.quality.python_version", "--installed", str(environment), str(requirements)], cwd=ROOT, timeout=60)
    return result.returncode, result.stdout + result.stderr


def test_an_installed_package_that_its_lock_line_excludes_on_this_platform_is_an_extra(tmp_path: Path) -> None:
    """Register finding 7: ``elsewhere`` is locked only for a platform that is not this one. Installed at any version it is not locked here, so the
    environment is not current. Not installed, it is fine."""
    excluded = f"elsewhere==3.0 ; sys_platform != '{sys.platform}' \\\n    --hash=sha256:22\nlocked==1.0 \\\n    --hash=sha256:11\n"
    code, output = installed(tmp_path / "clean", excluded, "locked-1.0")
    check(code == 0, f"the control: the excluded package is absent: {code} {output}")
    code, output = installed(tmp_path / "other", excluded, "locked-1.0", "elsewhere-9.9")
    check(code == 1 and "elsewhere" in output, f"installed at another version: {code} {output}")
    code, output = installed(tmp_path / "same", excluded, "locked-1.0", "elsewhere-3.0")
    check(code == 1 and "elsewhere" in output, f"installed at the pinned version: {code} {output}")
    here = f"elsewhere==3.0 ; sys_platform == '{sys.platform}' \\\n    --hash=sha256:22\n"
    code, output = installed(tmp_path / "applies", here, "elsewhere-3.0")
    check(code == 0, f"the control: a line whose marker holds applies: {code} {output}")


def test_a_marker_the_check_does_not_read_is_refused_without_showing_it(tmp_path: Path) -> None:
    """Register finding 9: the refusal names the reason and never echoes the marker, which can hold any text."""
    lock = "locked==1.0 ; extra == 'synthetic_marker_value_7c1f' \\\n    --hash=sha256:11\n"
    code, output = installed(tmp_path, lock, "locked-1.0")
    check(code != 0 and "marker" in output, f"{code} {output}")
    check("synthetic_marker_value_7c1f" not in output and "extra" not in output, f"the marker is never shown: {output}")


def owner_and_worktree(tmp_path: Path) -> tuple[Path, Path]:
    """An owner checkout with a real ``.tools`` and a linked worktree whose ``.tools`` links to it."""
    owner = folder(tmp_path / "owner")
    (owner / ".tools" / "bin").mkdir(parents=True)
    root = tmp_path / "linked worktree"
    root.mkdir()
    (root / ".git").write_text("gitdir: /main/.git/worktrees/name\n")
    (root / ".tools").symlink_to(owner / ".tools")
    (root / "alias").symlink_to(".tools")
    (root / "scratch").mkdir()
    return owner, root


@pytest.mark.parametrize(
    "destination",
    [".tools", "./.tools/../.tools/bin", "alias", "alias/bin", "@absolute_tools", "@absolute_owner", "@owner_relative", "../outside", "@parent_alias"],
)
def test_a_linked_worktree_installs_no_binary_where_the_destination_resolves_into_the_owner_tools_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, destination: str
) -> None:
    """Register finding 4: the destination is resolved to its real path (relative and absolute spellings, links and dot-dot parts included) before the
    guard, and in a linked worktree it must lie inside the worktree and outside its ``.tools`` link."""
    owner, root = owner_and_worktree(tmp_path)
    shaped = {
        "@absolute_tools": str(root / ".tools"),
        "@absolute_owner": str(owner / ".tools"),
        "@owner_relative": os.path.relpath(owner / ".tools", root),
        "@parent_alias": str(root / "scratch" / ".." / ".tools"),
    }.get(destination, destination)
    given: list[Path] = []
    monkeypatch.setattr(install_tools, "ROOT", root)
    monkeypatch.setattr(install_tools, "install", lambda manifest, target, archives, tools: given.append(target))
    monkeypatch.setattr(sys, "argv", ["install_tools.py", "--destination", shaped])
    monkeypatch.chdir(root)
    with pytest.raises(SystemExit) as stopped:
        install_tools.main()
    check(stopped.value.code == 1 and not given, f"{destination}: refused before any install: {stopped.value.code} {given}")
    check(not list((owner / ".tools").glob("*/*")), f"{destination}: nothing was written in the owner's .tools")


def test_a_linked_worktree_may_install_binaries_into_a_folder_of_its_own(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    owner, root = owner_and_worktree(tmp_path)
    given: list[Path] = []
    monkeypatch.setattr(install_tools, "ROOT", root)
    monkeypatch.setattr(install_tools, "install", lambda manifest, target, archives, tools: given.append(target))
    monkeypatch.setattr(sys, "argv", ["install_tools.py", "--destination", "scratch"])
    monkeypatch.chdir(root)
    install_tools.main()
    check(given == [Path("scratch")], f"{given}")
    check(not list((owner / ".tools").glob("*/*")), "the owner's .tools is untouched")


def generation(root: Path, name: str, marker: str = "") -> Path:
    """Create a complete generation folder running the project Python on an interpreter outside environment folders."""
    path = folder(root / name, marker)
    minor = python_version.version()
    py = path / "bin/python"
    py.parent.mkdir(parents=True, exist_ok=True)
    py.write_text(f'#!/bin/sh\nif [ "$1" = --version ]; then echo "Python {minor}.7"; exit 0; fi\nexit 0\n', encoding="utf-8")
    py.chmod(0o755)
    (path / "pyvenv.cfg").write_text(f"home = {root.parent / 'external-python'}\n", encoding="utf-8")
    return path


def test_journaled_switch_rollback_and_confirm_contract(tmp_path: Path) -> None:
    """Register b949687 finding 1: --switch writes a synced exclusive journal beside the link; --rollback restores link then removes only the new folder;
    --confirm removes the journal."""
    env_a = folder(tmp_path / "env-a", "old")
    env_b = built_by(tmp_path / "env-b", "new")
    link = tmp_path / "env"
    link.symlink_to("env-a")

    token = "a" * 32
    info = os.lstat(env_b)
    journal = python_version.journaled_switch(link, "env-b", token=token)
    check(journal.is_file() and os.readlink(link) == "env-b", "journal written and link switched")
    data = json.loads(journal.read_text(encoding="utf-8"))
    recorded = {"link": str(link), "old": "env-a", "new": "env-b", "token": token, "resolved": True}
    check(data == {**recorded, "generation": str(env_b), "identity": [info.st_dev, info.st_ino]}, f"{data}")
    with pytest.raises(SystemExit):
        python_version.journaled_switch(link, "env-a", token=token)

    python_version.rollback_links([link], tmp_path, token)
    check(os.readlink(link) == "env-a" and (env_a / "marker").read_text() == "old", "old link and folder restored")
    check(not env_b.exists() and not journal.exists(), "new folder and journal removed")

    # Rollback when the link still names the old target (interrupted after journal write, before rename)
    env_c = built_by(tmp_path / "env-c", "new")
    python_version.write_switch_journal(link, "env-a", "env-c", token=token)
    python_version.rollback_links([link], tmp_path, token)
    check(os.readlink(link) == "env-a" and env_a.is_dir() and not env_c.exists(), "removes only new folder when link still names old")

    # Rollback on first install (old is None)
    link.unlink()
    env_d = built_by(tmp_path / "env-d", "first")
    python_version.journaled_switch(link, "env-d", token=token)
    python_version.rollback_links([link], tmp_path, token)
    check(not os.path.lexists(link) and not env_d.exists(), "first-install rollback unlinks link and removes new folder")

    # Confirm removes the journal and preserves both folders
    env_e = folder(tmp_path / "env-e", "confirmed")
    result = helper(tmp_path, "--switch", str(link), "env-e", "--token", token)
    check(result.returncode == 0 and (tmp_path / "env.switch-journal").is_file(), f"{result.stderr}")
    confirm = helper(tmp_path, "--confirm", str(link), "--token", token)
    check(confirm.returncode == 0 and not (tmp_path / "env.switch-journal").exists() and env_e.is_dir(), f"{confirm.stderr}")


def test_two_journals_of_different_tokens_only_act_on_matching_token(tmp_path: Path) -> None:
    """Run ownership: rollback and confirm act only on journals whose token matches the current run's token."""
    env1_a = folder(tmp_path / "env1-a", "old1")
    env1_b = built_by(tmp_path / "env1-b", "new1", "1" * 32)
    env2_a = folder(tmp_path / "env2-a", "old2")
    env2_b = built_by(tmp_path / "env2-b", "new2", "2" * 32)
    link1 = tmp_path / "env1"
    link2 = tmp_path / "env2"
    link1.symlink_to("env1-a")
    link2.symlink_to("env2-a")

    token1 = "1" * 32
    token2 = "2" * 32
    journal1 = python_version.journaled_switch(link1, "env1-b", token=token1)
    journal2 = python_version.journaled_switch(link2, "env2-b", token=token2)

    rollback = helper(tmp_path, "--rollback", str(link1), str(link2), "--token", token1)
    check(rollback.returncode == 0, f"{rollback.stderr}")
    check(os.readlink(link1) == "env1-a" and env1_a.is_dir() and not env1_b.exists() and not journal1.exists(), "token1 journal rolled back")
    check(os.readlink(link2) == "env2-b" and env2_a.is_dir() and env2_b.is_dir() and journal2.is_file(), "token2 journal left untouched by token1 rollback")
    check(json.loads(journal2.read_text(encoding="utf-8")).get("token") == token2, "token2 journal bytes preserved")

    # Re-create link1 switch with token1 and confirm only token2
    env1_c = folder(tmp_path / "env1-c", "new1c")
    journal1_c = python_version.journaled_switch(link1, "env1-c", token=token1)
    confirm = helper(tmp_path, "--confirm", str(link1), str(link2), "--token", token2)
    check(confirm.returncode == 0, f"{confirm.stderr}")
    check(not journal2.exists() and journal1_c.is_file(), "confirm removes only token2 journal")
    check(os.readlink(link1) == "env1-c" and env1_c.is_dir(), "token1 link and folder untouched")


def test_exclusive_create_failure_refuses_without_rollback_or_touching_journal(tmp_path: Path) -> None:
    """Exclusive create failure: --switch and publish_environments refuse without rolling back or touching an existing journal."""
    env_a = folder(tmp_path / "env-a", "old")
    env_b = folder(tmp_path / "env-b", "current")
    env_c = built_by(tmp_path / "env-c", "new", "b" * 32)
    link = tmp_path / "env"
    link.symlink_to("env-b")
    token_old = "a" * 32
    token_new = "b" * 32
    journal = link.with_name("env.switch-journal")
    journal.write_text(json.dumps({"link": str(link), "old": "env-a", "new": "env-b", "token": token_old}), encoding="utf-8")

    # Direct --switch refusal
    switch = helper(tmp_path, "--switch", str(link), "env-c", "--token", token_new)
    check(switch.returncode != 0, "switch must fail when journal exists")
    check(os.readlink(link) == "env-b" and env_a.is_dir() and env_b.is_dir() and env_c.is_dir(), "no link or folder touched by --switch")
    check(json.loads(journal.read_text(encoding="utf-8"))["token"] == token_old, "existing journal untouched by --switch")

    # Multi-batch publish_environments: first link switched in this run rolls back; second link with existing journal is untouched, its new folder discarded
    other_old = folder(tmp_path / "other-old", "old")
    other_new = built_by(tmp_path / "other-new", "new", "b" * 32)
    other_link = tmp_path / "other"
    other_link.symlink_to("other-old")
    with pytest.raises(SystemExit):
        python_version.publish_environments(
            [(other_link, other_new, os.lstat(other_new)), (link, env_c, os.lstat(env_c))],
            token=token_new,
        )
    check(os.readlink(other_link) == "other-old" and other_old.is_dir() and not other_new.exists(), "first link rolled back")
    check(not other_link.with_name("other.switch-journal").exists(), "first link journal removed")
    check(os.readlink(link) == "env-b" and env_a.is_dir() and env_b.is_dir() and not env_c.exists(), "existing journal not rolled back; new folder discarded")
    check(json.loads(journal.read_text(encoding="utf-8"))["token"] == token_old, "existing journal still intact")


@pytest.mark.parametrize("content", ["", '{"link": "cut off', "[]"])
def test_an_unreadable_journal_is_never_acted_on_and_only_keep_current_removes_it(tmp_path: Path, content: str) -> None:
    """A journal that names no token (a SIGKILL can leave one half written) belongs to no run: publication refuses without rollback, --confirm and
    --rollback leave it alone, keep-old refuses it and keep-current removes it with the link unchanged."""
    (tmp_path / "pyproject.toml").write_text(f'[project]\nrequires-python = "=={python_version.version()}.*"\n', encoding="utf-8")
    env_a = folder(tmp_path / "env-a", "old")
    env_b = built_by(tmp_path / "env-b", "new")
    link = tmp_path / "env"
    link.symlink_to("env-a")
    journal = tmp_path / "env.switch-journal"
    journal.write_text(content, encoding="utf-8")

    def cli(*arguments: str) -> CompletedProcess[str]:
        """Run the helper in the fixture checkout."""
        command = ["-m", "scripts.quality.python_version", *arguments]
        return run_command(sys.executable, command, cwd=tmp_path, env={**environment_without_builder(), "PYTHONPATH": str(ROOT)}, timeout=60)

    with pytest.raises(SystemExit) as refused:
        python_version.publish_environments([(link, env_b, os.lstat(env_b))], token="a" * 32)
    check("already exists" in str(refused.value), f"{refused.value}")
    check(os.readlink(link) == "env-a" and env_a.is_dir() and not env_b.exists(), "link kept and this run's new folder removed")
    for action in ("--confirm", "--rollback"):
        result = cli(action, "env", "--token", "a" * 32)
        check(result.returncode == 0 and journal.read_text(encoding="utf-8") == content, f"{action}: {result.returncode} {result.stderr}")
    blocked = cli("--check-journals", "env")
    check(blocked.returncode == 1 and "(unreadable)" in blocked.stderr and "--resolve-journal env" in blocked.stderr, f"{blocked.stderr}")
    keep_old = cli("--resolve-journal", "env", "keep-old")
    check(keep_old.returncode == 1 and journal.is_file() and os.readlink(link) == "env-a", f"keep-old: {keep_old.returncode} {keep_old.stderr}")
    keep_current = cli("--resolve-journal", "env", "keep-current")
    check(keep_current.returncode == 0 and not journal.exists(), f"keep-current: {keep_current.returncode} {keep_current.stderr}")
    check(os.readlink(link) == "env-a" and env_a.is_dir(), "keep-current leaves the link and folders as they are")


@pytest.mark.parametrize("step", ["write_switch_journal", "replace_link"])
def test_publication_interrupted_at_a_switch_step_leaves_no_journal_or_new_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: str) -> None:
    """An interrupt right after the journal write or right after the rename rolls back this run's own journal, so the next run is not blocked."""
    env_a = folder(tmp_path / "env-a", "old")
    env_b = built_by(tmp_path / "env-b", "new")
    link = tmp_path / "env"
    link.symlink_to("env-a")
    real = getattr(python_version, step)
    interrupted: list[str] = []

    def once(*arguments: Any) -> Any:
        """Do the real step, then interrupt the first call only."""
        result = real(*arguments)
        if not interrupted:
            interrupted.append(step)
            raise KeyboardInterrupt
        return result

    monkeypatch.setattr(python_version, step, once)
    with pytest.raises(KeyboardInterrupt):
        python_version.publish_environments([(link, env_b, os.lstat(env_b))], token="a" * 32)
    check(os.readlink(link) == "env-a" and env_a.is_dir() and not env_b.exists(), "old link restored and new folder removed")
    check(not (tmp_path / "env.switch-journal").exists(), "no journal is left behind")


def test_resolve_journal_keep_current_keep_old_and_incomplete_refusal(tmp_path: Path) -> None:
    """--resolve-journal resolves a pending switch without deleting any folder, and keep-old refuses an incomplete old generation."""
    (tmp_path / "pyproject.toml").write_text(f'[project]\nrequires-python = "=={python_version.version()}.*"\n', encoding="utf-8")
    (tmp_path / "config").mkdir()
    (tmp_path / "config/quality_tools.json").write_text((ROOT / "config/quality_tools.json").read_text(encoding="utf-8"), encoding="utf-8")
    store = tmp_path / ".venvs"
    store.mkdir()
    gen_a = generation(store, f"py{python_version.version().replace('.', '')}-a000000000000001", "old")
    gen_b = generation(store, f"py{python_version.version().replace('.', '')}-b000000000000002", "new")
    link = tmp_path / ".venv"
    link.symlink_to(f".venvs/{gen_b.name}")
    journal = tmp_path / ".venv.switch-journal"
    journal.write_text(
        json.dumps({"link": str(link), "old": f".venvs/{gen_a.name}", "new": f".venvs/{gen_b.name}", "token": "c" * 32}),
        encoding="utf-8",
    )

    keep_curr = run_command(
        sys.executable,
        ["-m", "scripts.quality.python_version", "--resolve-journal", ".venv", "keep-current"],
        cwd=tmp_path,
        env={**environment_without_builder(), "PYTHONPATH": str(ROOT)},
        timeout=60,
    )
    check(keep_curr.returncode == 0, f"{keep_curr.stderr}")
    check(not journal.exists() and os.readlink(link) == f".venvs/{gen_b.name}", "keep-current removes journal and keeps link on B")
    check(gen_a.is_dir() and gen_b.is_dir(), "keep-current removes no generation folder")

    # keep-old restores link to A and removes journal without deleting B
    journal.write_text(
        json.dumps({"link": str(link), "old": f".venvs/{gen_a.name}", "new": f".venvs/{gen_b.name}", "token": "d" * 32}),
        encoding="utf-8",
    )
    keep_old = run_command(
        sys.executable,
        ["-m", "scripts.quality.python_version", "--resolve-journal", ".venv", "keep-old"],
        cwd=tmp_path,
        env={**environment_without_builder(), "PYTHONPATH": str(ROOT)},
        timeout=60,
    )
    check(keep_old.returncode == 0, f"{keep_old.stderr}")
    check(not journal.exists() and os.readlink(link) == f".venvs/{gen_a.name}", "keep-old restores link to A and removes journal")
    check(gen_a.is_dir() and gen_b.is_dir(), "keep-old removes no generation folder")

    # Incomplete old generation is refused by keep-old without changing link or removing journal
    link.unlink()
    link.symlink_to(f".venvs/{gen_b.name}")
    (gen_a / "bin/python").unlink()
    journal.write_text(
        json.dumps({"link": str(link), "old": f".venvs/{gen_a.name}", "new": f".venvs/{gen_b.name}", "token": "e" * 32}),
        encoding="utf-8",
    )
    for label, setup in (
        ("missing bin/python", lambda: None),
        ("missing pyvenv.cfg", lambda: (gen_a / "pyvenv.cfg").unlink()),
        ("missing old dir", lambda: shutil.rmtree(gen_a)),
        (
            "null old target",
            lambda: journal.write_text(json.dumps({"link": str(link), "old": None, "new": f".venvs/{gen_b.name}", "token": "f" * 32}), encoding="utf-8"),
        ),
    ):
        setup()
        refused = run_command(
            sys.executable,
            ["-m", "scripts.quality.python_version", "--resolve-journal", ".venv", "keep-old"],
            cwd=tmp_path,
            env={**environment_without_builder(), "PYTHONPATH": str(ROOT)},
            timeout=60,
        )
        check(
            refused.returncode != 0 and journal.is_file() and os.readlink(link) == f".venvs/{gen_b.name}",
            f"{label}: incomplete old refused: {refused.returncode} {refused.stderr}",
        )
    journal.unlink()
    missing_journal = run_command(
        sys.executable,
        ["-m", "scripts.quality.python_version", "--resolve-journal", ".venv", "keep-current"],
        cwd=tmp_path,
        env={**environment_without_builder(), "PYTHONPATH": str(ROOT)},
        timeout=60,
    )
    check(missing_journal.returncode != 0, "missing journal must be refused")


# --- public links and aliases (owner rule 42) ---------------------------------------------------------------------------------------------------------

KILLED_BEFORE_THE_RENAME = """
import os, signal
from pathlib import Path
from scripts.quality import python_version

os.replace = lambda *arguments: os.kill(os.getpid(), signal.SIGKILL)
python_version.journaled_switch(Path(".venv"), ".venvs/py313-b000000000000002", "a" * 32)
"""
GENERATION_A = ".venvs/py313-a000000000000001"
GENERATION_B = ".venvs/py313-b000000000000002"


def two_generations(root: Path, current: str = GENERATION_B) -> tuple[Path, Path]:
    """A scratch checkout with two complete generations, an empty ``.tools`` and ``.venv`` naming ``current``."""
    (root / "pyproject.toml").write_text(f'[project]\nrequires-python = "=={python_version.version()}.*"\n', encoding="utf-8")
    (root / ".venvs").mkdir()
    (root / ".tools").mkdir()
    built = generation(root / ".venvs", Path(GENERATION_A).name, "old"), generation(root / ".venvs", Path(GENERATION_B).name, "new")
    (root / ".venv").symlink_to(current)
    return built


def pending_journal(root: Path, old: str, new: str) -> Path:
    journal = root / ".venv.switch-journal"
    journal.write_text(json.dumps({"link": str(root / ".venv"), "old": old, "new": new, "token": "a" * 32}), encoding="utf-8")
    return journal


def helper(root: Path, *arguments: str) -> CompletedProcess[str]:
    """Run the helper's command line in the scratch checkout."""
    command = ["-m", "scripts.quality.python_version", *arguments]
    return run_command(sys.executable, command, cwd=root, env={**environment_without_builder(), "PYTHONPATH": str(ROOT)}, timeout=60)


def switch_leftovers(root: Path) -> list[str]:
    """The names beside ``.venv`` that a switch made and that are not its journal."""
    return sorted(name for name in os.listdir(root) if name.startswith(".venv.switch") and name != ".venv.switch-journal")


@pytest.mark.parametrize("target", ["../.venv/only-new", "../.venv/only-new/../bin"])
def test_keep_old_refuses_when_a_public_alias_would_stop_resolving(tmp_path: Path, target: str) -> None:
    _, new = two_generations(tmp_path)
    (new / "only-new").mkdir()
    alias = tmp_path / ".tools/compat"
    alias.symlink_to(target)
    journal = pending_journal(tmp_path, GENERATION_A, GENERATION_B)
    before = journal.read_text(encoding="utf-8")

    refused = helper(tmp_path, "--resolve-journal", ".venv", "keep-old")
    check(refused.returncode != 0 and ".tools/compat" in refused.stderr and ".venv" in refused.stderr, f"{refused.returncode} {refused.stderr}")
    check(os.readlink(tmp_path / ".venv") == GENERATION_B and alias.is_dir() and journal.read_text(encoding="utf-8") == before, "nothing changed")

    alias.unlink()
    resolved = helper(tmp_path, "--resolve-journal", ".venv", "keep-old")
    check(resolved.returncode == 0 and os.readlink(tmp_path / ".venv") == GENERATION_A and not journal.exists(), f"{resolved.stderr}")


def test_a_rollback_never_removes_a_generation_that_an_alias_names(tmp_path: Path) -> None:
    old, new = two_generations(tmp_path)
    (tmp_path / ".tools/compat").symlink_to(f"../{GENERATION_A}")
    switched = helper(tmp_path, "--switch", ".venv", GENERATION_A, "--token", "a" * 32)
    check(switched.returncode == 0, switched.stderr)

    rolled = helper(tmp_path, "--rollback", ".venv", "--token", "a" * 32)
    check(rolled.returncode == 0 and os.readlink(tmp_path / ".venv") == GENERATION_B, f"{rolled.returncode} {rolled.stderr}")
    check(old.is_dir() and new.is_dir() and (tmp_path / ".tools/compat").is_dir(), "the generation the alias names is kept")
    check(f"kept {old}" in rolled.stderr and not (tmp_path / ".venv.switch-journal").exists(), rolled.stderr)


@pytest.mark.parametrize("cleaner", ["start", "rollback"])
def test_the_temporary_link_that_a_kill_leaves_is_removed_by_its_exact_name(tmp_path: Path, cleaner: str) -> None:
    two_generations(tmp_path, current=GENERATION_A)
    environment = {**environment_without_builder(), "PYTHONPATH": str(ROOT)}
    killed = run_command(sys.executable, ["-c", KILLED_BEFORE_THE_RENAME], cwd=tmp_path, env=environment, timeout=60)
    check(killed.returncode != 0 and len(switch_leftovers(tmp_path)) == 1, f"the kill leaves one temporary link: {os.listdir(tmp_path)}")
    leftover = switch_leftovers(tmp_path)[0]
    unrelated = tmp_path / ".venv.switch-42-abcd"
    unrelated.symlink_to(GENERATION_A)

    arguments = ["--check-journals", ".venv"] if cleaner == "start" else ["--rollback", ".venv", "--token", "a" * 32]
    result = helper(tmp_path, *arguments)
    check(result.returncode == (1 if cleaner == "start" else 0), f"{result.returncode} {result.stderr}")
    check(switch_leftovers(tmp_path) == [unrelated.name] and leftover in result.stderr, f"{switch_leftovers(tmp_path)} {result.stderr}")
    check(os.readlink(tmp_path / ".venv") == GENERATION_A, ".venv is left as it is")


def test_a_folder_with_the_temporary_link_name_is_never_removed(tmp_path: Path) -> None:
    two_generations(tmp_path)
    in_the_way = folder(tmp_path / ".venv.switch-link", "kept")
    started = helper(tmp_path, "--check-journals", ".venv")
    check(started.returncode == 0 and (in_the_way / "marker").is_file(), started.stderr)
    switched = helper(tmp_path, "--switch", ".venv", GENERATION_A, "--token", "a" * 32)
    check(switched.returncode != 0 and ".venv.switch-link" in switched.stderr, f"{switched.returncode} {switched.stderr}")
    check(os.readlink(tmp_path / ".venv") == GENERATION_B and (in_the_way / "marker").is_file(), "nothing is replaced")


def test_a_failed_publication_restores_every_link_before_it_judges_any(tmp_path: Path) -> None:
    """A tool link whose old target runs through ``.venv`` can only be put back once ``.venv`` is."""
    old = folder(tmp_path / "env-a", "old")
    new = built_by(tmp_path / "env-b", "new")
    (old / "dvc-env").mkdir()
    (tmp_path / ".venv").symlink_to("env-a")
    (tmp_path / ".tools").mkdir()
    tool = tmp_path / ".tools/dvc"
    tool.symlink_to("../.venv/dvc-env")
    tool_new = built_by(tmp_path / ".tools/dvc-c000000000000003", "new tool")
    real_folder = folder(tmp_path / ".tools/blocked", "not a link")
    batches = [(tmp_path / ".venv", new), (tool, tool_new), (real_folder, tool_new)]

    with pytest.raises(SystemExit) as refused:
        python_version.publish_environments([(link, built, os.lstat(built)) for link, built in batches], token="a" * 32)
    check("is not a link" in str(refused.value), f"{refused.value}")
    check(os.readlink(tmp_path / ".venv") == "env-a" and os.readlink(tool) == "../.venv/dvc-env" and tool.is_dir(), "both links are back")
    check(not list(tmp_path.rglob("*.switch-journal")), "no journal is left")
    check(old.is_dir() and not new.exists() and not tool_new.exists(), "only this run's unnamed folders are removed")


def test_a_rollback_keeps_the_journal_when_the_old_folder_is_gone(tmp_path: Path) -> None:
    old, new = two_generations(tmp_path, current=GENERATION_A)
    switched = helper(tmp_path, "--switch", ".venv", GENERATION_B, "--token", "a" * 32)
    check(switched.returncode == 0, switched.stderr)
    shutil.rmtree(old)

    rolled = helper(tmp_path, "--rollback", ".venv", "--token", "a" * 32)
    check(rolled.returncode != 0 and "no longer a folder" in rolled.stderr, f"{rolled.returncode} {rolled.stderr}")
    check(os.readlink(tmp_path / ".venv") == GENERATION_B and new.is_dir() and (tmp_path / ".venv.switch-journal").is_file(), "nothing changed")
