"""Fresh generations, restored links, identity checks and strict markers (registers H2, M2 to M5 and L1 of Python 3.13 design 2, round 3).

Every case runs in a disposable scratch folder. Nothing deletes a prior generation: a build gets a fresh, exclusively made folder in a real store, a failed
install of any step puts every prior public link back, a metadata check asks the environment's own interpreter, and a lock marker must be well formed.
"""

from __future__ import annotations

import hashlib
import os
import sys
from pathlib import Path

import pytest

from scripts.process import CalledProcessError, run_command
from scripts.quality import python_version
from tests.support import check
from tests.test_install_script import EXPECTED_STEPS, Checkout

ROOT = Path(__file__).resolve().parents[1]
MINOR = python_version.version()
BANNER = f"Python {MINOR}.7"
PREVIOUS = f"3.{int(MINOR[2:]) - 1}"


def helper(root: Path, *arguments: str) -> tuple[int, str]:
    result = run_command(
        sys.executable, ["-m", "scripts.quality.python_version", *arguments], cwd=root, env={**os.environ, "PYTHONPATH": str(ROOT)}, timeout=60
    )
    return result.returncode, result.stdout + result.stderr


def links(root: Path) -> dict[str, str]:
    """Every public link: ``.venv`` and each link directly in ``.tools``, with its text."""
    found = {name: os.readlink(root / name) for name in (".venv",) if (root / name).is_symlink()}
    if (root / ".tools").is_dir():
        found |= {f".tools/{path.name}": os.readlink(path) for path in sorted((root / ".tools").iterdir()) if path.is_symlink()}
    return found


def generations(root: Path) -> dict[str, str]:
    return {str(path.relative_to(root)): "folder" for path in sorted((root / ".venvs").glob("*"))} if (root / ".venvs").is_dir() else {}


# --- the restore of public links (M5) -----------------------------------------------------------------------------------------------------------------


def test_restore_puts_every_prior_link_back_and_removes_only_a_link_that_did_not_exist(tmp_path: Path) -> None:
    root = tmp_path / "root"
    (root / ".venvs/old").mkdir(parents=True)
    (root / ".venvs/new").mkdir()
    (root / ".tools/dvc-a").mkdir(parents=True)
    (root / ".tools/dvc-b").mkdir()
    (root / ".venv").symlink_to(".venvs/old")
    (root / ".tools/dvc").symlink_to("dvc-a")
    snapshot = tmp_path / "links.json"
    code, text = helper(root, "--snapshot", str(snapshot))
    check(code == 0, text)
    (root / ".venv").unlink()
    (root / ".venv").symlink_to(".venvs/new")
    (root / ".tools/dvc").unlink()
    (root / ".tools/dvc").symlink_to("dvc-b")
    (root / ".tools/sqlfluff").symlink_to("dvc-b")  # a link that the failed run made
    code, text = helper(root, "--restore", str(snapshot))
    check(code == 0, text)
    check(links(root) == {".venv": ".venvs/old", ".tools/dvc": "dvc-a"}, f"{links(root)}")
    check((root / ".venvs/new").is_dir() and (root / ".tools/dvc-b").is_dir(), "no folder is touched")


def test_restore_of_a_link_whose_old_folder_is_gone_refuses_and_changes_nothing(tmp_path: Path) -> None:
    root = tmp_path / "root"
    (root / ".venvs/old").mkdir(parents=True)
    (root / ".venvs/new").mkdir()
    (root / ".venv").symlink_to(".venvs/old")
    snapshot = tmp_path / "links.json"
    helper(root, "--snapshot", str(snapshot))
    (root / ".venv").unlink()
    (root / ".venv").symlink_to(".venvs/new")
    (root / ".venvs/old").rmdir()
    code, text = helper(root, "--restore", str(snapshot))
    check(code == 1 and os.readlink(root / ".venv") == ".venvs/new", f"{code} {text}")


# --- the installer, end to end in a fake checkout ------------------------------------------------------------------------------------------------------


def installed(tmp_path: Path, lock: str = "lock A") -> Checkout:
    checkout = Checkout(tmp_path)
    result = checkout.run(lock=lock)
    check(result.returncode == 0, f"{result.stdout}\n{result.stderr}")
    return checkout


STEP_FAILURES = [
    "-m scripts.lakehouse.dbt_package_archive" if step.endswith("dbt_package_archive verify") else step
    for step in EXPECTED_STEPS
    if step not in {"scripts/quality/install_tools.py", "-m scripts.quality.lock_env export host --output"}
]


@pytest.mark.parametrize("step", STEP_FAILURES)
def test_a_failure_at_any_step_leaves_every_prior_public_link_and_folder_as_it_was(tmp_path: Path, step: str) -> None:
    """Register M5: each later step is failed in turn on an upgrade from lock A to lock B. The links and every folder of A are as before."""
    checkout = installed(tmp_path)
    before_links, before_generations = links(checkout.root), generations(checkout.root)
    check(".venv" in before_links and ".tools/dvc" in before_links, f"the first install made the public links: {before_links}")
    result = checkout.run(lock="lock B", fail_on=step)
    check(result.returncode == 1, f"{step}: {result.returncode} {result.stdout} {result.stderr}")
    check(links(checkout.root) == before_links, f"{step}: every public link is as before: {links(checkout.root)} {result.stderr}")
    check(all(name in generations(checkout.root) for name in before_generations), f"{step}: every earlier folder is there: {generations(checkout.root)}")
    check((checkout.root / ".venv/bin/python").is_file() and (checkout.root / ".tools/dvc").is_dir(), f"{step}: the links still work")


def test_an_interrupt_after_the_switch_also_restores_the_links(tmp_path: Path) -> None:
    checkout = installed(tmp_path)
    before = links(checkout.root)
    result = checkout.run(lock="lock B", interrupt_on="install_lint_tools")
    check(result.returncode != 0 and links(checkout.root) == before, f"{result.returncode} {links(checkout.root)} {result.stderr}")


def test_a_failed_builder_never_removes_the_generation_that_a_link_still_names(tmp_path: Path) -> None:
    """Register H2, first reproduction (a normal retry): lock A, an archive link to A, lock B failing late, then lock A with the builder failing."""
    checkout = installed(tmp_path)
    old = checkout.root / ".venvs" / os.path.basename(os.readlink(checkout.root / ".venv"))
    old_inode = old.stat().st_ino
    (checkout.root / ".tools/archived-host").symlink_to(f"../.venvs/{old.name}")
    first = checkout.run(lock="lock B", fail_on="-m scripts.quality.install_markdownlint")
    (old / "bin/broken").touch()
    second = checkout.run(lock="lock A", fail_on="-m venv")
    check(first.returncode == 1 and second.returncode == 1, f"{first.stderr} {second.stderr}")
    check(old.is_dir() and old.stat().st_ino == old_inode, "the original A generation inode is untouched")
    check((checkout.root / ".tools/archived-host/bin/python").is_file(), "the archived generation and its link are whole")
    check(os.readlink(checkout.root / ".venv") == f".venvs/{old.name}", f"{os.readlink(checkout.root / '.venv')}")
    check(any(line.endswith(f"{old.name}-r2") for line in checkout.calls() if "-m venv " in line), f"same-key retry attempted -r2: {checkout.calls()}")
    check(not (checkout.root / ".venvs" / f"{old.name}-r2").exists(), "failed -r2 folder was removed")


def test_a_successful_upgrade_keeps_the_old_generation_and_prints_no_deletion(tmp_path: Path) -> None:
    checkout = installed(tmp_path)
    old = os.readlink(checkout.root / ".venv")
    result = checkout.run(lock="lock B")
    check(result.returncode == 0, f"{result.stdout} {result.stderr}")
    check((checkout.root / old).is_dir() and os.readlink(checkout.root / ".venv") != old, "the old generation stays and .venv names the new one")
    text = (result.stdout + result.stderr).lower()
    check(not any(word in text for word in ("rm -rf", "remove it", "removing", "deleted")), f"no deletion text: {text}")
    check(f"{old}" in result.stdout, f"the old generation is listed by the report: {result.stdout}")


def key_for(checkout: Checkout, text: str) -> str:
    """The key the install script calculates: the SHA-256 of ``builder <path>``, ``version <banner>``, ``requirements.txt`` and the lock (first 16 digits)."""
    digest = hashlib.sha256(f"builder {checkout.builder}\nversion {BANNER}\nrequirements.txt\n{text}\n".encode()).hexdigest()
    return digest[:16]


def test_an_occupied_final_path_is_never_replaced_the_next_free_name_is_built(tmp_path: Path) -> None:
    """Register H2: a folder holding other data sits at the path the build calculates. The build leaves it and builds ``-r2`` beside it."""
    checkout = Checkout(tmp_path)
    (checkout.root / ".venvs").mkdir()
    taken = checkout.root / ".venvs" / f"py{MINOR.replace('.', '')}-{key_for(checkout, 'lock-a==1.0.0')}"
    taken.mkdir()
    (taken / "marker").write_text("someone else's data")
    result = checkout.run()
    check(result.returncode == 0, f"{result.stdout} {result.stderr}")
    check((taken / "marker").read_text() == "someone else's data", "the occupied folder is untouched")
    check(os.readlink(checkout.root / ".venv") == f".venvs/{taken.name}-r2", f"{os.readlink(checkout.root / '.venv')}")


def test_a_store_that_is_a_link_is_refused_before_anything_is_built_or_removed(tmp_path: Path) -> None:
    """Register H2, second reproduction: ``.venvs`` is a link to another folder that holds a marker at the calculated path."""
    checkout = Checkout(tmp_path)
    other = tmp_path / "other_store"
    other.mkdir()
    (checkout.root / ".venvs").symlink_to(other)
    marked = other / f"py{MINOR.replace('.', '')}-{key_for(checkout, 'lock-a==1.0.0')}"
    marked.mkdir()
    (marked / "marker").write_text("keep")
    result = checkout.run(fail_on="-m venv")
    check(result.returncode == 1 and (marked / "marker").read_text() == "keep", f"{result.returncode} {result.stderr}")
    check(not any(".venvs" in call and "-m venv" in call for call in checkout.calls()), f"no build was started: {checkout.calls()}")


def test_every_tool_call_runs_with_bytecode_writing_off(tmp_path: Path) -> None:
    """Register M2: the script exports PYTHONDONTWRITEBYTECODE, so no step (``pip check`` in a linked worktree included) writes ``.pyc`` files."""
    checkout = Checkout(tmp_path)
    result = checkout.run()
    log = Path(f"{checkout.log}.env")
    check(result.returncode == 0 and log.is_file(), f"{result.stderr}")
    values = set(log.read_text().split())
    check(values == {"1"}, f"every logged call ran with PYTHONDONTWRITEBYTECODE=1: {values}")
    check(not list(checkout.root.rglob("*.pyc")), f"no bytecode file appears anywhere in the checkout tree: {list(checkout.root.rglob('*.pyc'))}")


# --- the tool environments built by the Python helper --------------------------------------------------------------------------------------------------

BUILDER = """#!/bin/sh
if [ "$1" = "--version" ]; then echo "{banner}"; exit 0; fi
if [ "$1 $2" = "-m venv" ]; then
  [ -n "$BUILDER_FAILS" ] && exit 9
  mkdir -p "$3/bin"
  printf '#!/bin/sh\\nif [ "$1" = "--version" ]; then echo "{banner}"; fi\\n' > "$3/bin/python"
  chmod 755 "$3/bin/python"
  printf 'home = %s\\n' "$(dirname "$0")" > "$3/pyvenv.cfg"
fi
exit 0
"""


def tool_root(tmp_path: Path) -> tuple[Path, Path]:
    root = tmp_path / "root"
    (root / "config").mkdir(parents=True)
    (root / "pyproject.toml").write_text(f'[project]\nrequires-python = "=={MINOR}.*"\n')
    builder = tmp_path / "builder" / f"python{MINOR}"
    builder.parent.mkdir()
    builder.write_text(BUILDER.format(banner=BANNER))
    builder.chmod(0o755)
    (root / "config/python_builder.txt").write_text(f"{builder}\n")
    return root, builder


def test_a_builder_that_fails_leaves_an_occupied_calculated_path_and_a_linked_store_alone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Register H2, third reproduction: the Python tool builder's calculated path holds a marker (in a linked store); the stand-in builder exits 9."""
    root, builder = tool_root(tmp_path)
    monkeypatch.setenv("BUILDER_FAILS", "1")
    monkeypatch.delenv("HAI_PYTHON_BUILDER", raising=False)
    other = tmp_path / "other"
    other.mkdir()
    (root / ".tools").symlink_to(other)
    destination = root / ".tools" / "dvc"
    key = python_version.environment_key(builder, BANNER, [])
    (other / f"dvc-{key}").mkdir()
    (other / f"dvc-{key}/marker").write_text("keep")
    with pytest.raises(SystemExit):
        python_version.create_environment(destination, 10, root=root)
    check((other / f"dvc-{key}/marker").read_text() == "keep", "the marker survives")


def test_a_tool_build_never_uses_an_occupied_final_path_and_builds_the_next_free_name(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Register H2 for the tool installers: the calculated path holds a marker in a real store. The build leaves it whole and makes ``-r2``."""
    root, builder = tool_root(tmp_path)
    monkeypatch.delenv("HAI_PYTHON_BUILDER", raising=False)
    monkeypatch.delenv("BUILDER_FAILS", raising=False)
    destination = root / ".tools" / "dvc"
    destination.parent.mkdir()
    key = python_version.environment_key(builder, BANNER, [])
    (destination.parent / f"dvc-{key}").mkdir()
    (destination.parent / f"dvc-{key}/marker").write_text("someone else's data")
    check(python_version.create_environment(destination, 10, root=root) is True, "a build was made")
    check(os.readlink(destination) == f"dvc-{key}-r2", f"{os.readlink(destination)}")
    check((destination.parent / f"dvc-{key}/marker").read_text() == "someone else's data", "the occupied folder is untouched")


def test_a_builder_failure_in_a_real_store_leaves_the_old_generation_and_link(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root, builder = tool_root(tmp_path)
    monkeypatch.delenv("HAI_PYTHON_BUILDER", raising=False)
    destination = root / ".tools" / "dvc"
    destination.parent.mkdir()
    check(python_version.create_environment(destination, 10, root=root) is True, "the first build")
    first = os.readlink(destination)
    (destination.parent / "dvc-extra").mkdir()
    monkeypatch.setenv("BUILDER_FAILS", "1")
    requirements = tmp_path / "requirements.txt"
    requirements.write_text("alpha==1.0\n")
    with pytest.raises(CalledProcessError):
        python_version.create_environment(destination, 10, [requirements], root=root)
    check(os.readlink(destination) == first and (destination.parent / first).is_dir(), "the link and its folder are as before")
    check(sorted(path.name for path in destination.parent.iterdir()) == sorted([first, "dvc", "dvc-extra"]), f"{sorted(destination.parent.iterdir())}")


# --- identity, not spelling (M3) ----------------------------------------------------------------------------------------------------------------------


def test_a_tool_link_that_hops_through_another_link_is_not_a_current_generation(tmp_path: Path) -> None:
    """Register M3, second reproduction: ``.tools/dvc`` names ``hop/../dvc-<key>`` and ``hop`` leads outside. Walked as the system walks it, that is not
    beside the link. The plain forms are still accepted."""
    store = tmp_path / ".tools"
    digest = "0123456789abcdef"
    outside = tmp_path / "outside" / "nested"
    outside.mkdir(parents=True)
    (store / f"dvc-{digest}").mkdir(parents=True)
    (store / "hop").symlink_to(outside)
    (store / "dvc").symlink_to(f"hop/../dvc-{digest}")
    check(python_version.linked(store / "dvc", "dvc") is None, "a hop through a link is refused")
    (store / "dvc").unlink()
    (store / "dvc").symlink_to(f"dvc-{digest}")
    check(python_version.linked(store / "dvc", "dvc") == store / f"dvc-{digest}", "the plain form is accepted")
    (tmp_path / ".venvs").mkdir()
    (tmp_path / ".venvs" / f"py313-{digest}").mkdir()
    (tmp_path / ".venv").symlink_to(f".venvs/py313-{digest}")
    check(python_version.linked(tmp_path / ".venv", f"py{MINOR.replace('.', '')}") == tmp_path / ".venvs" / f"py313-{digest}", "the .venvs form is accepted")


def test_a_builder_spelled_in_another_case_is_the_same_folder(tmp_path: Path) -> None:
    """Register M3, first reproduction: on a case-insensitive volume ``.VENVS`` is ``.venvs``. Both spellings are refused (and the first is, wherever the
    volume is case sensitive too, because the folder is named as written)."""
    root, _ = tool_root(tmp_path)
    (root / ".venvs/py313-aaaa").mkdir(parents=True)
    real = Path(sys.executable).resolve()
    (root / ".venvs/py313-aaaa/builder").symlink_to(real)
    if not (root / ".VENVS").exists():
        pytest.skip("this volume is case sensitive: the two spellings are two folders")
    check(python_version.reaches(root / ".VENVS/py313-aaaa/builder", [root / ".venvs"]), "the upper-case spelling reaches the folder")
    check(python_version.reaches(root / ".venvs/py313-aaaa/builder", [root / ".VENVS"]), "and so does the lower-case one against the other spelling")


def test_contained_refuses_a_cache_entry_that_is_a_link_leaving_the_checkout(tmp_path: Path) -> None:
    """Register M2, second reproduction: the worktree's ``.pre_commit_cache`` is a real folder but its ``db.db`` is a link into the owner's store."""
    root = tmp_path / "wt"
    owner = tmp_path / "owner_tools"
    (root / ".pre_commit_cache").mkdir(parents=True)
    owner.mkdir()
    (owner / "db.db").write_text("owner data")
    (root / ".pre_commit_cache/db.db").symlink_to(owner / "db.db")
    check(not python_version.contained(root / ".pre_commit_cache", root), "an entry that leaves the checkout refuses the folder")
    (root / ".pre_commit_cache/db.db").unlink()
    (root / ".pre_commit_cache/db.db").write_text("own data")
    (root / ".pre_commit_cache/repos").mkdir()
    (root / ".pre_commit_cache/own_link").symlink_to("repos")
    check(python_version.contained(root / ".pre_commit_cache", root), "a folder of its own entries, links inside it included, is accepted")
    check(not python_version.contained(root / "missing" / ".." / ".." / "x", root), "a name that leaves the checkout is refused")


# --- metadata the interpreter sees (M4) ---------------------------------------------------------------------------------------------------------------


def real_environment(tmp_path: Path) -> Path:
    environment = tmp_path / "env"
    run_command(sys.executable, ["-m", "venv", "--without-pip", str(environment)], timeout=120, check=True)
    return environment


def test_metadata_in_another_versions_site_packages_is_not_installed(tmp_path: Path) -> None:
    """Register M4: the lock line is satisfied only by metadata under ``lib/python<previous minor>``, which the interpreter of the environment cannot see."""
    environment = real_environment(tmp_path)
    lock = tmp_path / "requirements.txt"
    lock.write_text("fixture==1.0\n")
    other = environment / f"lib/python{PREVIOUS}/site-packages/fixture-1.0.dist-info"
    other.mkdir(parents=True)
    (other / "METADATA").write_text("Metadata-Version: 2.1\nName: fixture\nVersion: 1.0\n")
    found = python_version.distribution_problems(environment, [lock])
    check(any("fixture" in problem and "not installed" in problem for problem in found), f"{found}")
    own = environment / f"lib/python{MINOR}/site-packages/fixture-1.0.dist-info"
    own.mkdir()
    (own / "METADATA").write_text("Metadata-Version: 2.1\nName: fixture\nVersion: 1.0\n")
    check(python_version.distribution_problems(environment, [lock]) == [], "the same metadata where the interpreter looks is installed")


# --- strict markers (L1) ------------------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("marker", ["sys_platform != '", "sys_platform == 'darwin", 'sys_platform == "darwin', "sys_platform == '", "sys_platform == ''x"])
def test_a_marker_with_an_unterminated_text_is_refused_with_no_value(tmp_path: Path, marker: str) -> None:
    lock = tmp_path / "requirements.txt"
    lock.write_text(f"fixture==1.0 ; {marker}\n")
    code, text = helper(ROOT, "--installed", str(tmp_path / "missing_env"), str(lock))
    check(code != 0 and "does not read" in text, f"{code} {text}")
    check("darwin" not in text.split("does not read")[1] and "fixture==" not in text, f"no value is repeated: {text}")


def test_a_well_formed_marker_is_still_read() -> None:
    check(python_version.marker_holds("sys_platform != 'nowhere' and (os_name == \"posix\" or os_name == 'nt')") in {True, False}, "closed forms stay")
    check(python_version.marker_holds("sys_platform != ''") is True, "an empty quoted text is well formed")


def test_the_report_contract_text_matches(tmp_path: Path) -> None:
    """Register L2 and L3: the module text names the report (not a removal) and check_tools says that ``.venv`` is a link."""
    check("removes only" not in (python_version.__doc__ or "") and "report" in (python_version.__doc__ or ""), "the module text describes the report")
    text = (ROOT / "scripts/quality/check_tools.py").read_text()
    check(
        "the main checkout holds real folders" not in text and "``.venv`` is a link to a folder in ``.venvs``" in text, "the check_tools description is current"
    )


# --- failing-first regressions from round 4 register (b949687) ------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("case", "fail_on", "interrupt_on"),
    [
        ("late-failure", "-m scripts.quality.pre_push install-shim", ""),
        ("late-sigint", "", "install_lint_tools"),
    ],
)
def test_late_failure_or_sigint_with_dependent_aliases_restores_both_public_links(tmp_path: Path, case: str, fail_on: str, interrupt_on: str) -> None:
    """Register b949687 finding 1: aliases through .venv and .tools/dvc must resolve against saved topology so both links restore."""
    checkout = installed(tmp_path)
    root = checkout.root
    old_host = os.readlink(root / ".venv")
    old_dvc = os.readlink(root / ".tools/dvc")
    (root / ".venv/old-only-dir").mkdir()
    (root / ".tools/dvc/old-only-dir").mkdir()
    (root / ".tools/host-compat").symlink_to("../.venv/old-only-dir")
    (root / ".tools/dvc-compat").symlink_to("dvc/old-only-dir")
    check((root / ".tools/host-compat").is_dir() and (root / ".tools/dvc-compat").is_dir(), "aliases resolve before upgrade")
    result = checkout.run(lock="lock B", fail_on=fail_on, interrupt_on=interrupt_on)
    check(result.returncode != 0, f"{case}: expected nonzero exit: {result.stdout} {result.stderr}")
    check(os.readlink(root / ".venv") == old_host, f"{case}: .venv restored: {os.readlink(root / '.venv')} != {old_host}")
    check(os.readlink(root / ".tools/dvc") == old_dvc, f"{case}: .tools/dvc restored: {os.readlink(root / '.tools/dvc')} != {old_dvc}")
    check((root / old_host / "old-only-dir").is_dir(), f"{case}: old host dir intact")
    check((root / ".tools" / old_dvc / "old-only-dir").is_dir(), f"{case}: old dvc dir intact")
    check((root / ".tools/host-compat").is_dir() and (root / ".tools/dvc-compat").is_dir(), f"{case}: aliases still resolve")
    check(not any(checkout.temporary.iterdir()), f"{case}: temp empty")


def test_report_ignores_internal_symlinks_counts_store_links_and_marks_unreadable_refs_uncertain(tmp_path: Path) -> None:
    """Register b949687 finding 3: native venv links do not self-reference, store links count as references, and unreadable hops report uncertain."""
    root = tmp_path / "report"
    (root / "config").mkdir(parents=True)
    (root / "pyproject.toml").write_text((ROOT / "pyproject.toml").read_text(encoding="utf-8"), encoding="utf-8")
    (root / "config/quality_tools.json").write_text((ROOT / "config/quality_tools.json").read_text(encoding="utf-8"), encoding="utf-8")
    store = root / ".venvs"
    store.mkdir()
    gen_a = f"py{MINOR.replace('.', '')}-a000000000000001"
    gen_b = f"py{MINOR.replace('.', '')}-b000000000000002"
    for name in (gen_a, gen_b):
        run_command(sys.executable, ["-B", "-m", "venv", "--without-pip", str(store / name)], cwd=root, timeout=60, check=True)
    (root / ".venv").symlink_to(f".venvs/{gen_b}")
    code, text = helper(root, "--report")
    check(code == 0, text)
    line_a = next((line for line in text.splitlines() if f"/{gen_a}:" in line), "")
    line_b = next((line for line in text.splitlines() if f"/{gen_b}:" in line), "")
    check("unreferenced" in line_a and "in use" in line_b, f"native inventory wrong: {text}")

    (root / ".venv").unlink()
    gen_c = f"py{MINOR.replace('.', '')}-c000000000000003"
    gen_d = f"py{MINOR.replace('.', '')}-d000000000000004"
    (store / gen_c).mkdir()
    (store / gen_d).mkdir()
    (root / ".venv").symlink_to(f".venvs/{gen_c}")
    (root / ".tools").symlink_to(f".venvs/{gen_d}")
    code, text = helper(root, "--report")
    check(code == 0, text)
    line_d = next((line for line in text.splitlines() if f"/{gen_d}:" in line), "")
    check("in use" in line_d, f"store link to {gen_d} must count as reference: {text}")

    if os.geteuid() != 0:
        perm_root = tmp_path / "report-perm"
        (perm_root / ".tools").mkdir(parents=True)
        (perm_root / "config").mkdir()
        gen_e = f"py{MINOR.replace('.', '')}-5555555555555555"
        (perm_root / ".venvs" / gen_e).mkdir(parents=True)
        (perm_root / "pyproject.toml").write_text((ROOT / "pyproject.toml").read_text(encoding="utf-8"), encoding="utf-8")
        (perm_root / "config/quality_tools.json").write_text((ROOT / "config/quality_tools.json").read_text(encoding="utf-8"), encoding="utf-8")
        blocked = tmp_path / "blocked-hop"
        blocked.mkdir()
        (blocked / "target").symlink_to(perm_root / ".venvs" / gen_e)
        (perm_root / ".tools/alias").symlink_to(blocked / "target")
        blocked.chmod(0)
        try:
            code, text = helper(perm_root, "--report")
        finally:
            blocked.chmod(0o755)
        check(code == 0 and "Traceback" not in text, f"report crashed on unreadable hop: {code} {text}")
        line_e = next((line for line in text.splitlines() if f"/{gen_e}:" in line), "")
        check("uncertain" in line_e and "unreferenced" not in line_e and str(blocked) in line_e, f"expected uncertain with path: {text}")


def test_contained_refuses_hardlinked_cache_file_and_owner_cache_inode(tmp_path: Path) -> None:
    """Register b949687 finding 4: contained refuses regular files in cache with st_nlink > 1 or matching owner cache inode."""
    owner = tmp_path / "owner"
    (owner / ".tools/pre_commit_cache").mkdir(parents=True)
    owner_db = owner / ".tools/pre_commit_cache/db.db"
    owner_db.write_text("owner row\n")
    wt = tmp_path / "wt"
    (wt / ".pre_commit_cache").mkdir(parents=True)
    (wt / ".git").write_text(f"gitdir: {owner}/.git/worktrees/wt\n")
    (wt / ".tools").symlink_to(owner / ".tools")
    os.link(owner_db, wt / ".pre_commit_cache/db.db")
    check(not python_version.contained(wt / ".pre_commit_cache", wt), "hard-linked db.db must be refused")
