"""E2E for the worktree setup command: every Git-ignored input of a new worktree is made or checked from the main checkout, and nothing is overwritten.

Run from the repository root: ``.venv/bin/python -m scripts.quality.run_worktree_setup_e2e``. Every case uses a throwaway Git repository with real
worktrees in a temporary folder, never the project repository. A stand-in ``terraform`` on the PATH checks its whole argument vector and its working
folder, records its arguments and makes the folders a real ``terraform init -backend=false`` would make from the lock file and the plugin folder, and a
stand-in file list replaces the dependency lock export (which needs ``uv``), so the cases run with no network. The cases cover links, tracked aliases of
a destination (found through the filesystem, so a case-insensitive volume such as APFS gets the refusals and a case-sensitive one does not), races,
interruptions and recovery. Results go to ``data/e2e/worktree_setup/<UTC>/report.json``.
"""

from __future__ import annotations

import base64
import errno
import fcntl
import hashlib
import io
import json
import os
import shutil
import stat
import struct
import sys
import tempfile
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager, redirect_stderr, redirect_stdout
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.lakehouse.dbt_package_archive import RECORD
from scripts.process import clear_git_environment, run_command
from scripts.quality import worktree_setup
from scripts.quality.run_worktree_checks_e2e import synthetic_archive

ROOT = Path(__file__).resolve().parents[2]
PIN_FILE = "services/orchestration/constraints-3.13.txt"
PINS = "apache-airflow==3.1.0\n"
STACKS = ("infra", "infra/iam", "infra/services", "infra/platform")
PACKAGE_ARCHIVE = "data/analytics/dbt/package_archive"
TREES = (PACKAGE_ARCHIVE, *(f"{stack}/.terraform" for stack in STACKS))
PROVIDER_FOLDER = "providers/registry.terraform.io/hashicorp/aws/6.66.0/linux_amd64"
PROVIDER_FILE = "terraform-provider-aws_v6.66.0_x5"
JOBS_PROVIDER = f"infra/jobs/.terraform/{PROVIDER_FOLDER}/{PROVIDER_FILE}"
BINARY = bytes(range(256)) * 1200 + b"\0tail"
GITIGNORE = ".env\n*.tfvars.json\n.terraform/\n/data/\n/.worktrees/\n/services/orchestration/constraints-3.13.txt\n"
INFO_EXCLUDE = "/.venv\n/.tools\n"
LOG_TO_PHYSICAL = 49  # F_LOG2PHYS of macOS: the place on the disk of a file's first block.


def package_files(stack: str) -> dict[str, bytes]:
    """The provider package that the main checkout's copy of the stack holds; each stack's differs, so a mixed-up copy shows."""
    return {PROVIDER_FILE: BINARY + stack.encode(), "LICENSE.txt": f"license of {stack}\n".encode()}


def package_h1(files: dict[str, bytes]) -> str:
    """Terraform's ``h1:`` hash of a package: SHA-256 over the sorted lines ``<sha256>  <name>``."""
    lines = "".join(f"{hashlib.sha256(files[name]).hexdigest()}  {name}\n" for name in sorted(files))
    return "h1:" + base64.b64encode(hashlib.sha256(lines.encode()).digest()).decode()


LOCK = (
    'provider "registry.terraform.io/hashicorp/aws" {\n  version     = "6.66.0"\n  constraints = "~> 6.0"\n  hashes = [\n'
    + "".join(f'    "{package_h1(package_files(stack))}",\n' for stack in ("infra", "infra/platform"))
    + '    "zh:156fe7164a3d26ef6b35734c43e99fb198df90575ed897d1182b8e930b8cd523",\n  ]\n}\n'
)
TERRAFORM = r"""#!/usr/bin/env python3
import json
import os
import re
import shutil
import sys
import time
from pathlib import Path

args = sys.argv[1:]
line = " ".join(args)
with open(os.environ["TERRAFORM_LOG"], "a") as log:
    log.write(line + "\n")
command = args[1] if len(args) > 1 else ""
expected = os.environ["TERRAFORM_EXPECTED_MODULES"] if command == "modules" else os.environ["TERRAFORM_EXPECTED"]
if line != expected:
    sys.stderr.write("unexpected terraform arguments: " + line + "\n")
    sys.exit(64)
if os.path.realpath(os.getcwd()) != os.environ["TERRAFORM_CWD"]:
    sys.stderr.write("unexpected working folder: " + os.getcwd() + "\n")
    sys.exit(65)
if os.environ.get("CHECKPOINT_DISABLE") != "1":
    sys.stderr.write("terraform called without CHECKPOINT_DISABLE=1, so it would make its update check over the network\n")
    sys.exit(66)
mode = os.environ.get("TERRAFORM_FAIL", "")
os.chdir(args[0].removeprefix("-chdir="))


def declared():
    given = os.environ.get("TERRAFORM_DECLARED", "")
    if given:
        return dict(item.split("=", 1) for item in given.split())
    found, name = {}, None
    for path in sorted(Path(".").glob("*.tf")):
        for text in path.read_text().splitlines():
            module = re.match(r'module "([^"]+)"', text)
            source = re.match(r' *source *= *"([^"]*)"', text)
            if module:
                name = module.group(1)
            elif source and name:
                found[name] = source.group(1)
                name = None
    return found


manifest_path = Path(".terraform/modules/modules.json")
if command == "modules":
    if mode == "modules_hang":
        time.sleep(60)
    if mode == "modules":
        sys.stderr.write("Error: terraform modules failed\n")
        sys.exit(1)
    try:
        listed = {item["Key"]: item for item in json.loads(manifest_path.read_text()).get("Modules", [])}
    except (OSError, ValueError):
        listed = {}
    for key, source in declared().items():
        if key not in listed:
            sys.stderr.write("Error: Module not installed: " + key + "\n")
            sys.exit(1)
        if listed[key].get("Source") != source:
            sys.stderr.write("Error: Module source has changed: " + key + "\n")
            sys.exit(1)
    shown = [{"key": key, "source": item.get("Source"), "version": ""} for key, item in listed.items() if key]
    sys.stdout.write(json.dumps({"format_version": "1.0", "modules": shown}) + "\n")
    sys.exit(0)

if mode == "before":
    sys.stderr.write("Error: the provider cannot be installed\n")
    sys.exit(1)
modules = [{"Key": "", "Source": "", "Dir": "."}] + [{"Key": key, "Source": source, "Dir": "../services/tests/flow"} for key, source in declared().items()]
os.makedirs(".terraform/modules", exist_ok=True)
os.makedirs(".terraform/providers", exist_ok=True)
text = os.environ.get("TERRAFORM_MANIFEST") or json.dumps({"Modules": modules})
with open(manifest_path, "w") as handle:
    handle.write(text + "\n")
if mode == "after_modules":
    sys.stderr.write("Error: provider installation failed\n")
    sys.exit(1)
lock = Path(".terraform.lock.hcl").read_text()
found = re.search(r'version\s*=\s*"([^"]+)"', lock)
plugin = args[4].removeprefix("-plugin-dir=")
if found:
    base = Path(plugin) / "registry.terraform.io/hashicorp/aws" / found.group(1)
    for platform in sorted(base.iterdir()) if base.is_dir() else []:
        target = Path(".terraform/providers/registry.terraform.io/hashicorp/aws") / found.group(1) / platform.name
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.is_symlink():
            target.unlink()
        elif target.exists():
            shutil.rmtree(target)
        target.symlink_to(platform)
"""

RECORDER = r"""#!/bin/sh
printf '%s\n' "$*" >> "$TERRAFORM_LOG"
if [ "$CHECKPOINT_DISABLE" != "1" ]; then
    echo "terraform called without CHECKPOINT_DISABLE=1, so it would make its update check over the network" >&2
    exit 66
fi
exec "$REAL_TERRAFORM" "$@"
"""
REAL_TERRAFORM = shutil.which("terraform")

Case = Callable[["Scene"], list[str]]


class Skipped(Exception):
    """A case that cannot run here; the report names it as skipped, never as passed."""


class Interrupted(BaseException):
    """A stand-in for a kill or an interrupt that no handler of the command may swallow."""


def git(folder: Path, *arguments: str) -> str:
    return run_command("git", ["-C", str(folder), *arguments], timeout=120, check=True).stdout.strip()


def write(path: Path, text: str | bytes, mode: int = 0o644) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(text.encode() if isinstance(text, str) else text)
    path.chmod(mode)


def fs_equates(folder: Path, first: str, second: str) -> bool:
    """True when the filesystem of the folder treats the two names as one entry (case or normalisation insensitive volume)."""
    folder.mkdir(parents=True, exist_ok=True)
    probe = folder / first
    probe.write_text("probe")
    try:
        return (folder / second).exists() and (folder / second).samefile(probe)
    finally:
        probe.unlink()


class Scene:
    """A throwaway repository with the ignored inputs of a main checkout and one fresh worktree under ``.worktrees``."""

    def __init__(self, top: Path, *, ignore: str = GITIGNORE) -> None:
        self.top = top
        self.main = top / "main"
        self.main.mkdir()
        git(self.main, "init", "--quiet", "-b", "main")
        git(self.main, "config", "user.email", "case@example.invalid")
        git(self.main, "config", "user.name", "case")
        write(self.main / ".gitignore", ignore)
        write(self.main / "README.md", "tracked\n")
        for stack in ("infra", "infra/jobs"):
            write(self.main / stack / ".terraform.lock.hcl", LOCK)
        write(self.main / "infra/jobs/main.tf", 'module "flow" {\n  source = "../services/tests/flow"\n}\n')
        write(self.main / "infra/services/tests/flow/main.tf", "# flow\n")
        synthetic_archive(self.main, {"dbt_utils": {"macros/binary.bin": BINARY}})
        git(self.main, "add", ".gitignore", "README.md", "infra", "config", "dbt")
        git(self.main, "commit", "--quiet", "-m", "chore: start")
        with (self.main / ".git/info/exclude").open("a") as handle:
            handle.write(INFO_EXCLUDE)
        for name in (".venv", ".tools"):
            write(self.main / name / "marker.txt", f"{name}\n")
        self.archive = str(json.loads((self.main / RECORD).read_text())["archive"]["path"])
        (self.main / self.archive).chmod(0o755)
        for stack in STACKS:
            write(self.main / stack / ".terraform/terraform.tfstate", "backend marker that holds state\n")
        for stack in ("infra", "infra/platform"):
            for name, data in package_files(stack).items():
                write(self.main / stack / ".terraform" / PROVIDER_FOLDER / name, data, 0o755 if name == PROVIDER_FILE else 0o644)
        for stack in ("infra/iam", "infra/services"):
            link = self.main / stack / ".terraform" / PROVIDER_FOLDER
            link.parent.mkdir(parents=True)
            link.symlink_to(self.main / "infra/.terraform" / PROVIDER_FOLDER)
        write(self.main / ".env", "AWS_REGION=us-fake-1\n")
        write(self.main / "infra/deployment.auto.tfvars.json", '{"environment": "fake"}\n', 0o600)
        self.worktree = self.main / ".worktrees" / "feat-case"
        git(self.main, "worktree", "add", "--quiet", "-b", "feat/case", str(self.worktree))
        self.victim = top / "victim"
        self.victim.mkdir()
        self.bin = top / "bin"
        self.log = top / "terraform.log"
        self.bin.mkdir()
        write(self.bin / "terraform", TERRAFORM, 0o755)
        self.generated = {PIN_FILE: PINS}

    def scratch(self) -> Path:
        """The command's private folder inside the worktree's Git directory."""
        return Path(git(self.worktree, "rev-parse", "--absolute-git-dir")) / "worktree_setup"

    def track_in_index(self, path: str, text: str = "tracked elsewhere\n") -> None:
        """Add an index entry with no file on disk, the way a tracked path of another spelling or an unchecked-out path exists."""
        blob = self.top / "blob.txt"
        blob.write_text(text)
        digest = git(self.worktree, "hash-object", "-w", str(blob))
        git(self.worktree, "update-index", "--add", "--replace", "--cacheinfo", f"100644,{digest},{path}")

    def run(
        self,
        *extra: str,
        path: Path | None = None,
        terraform_mode: str = "",
        around: Any = None,
        interrupted_ok: bool = False,
        expected: str | None = None,
        manifest: str = "",
        declared: str = "",
        env: dict[str, str] | None = None,
    ) -> tuple[int, str]:
        """Run the command on the worktree (or ``path``); returns its exit code (-1 after a simulated interruption) and everything it printed."""
        worktree = (path or self.worktree).resolve()
        environment = {
            "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            "TERRAFORM_LOG": str(self.log),
            "TERRAFORM_FAIL": terraform_mode,
            "TERRAFORM_CWD": str(worktree),
            "TERRAFORM_EXPECTED": expected or self.vector(worktree),
            "TERRAFORM_MANIFEST": manifest,
            "TERRAFORM_DECLARED": declared,
            "TERRAFORM_EXPECTED_MODULES": f"-chdir={worktree}/infra/jobs modules -json",
            "CHECKPOINT_DISABLE": "",
            **(env or {}),
        }
        printed = io.StringIO()
        generated = mock.patch.object(worktree_setup, "generated_files", lambda root: self.generated)
        with ExitStack() as stack:
            stack.enter_context(mock.patch.dict(os.environ, environment))
            stack.enter_context(generated)
            stack.enter_context(redirect_stdout(printed))
            stack.enter_context(redirect_stderr(printed))
            if around is not None:
                stack.enter_context(around)
            try:
                code = worktree_setup.main([str(path or self.worktree), *extra])
            except Interrupted:
                if not interrupted_ok:
                    raise
                code = -1
        return code, printed.getvalue()

    def vector(self, worktree: Path | None = None) -> str:
        """The full argument vector a correct jobs init passes to terraform."""
        worktree = (worktree or self.worktree).resolve()
        return f"-chdir={worktree}/infra/jobs init -backend=false -input=false -plugin-dir={worktree}/infra/.terraform/providers"

    def terraform_commands(self) -> list[str]:
        """Every terraform call of the runs so far, init and modules alike."""
        return self.log.read_text().splitlines() if self.log.exists() else []

    def terraform_calls(self) -> list[str]:
        """The init calls only."""
        return [line for line in self.terraform_commands() if " init " in f" {line} "]


def expect(problems: list[str], condition: bool, text: str) -> None:
    if not condition:
        problems.append(text)


def snapshot(folder: Path) -> dict[str, tuple[Any, float]]:
    """Every file and link below the folder with its bytes or target and its modification time."""
    found: dict[str, tuple[Any, float]] = {}
    for path in sorted(folder.rglob("*")):
        key = path.relative_to(folder).as_posix()
        if ".git" in path.relative_to(folder).parts[:1] or key.startswith(".worktrees"):
            continue
        if path.is_symlink():
            found[key] = (f"-> {os.readlink(path)}", 0.0)
        elif path.is_file():
            found[key] = (path.read_bytes(), path.stat().st_mtime_ns)
    return found


def files_below(folder: Path) -> list[str]:
    return sorted(path.relative_to(folder).as_posix() for path in folder.rglob("*") if path.is_file() or path.is_symlink()) if folder.is_dir() else []


@contextmanager
def before_publish(action: Callable[[str], None]) -> Iterator[dict[str, int]]:
    """Run ``action(name)`` just before each publication of a file by the command (its ``os.link`` call); the real call still runs afterwards."""
    real = os.link
    seen = {"calls": 0}

    def wrapper(source: Any, destination: Any, *args: Any, **kwargs: Any) -> None:
        seen["calls"] += 1
        action(str(destination))
        real(source, destination, *args, **kwargs)

    with mock.patch.object(os, "link", wrapper):
        yield seen


def fresh_setup(scene: Scene) -> list[str]:
    problems: list[str] = []
    code, output = scene.run()
    wt = scene.worktree
    expect(problems, code == 0, f"exit {code}: {output}")
    for name in (".venv", ".tools"):
        expect(
            problems, (wt / name).is_symlink() and (wt / name).resolve() == (scene.main / name).resolve(), f"{name} is not a link to the main checkout's folder"
        )
    for tree in TREES:
        for path in sorted((scene.main / tree).rglob("*")):
            relative = path.relative_to(scene.main)
            target = wt / relative
            if path.suffix == ".tfstate" or path.is_dir() and not path.is_symlink():
                continue
            if path.is_symlink():
                expected = str(wt / Path(os.readlink(path)).relative_to(scene.main))
                expect(problems, target.is_symlink() and os.readlink(target) == expected, f"{relative} is not a link to the worktree's own copy ({expected})")
                expect(problems, target.is_dir(), f"{relative} is a dangling link")
            else:
                same_bytes = target.is_file() and not target.is_symlink() and target.read_bytes() == path.read_bytes()
                expect(problems, same_bytes, f"{relative} differs from the main checkout's file or is missing")
                expect(problems, target.is_file() and stat.S_IMODE(target.stat().st_mode) == stat.S_IMODE(path.stat().st_mode), f"{relative} lost its mode")
    for stack in STACKS:
        expect(problems, not list((wt / stack / ".terraform").rglob("*.tfstate*")), f"{stack}/.terraform holds a state file")
    expect(problems, (wt / ".env").read_bytes() == (scene.main / ".env").read_bytes(), ".env was not copied byte for byte")
    expect(problems, stat.S_IMODE((wt / ".env").stat().st_mode) == 0o600, ".env is not mode 0600")
    expect(problems, (wt / "infra/deployment.auto.tfvars.json").read_bytes() == (scene.main / "infra/deployment.auto.tfvars.json").read_bytes(), "tfvars bytes")
    expect(problems, stat.S_IMODE((wt / "infra/deployment.auto.tfvars.json").stat().st_mode) == 0o600, "the tfvars file is not mode 0600")
    expect(problems, (wt / PIN_FILE).read_bytes() == PINS.encode(), "the pin file was not generated byte for byte")
    calls = scene.terraform_calls()
    expect(problems, calls == [scene.vector()], f"terraform calls: {calls}")
    provider = wt / JOBS_PROVIDER
    expect(
        problems,
        provider.is_file() and provider.read_bytes() == (scene.main / "infra/.terraform" / PROVIDER_FOLDER / PROVIDER_FILE).read_bytes(),
        "jobs provider",
    )
    expect(problems, (wt / "infra/jobs/.terraform/modules/modules.json").is_file(), "the jobs stack was not initialised")
    expect(problems, git(wt, "status", "--porcelain") == "", "the setup left a change Git can see")
    expect(problems, not list(scene.scratch().rglob("*.part")), "a staging file was left behind")
    for item in (".venv", ".tools", PIN_FILE, "infra/jobs", ".env"):
        expect(problems, item in output, f"the output does not name {item}")
    return problems


def second_run_changes_nothing(scene: Scene) -> list[str]:
    problems: list[str] = []
    first, output = scene.run()
    before = snapshot(scene.worktree)
    code, output = scene.run()
    expect(problems, first == 0 and code == 0, f"exit {first} then {code}: {output}")
    expect(problems, snapshot(scene.worktree) == before, "a file changed or was added on the second run")
    expect(problems, len(scene.terraform_calls()) == 1, "terraform ran again")
    expect(problems, "created" not in output and "copied" not in output, f"the second run reports a change: {output}")
    return problems


def differing_file_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.run()
    target = scene.worktree / scene.archive
    target.write_text("edited\n")
    code, output = scene.run()
    expect(problems, code == 1, f"exit {code}")
    expect(problems, scene.archive in output and "differs" in output, f"the file is not named: {output}")
    expect(problems, target.read_text() == "edited\n", "the differing file was overwritten")
    return problems


def archive_other_than_the_record_named(scene: Scene) -> list[str]:
    problems: list[str] = []
    archive = scene.main / scene.archive
    for label, change in (("an edited archive", lambda: archive.write_text("edited\n")), ("a missing archive", archive.unlink)):
        change()
        shutil.rmtree(scene.worktree / "data", ignore_errors=True)
        code, output = scene.run()
        expect(problems, code == 1 and "the dbt package archive does not verify" in output, f"{label}: exit {code}: {output}")
        expect(problems, f"dbt_package_archive fetch in {scene.worktree.resolve()}" in output, f"{label}: the repair is not named: {output}")
    return problems


def missing_source_named(scene: Scene) -> list[str]:
    problems: list[str] = []
    shutil.rmtree(scene.main / PACKAGE_ARCHIVE)
    code, output = scene.run()
    expect(problems, code == 1, f"exit {code}")
    expect(problems, PACKAGE_ARCHIVE in output and "main checkout" in output, f"the missing item is not named: {output}")
    expect(problems, (scene.worktree / PIN_FILE).is_file() and (scene.worktree / ".env").is_file(), "the other items were not done")
    return problems


def empty_folder_filled(scene: Scene) -> list[str]:
    problems: list[str] = []
    (scene.worktree / PACKAGE_ARCHIVE).mkdir(parents=True)
    code, output = scene.run()
    expect(problems, code == 0, f"exit {code}: {output}")
    expect(problems, (scene.worktree / scene.archive).is_file(), "the empty folder was not filled")
    return problems


def differing_env_kept(scene: Scene) -> list[str]:
    problems: list[str] = []
    write(scene.worktree / ".env", "AWS_REGION=us-other-1\n", 0o600)
    code, output = scene.run()
    expect(problems, code == 0, f"exit {code}: {output}")
    expect(problems, (scene.worktree / ".env").read_text() == "AWS_REGION=us-other-1\n", "the worktree's own .env was overwritten")
    expect(problems, ".env" in output and "kept" in output, f"the kept file is not reported: {output}")
    return problems


def link_to_another_folder_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    (scene.worktree / ".venv").symlink_to(scene.victim)
    code, output = scene.run()
    expect(problems, code == 1 and ".venv" in output, f"exit {code}: {output}")
    expect(problems, (scene.worktree / ".venv").resolve() == scene.victim.resolve(), "the link was replaced")
    return problems


def stale_pin_file_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    write(scene.worktree / PIN_FILE, "apache-airflow==2.0.0\n")
    code, output = scene.run()
    expect(problems, code == 1 and PIN_FILE in output and "differs" in output, f"exit {code}: {output}")
    expect(problems, (scene.worktree / PIN_FILE).read_text() == "apache-airflow==2.0.0\n", "the differing pin file was overwritten")
    return problems


def not_a_worktree_of_the_folder_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    before = snapshot(scene.main)
    elsewhere = scene.main.parent / "other_worktree"
    git(scene.main, "worktree", "add", "--quiet", "-b", "feat/other", str(elsewhere))
    for label, path in (("the main checkout", scene.main), ("a worktree outside .worktrees", elsewhere), ("a folder that is no worktree", scene.main / "data")):
        code, output = scene.run(path=path)
        expect(problems, code == 2 and "worktree" in output, f"{label}: exit {code}: {output}")
    expect(problems, snapshot(scene.main) == before, "a refused run changed the main checkout")
    expect(problems, not snapshot(elsewhere).keys() - {".git"} - set(git(elsewhere, "ls-files").splitlines()), "a refused run wrote into the other worktree")
    return problems


def terraform_failure_named(scene: Scene) -> list[str]:
    problems: list[str] = []
    code, output = scene.run(terraform_mode="before")
    expect(problems, code == 1 and "infra/jobs" in output and "provider cannot be installed" in output, f"exit {code}: {output}")
    expect(problems, (scene.worktree / PIN_FILE).is_file(), "the other items were not done")
    return problems


def destination_not_ignored_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    code, output = scene.run()
    expect(problems, code == 1 and "infra/deployment.auto.tfvars.json" in output and "not ignored" in output, f"exit {code}: {output}")
    expect(problems, not (scene.worktree / "infra/deployment.auto.tfvars.json").exists(), "a file was copied to a path Git does not ignore")
    return problems


def nested_link_in_a_copy_tree_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    link = (scene.worktree / scene.archive).parent
    link.parent.mkdir(parents=True)
    link.symlink_to(scene.victim)
    code, output = scene.run()
    expect(problems, code == 1 and f"{PACKAGE_ARCHIVE}/{link.name}" in output, f"exit {code}: {output}")
    expect(problems, files_below(scene.victim) == [], f"a write went through the link: {files_below(scene.victim)}")
    expect(problems, link.is_symlink() and link.resolve() == scene.victim.resolve(), "the link was replaced")
    expect(problems, (scene.worktree / PIN_FILE).is_file() and (scene.worktree / ".env").is_file(), "the other items were not done")
    return problems


def dangling_generated_link_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    outside = scene.victim / "pins.txt"
    (scene.worktree / PIN_FILE).parent.mkdir(parents=True)
    (scene.worktree / PIN_FILE).symlink_to(outside)
    code, output = scene.run()
    expect(problems, code == 1 and PIN_FILE in output and "link" in output, f"exit {code}: {output}")
    expect(problems, not outside.exists(), "the generated file was written through a dangling link")
    expect(problems, (scene.worktree / PIN_FILE).is_symlink(), "the link was replaced")
    return problems


def dangling_env_link_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    outside = scene.victim / "env_target"
    (scene.worktree / ".env").symlink_to(outside)
    code, output = scene.run()
    expect(problems, code == 1 and ".env" in output and "link" in output, f"exit {code}: {output}")
    expect(problems, not outside.exists(), ".env was written through a dangling link")
    return problems


def link_in_a_destination_parent_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    (scene.worktree / "infra/iam").symlink_to(scene.victim)
    shutil.rmtree(scene.main / "infra/iam/.terraform")
    write(scene.main / "infra/iam/.terraform/modules/x.bin", "x\n")
    code, output = scene.run()
    expect(problems, code == 1 and "infra/iam" in output, f"exit {code}: {output}")
    expect(problems, files_below(scene.victim) == [], f"a write went through the link: {files_below(scene.victim)}")
    expect(problems, (scene.worktree / "infra/platform/.terraform").is_dir(), "the other items were not done")
    return problems


def swap_during_the_run_cannot_redirect(scene: Scene) -> list[str]:
    problems: list[str] = []
    folder = scene.worktree / PACKAGE_ARCHIVE

    def swap(name: str) -> None:
        if folder.is_symlink() or not folder.is_dir():
            return
        folder.rename(folder.with_name("package_archive_moved"))
        folder.symlink_to(scene.victim)

    code, output = scene.run(around=before_publish(swap))
    expect(problems, files_below(scene.victim) == [], f"a write went through the swapped folder: {files_below(scene.victim)} (exit {code}: {output})")
    expect(problems, folder.is_symlink(), "the swap did not happen, so the case proved nothing")
    again, output = scene.run()
    expect(problems, again == 1 and PACKAGE_ARCHIVE in output, f"the next run did not refuse the link: exit {again}: {output}")
    expect(problems, files_below(scene.victim) == [], "the next run wrote through the link")
    return problems


def file_created_before_publish_not_replaced(scene: Scene) -> list[str]:
    problems: list[str] = []

    def rival(name: str) -> None:
        if name == ".env" and not (scene.worktree / ".env").exists():
            write(scene.worktree / ".env", "AWS_REGION=owner-wrote-this\n", 0o600)

    code, output = scene.run(around=before_publish(rival))
    expect(problems, (scene.worktree / ".env").read_text() == "AWS_REGION=owner-wrote-this\n", f".env was replaced (exit {code}: {output})")
    expect(problems, code == 1 and ".env" in output, f"the lost race is not reported: exit {code}: {output}")
    expect(problems, not list(scene.scratch().rglob("*.part")), "a staging file was left behind")
    return problems


def tracked_alias_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    probe = scene.top / "fs_probe"
    for index_name, destination in ((".toolſ", ".tools"), (".TOOLS", ".tools"), (".ENV", ".env")):
        aliased = fs_equates(probe, destination, index_name)
        shutil.rmtree(scene.worktree)
        git(scene.main, "worktree", "prune")
        git(scene.main, "worktree", "add", "--quiet", "-f", "-B", "feat/case", str(scene.worktree))
        scene.track_in_index(index_name)
        before = (scene.worktree / destination).exists() or (scene.worktree / destination).is_symlink()
        code, output = scene.run()
        made = (scene.worktree / destination).exists() or (scene.worktree / destination).is_symlink()
        label = f"{index_name} against {destination} (aliased on this volume: {aliased})"
        expect(problems, not before, f"{label}: the fixture already had the destination")
        if aliased:
            expect(problems, not made, f"{label}: {destination} was created through the alias of a tracked path")
            expect(problems, code == 1 and index_name in output and "tracked" in output, f"{label}: exit {code}: {output}")
        else:
            expect(problems, made and code == 0, f"{label}: a different name blocked the setup: exit {code}: {output}")
    return problems


def tracked_descendants_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    probe = scene.top / "fs_probe"
    tracked = (
        (scene.archive, PACKAGE_ARCHIVE, True),
        (scene.archive.replace("data/analytics", "Data/Analytics"), PACKAGE_ARCHIVE, fs_equates(probe, "data", "Data")),
        (".tools/inner.txt", ".tools", True),
        ("infra", "infra/.terraform", True),
    )
    for index_name, destination, blocked in tracked:
        shutil.rmtree(scene.worktree)
        git(scene.main, "worktree", "prune")
        git(scene.main, "worktree", "add", "--quiet", "-f", "-B", "feat/case", str(scene.worktree))
        scene.track_in_index(index_name, "bytes that the main checkout does not have\n")
        index_before = git(scene.worktree, "ls-files", "-s")
        code, output = scene.run()
        made = (scene.worktree / destination).exists() or (scene.worktree / destination).is_symlink()
        label = f"tracked {index_name} against {destination}"
        if blocked:
            expect(problems, not made, f"{label}: the destination was written")
            expect(problems, code == 1 and "tracked" in output, f"{label}: exit {code}: {output}")
        else:
            expect(problems, made, f"{label}: a different name blocked the copy: {output}")
        expect(problems, git(scene.worktree, "ls-files", "-s") == index_before, f"{label}: the index changed")
    return problems


def tracked_other_names_do_not_block(scene: Scene) -> list[str]:
    problems: list[str] = []
    for name in (".toolz", ".tools_extra/x.txt", f"{PACKAGE_ARCHIVE}_extra/x.txt", ".env_template"):
        scene.track_in_index(name)
    code, output = scene.run()
    expect(problems, code == 0, f"exit {code}: {output}")
    expect(problems, (scene.worktree / ".tools").is_symlink() and (scene.worktree / PACKAGE_ARCHIVE).is_dir(), "a different name blocked a write")
    return problems


def failed_init_is_retried(scene: Scene) -> list[str]:
    problems: list[str] = []
    first, output = scene.run(terraform_mode="after_modules")
    expect(problems, first == 1 and "infra/jobs" in output, f"the failed init is not reported: exit {first}: {output}")
    second, output = scene.run()
    expect(problems, second == 0, f"the retry did not finish: exit {second}: {output}")
    expect(problems, len(scene.terraform_calls()) == 2, f"the retry did not run terraform init again: {scene.terraform_calls()}")
    expect(problems, (scene.worktree / JOBS_PROVIDER).is_file(), "the provider is missing after the retry")
    third, output = scene.run()
    expect(problems, third == 0 and len(scene.terraform_calls()) == 2 and "verified infra/jobs" in output, f"a complete cache was not accepted: {output}")
    return problems


def incomplete_provider_reinitialised(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.run()
    platform = (scene.worktree / JOBS_PROVIDER).parent
    expect(problems, platform.is_symlink(), "the stand-in did not link the provider folder the way terraform does")

    def empty_copy() -> None:
        platform.unlink()
        platform.mkdir()
        (platform / PROVIDER_FILE).write_bytes(b"")

    for label, damage in (("an empty provider file", empty_copy), ("a missing provider folder", lambda: platform.unlink())):
        damage()
        code, output = scene.run()
        provider = scene.worktree / JOBS_PROVIDER
        expect(problems, code == 0 and provider.is_file() and provider.stat().st_size > 0, f"{label}: exit {code}: {output}")
    expect(problems, len(scene.terraform_calls()) == 3, f"terraform calls: {scene.terraform_calls()}")
    return problems


def empty_env_without_marker_not_ready(scene: Scene) -> list[str]:
    problems: list[str] = []
    write(scene.worktree / ".env", "", 0o600)
    code, output = scene.run()
    expect(problems, code == 1 and ".env" in output and "incomplete" in output, f"exit {code}: {output}")
    expect(problems, (scene.worktree / ".env").read_bytes() == b"", "the empty .env was overwritten")
    expect(problems, not output.strip().endswith(": ready"), f"an empty .env was called ready: {output}")
    return problems


def truncated_env_without_marker_not_ready(scene: Scene) -> list[str]:
    problems: list[str] = []
    write(scene.worktree / ".env", "AWS_REG", 0o600)
    code, output = scene.run()
    expect(problems, code == 1 and "incomplete" in output, f"exit {code}: {output}")
    expect(problems, (scene.worktree / ".env").read_text() == "AWS_REG", "the truncated .env was overwritten")
    return problems


def owner_changes_after_setup_are_kept(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.run()
    for text in ("", "AWS_REGION=us-fake-1\nEXTRA=1\n", "AWS_REGION=us-fake-1\n"):
        (scene.worktree / ".env").write_text(text)
        code, output = scene.run()
        expect(problems, code == 0 and (scene.worktree / ".env").read_text() == text, f"{text!r}: exit {code}: {output}")
    return problems


def interrupted_publish_leaves_nothing_partial(scene: Scene) -> list[str]:
    problems: list[str] = []
    fired = {"count": 0}

    def interrupt(name: str) -> None:
        fired["count"] += 1
        if fired["count"] == 3:
            raise Interrupted

    code, output = scene.run(around=before_publish(interrupt), interrupted_ok=True)
    expect(problems, code == -1 and fired["count"] == 3, f"the interruption did not fire: exit {code}: {output}")
    for path in sorted(scene.worktree.rglob("*")):
        relative = path.relative_to(scene.worktree)
        if relative.parts[0] in (".git", ".venv", ".tools") or path.is_symlink() or not path.is_file() or (scene.main / relative).suffix == ".tfstate":
            continue
        source = scene.main / relative
        expect(problems, not source.is_file() or path.read_bytes() == source.read_bytes(), f"a partial file stayed at {relative}")
    code, output = scene.run()
    expect(problems, code == 0, f"the retry did not finish: exit {code}: {output}")
    expect(problems, (scene.worktree / ".env").read_bytes() == (scene.main / ".env").read_bytes(), ".env after the retry")
    expect(problems, not list(scene.scratch().rglob("*.part")), "a staging file was left behind")
    return problems


def crash_before_marker_adopted(scene: Scene) -> list[str]:
    problems: list[str] = []

    def crash(*args: Any, **kwargs: Any) -> None:
        raise Interrupted

    code, output = scene.run(around=mock.patch.object(worktree_setup, "write_marker", crash), interrupted_ok=True)
    expect(problems, code == -1, f"the crash did not fire: exit {code}: {output}")
    expect(problems, (scene.worktree / ".env").read_bytes() == (scene.main / ".env").read_bytes(), ".env was not complete when the marker failed")
    code, output = scene.run()
    expect(problems, code == 0 and "created .env" not in output and "verified .env" in output, f"exit {code}: {output}")
    expect(problems, (scene.worktree / ".env").read_bytes() == (scene.main / ".env").read_bytes(), ".env changed on the retry")
    expect(problems, (scene.scratch() / "published.json").is_file(), "the marker was not written by the retry")
    return problems


def leftover_staging_removed(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.run()
    stage = scene.scratch() / "stage"
    write(stage / "deadbeef.part", "half a file")
    code, output = scene.run()
    expect(problems, code == 0, f"exit {code}: {output}")
    expect(problems, not list(scene.scratch().rglob("*.part")), "the leftover staging file stayed")
    return problems


def source_link_outside_main_not_copied(scene: Scene) -> list[str]:
    problems: list[str] = []
    link = scene.main / "infra/platform/.terraform/providers/outside"
    link.symlink_to(scene.victim)
    code, output = scene.run()
    expect(problems, code == 1 and "infra/platform/.terraform/providers/outside" in output, f"exit {code}: {output}")
    expect(
        problems, not (scene.worktree / "infra/platform/.terraform/providers/outside").is_symlink(), "a link to a folder outside the main checkout was copied"
    )
    expect(problems, files_below(scene.victim) == [], "something was written through the link")
    return problems


def pipe_in_place_of_a_file_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    os.mkfifo(scene.worktree / ".env")
    archive = scene.worktree / scene.archive
    archive.parent.mkdir(parents=True)
    os.mkfifo(archive)
    code, output = scene.run()
    expect(problems, code == 1 and ".env" in output and scene.archive in output, f"exit {code}: {output}")
    expect(
        problems,
        stat.S_ISFIFO((scene.worktree / ".env").lstat().st_mode) and stat.S_ISFIFO(archive.lstat().st_mode),
        "a pipe was replaced",
    )
    return problems


def tracked_path_below_the_jobs_cache_blocks_init(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.track_in_index("infra/jobs/.terraform/modules/modules.json", "{}\n")
    code, output = scene.run()
    expect(problems, code == 1 and "infra/jobs/.terraform" in output and "tracked" in output, f"exit {code}: {output}")
    expect(
        problems, scene.terraform_commands() == [] and not (scene.worktree / "infra/jobs/.terraform").exists(), "terraform ran or wrote below a tracked path"
    )
    return problems


def link_leaving_the_jobs_cache_blocks_the_init(scene: Scene) -> list[str]:
    problems: list[str] = []
    cache = scene.worktree / "infra/jobs/.terraform"
    cache.mkdir(parents=True)
    (cache / "providers").symlink_to(scene.victim)
    code, output = scene.run()
    expect(problems, code == 1 and "infra/jobs" in output and "providers" in output and "link" in output, f"exit {code}: {output}")
    expect(problems, scene.terraform_commands() == [] and files_below(scene.victim) == [], "terraform ran or wrote through the link")
    return problems


def marker_file_with_wrong_shapes_is_ignored(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.run()
    marker = scene.scratch() / "published.json"
    for text in ('{"files": {".env": "text"}}', '["list"]', "not json"):
        marker.write_text(text)
        (scene.worktree / ".env").write_text("AWS_REGION=owner\n")
        code, output = scene.run()
        expect(problems, code == 0 and (scene.worktree / ".env").read_text() == "AWS_REGION=owner\n", f"{text!r}: exit {code}: {output}")
    return problems


def write_error_is_named_and_leaves_nothing_partial(scene: Scene) -> list[str]:
    problems: list[str] = []

    def full_disk(descriptor: int) -> None:
        raise OSError(errno.ENOSPC, "No space left on device")

    with mock.patch.object(os, "fsync", full_disk):
        code, output = scene.run()
    expect(problems, code == 1 and "No space left on device" in output and "Traceback" not in output, f"exit {code}: {output}")
    expect(problems, ".env" in output and "no partial file" in output, f"the item is not named: {output}")
    for path in sorted(scene.worktree.rglob("*")):
        relative = path.relative_to(scene.worktree)
        if relative.parts[0] not in (".git", ".venv", ".tools") and (scene.main / relative).is_file() and not path.is_dir():
            expect(problems, path.read_bytes() == (scene.main / relative).read_bytes(), f"a partial file was published at {relative}")
    expect(problems, not (scene.worktree / ".env").exists() and not list(scene.scratch().rglob("*.part")), ".env or a staging file was left")
    code, output = scene.run()
    expect(
        problems, code == 0 and (scene.worktree / ".env").read_bytes() == (scene.main / ".env").read_bytes(), f"the retry did not finish: exit {code}: {output}"
    )
    return problems


def jobs_cache(scene: Scene) -> Path:
    cache = scene.worktree / "infra/jobs/.terraform"
    (cache / "modules").mkdir(parents=True)
    return cache


def symlinked_manifest_blocks_the_init(scene: Scene) -> list[str]:
    problems: list[str] = []
    cache = jobs_cache(scene)
    readme = scene.worktree / "README.md"
    before = readme.read_bytes()
    (cache / "modules/modules.json").symlink_to(readme)
    code, output = scene.run()
    expect(problems, code == 1 and "infra/jobs" in output and "modules.json" in output and "link" in output, f"exit {code}: {output}")
    expect(problems, readme.read_bytes() == before, "terraform init wrote through the link into a tracked file")
    expect(problems, scene.terraform_commands() == [], "terraform ran")
    return problems


def linked_modules_folder_blocks_the_init(scene: Scene) -> list[str]:
    problems: list[str] = []
    cache = scene.worktree / "infra/jobs/.terraform"
    cache.mkdir(parents=True)
    protected = scene.victim / "protected.json"
    protected.write_text("{}\n")
    (scene.worktree / "aux").mkdir()
    (scene.worktree / "aux/modules.json").symlink_to(protected)
    (cache / "modules").symlink_to(scene.worktree / "aux")
    code, output = scene.run()
    expect(problems, code == 1 and "infra/jobs" in output and "modules" in output and "link" in output, f"exit {code}: {output}")
    expect(problems, protected.read_text() == "{}\n", "terraform init wrote outside the worktree through two links")
    expect(problems, scene.terraform_commands() == [], "terraform ran")
    return problems


def hard_linked_manifest_blocks_the_init(scene: Scene) -> list[str]:
    problems: list[str] = []
    cache = jobs_cache(scene)
    protected = scene.victim / "protected.json"
    protected.write_text("{}\n")
    os.link(protected, cache / "modules/modules.json")
    code, output = scene.run()
    expect(problems, code == 1 and "infra/jobs" in output and "modules.json" in output and "hard link" in output, f"exit {code}: {output}")
    expect(problems, protected.read_text() == "{}\n", "terraform init wrote through the hard link")
    expect(problems, scene.terraform_commands() == [], "terraform ran")
    return problems


def tracked_lock_file_link_blocks_the_init(scene: Scene) -> list[str]:
    problems: list[str] = []
    lock = scene.worktree / "infra/jobs/.terraform.lock.hcl"
    elsewhere = scene.victim / "lock.hcl"
    elsewhere.write_text(LOCK)
    lock.unlink()
    lock.symlink_to(elsewhere)
    code, output = scene.run()
    expect(problems, code == 1 and ".terraform.lock.hcl" in output and "link" in output, f"exit {code}: {output}")
    expect(problems, scene.terraform_commands() == [] and elsewhere.read_text() == LOCK, "terraform ran or wrote through the lock file link")
    return problems


def native_provider_link_is_accepted_and_others_are_not(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.run()
    cache = scene.worktree / "infra/jobs/.terraform"
    platform = (scene.worktree / JOBS_PROVIDER).parent
    (cache / "modules/modules.json").unlink()
    code, output = scene.run()
    expect(
        problems,
        code == 0 and platform.is_symlink() and (cache / "modules/modules.json").is_file(),
        f"a terraform-made provider link blocked the retry: exit {code}: {output}",
    )
    expect(problems, len(scene.terraform_calls()) == 2, f"terraform calls: {scene.terraform_calls()}")
    for label, target in (("a folder of the worktree", scene.worktree / "infra/iam"), ("a folder outside it", scene.victim)):
        (cache / "modules/modules.json").unlink(missing_ok=True)
        platform.unlink()
        platform.symlink_to(target)
        code, output = scene.run()
        expect(problems, code == 1 and "link" in output and "infra/jobs" in output, f"a provider link to {label} was accepted: exit {code}: {output}")
        expect(problems, len(scene.terraform_calls()) == 2 and files_below(scene.victim) == [], f"terraform ran or wrote through a link to {label}")
    return problems


def incomplete_manifest_runs_init_again(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.run()
    manifest = scene.worktree / "infra/jobs/.terraform/modules/modules.json"
    wrong = '{"Modules":[{"Key":"","Source":"","Dir":"."},{"Key":"flow","Source":"../elsewhere","Dir":"../services/tests/flow"}]}'
    for label, text in (
        ("no module", '{"Modules":[]}'),
        ("only the root", '{"Modules":[{"Key":"","Source":"","Dir":"."}]}'),
        ("a module of another source", wrong),
    ):
        manifest.write_text(text)
        before = len(scene.terraform_calls())
        code, output = scene.run()
        expect(problems, code == 0 and len(scene.terraform_calls()) == before + 1, f"a manifest with {label} was accepted: exit {code}: {output}")
        expect(problems, '"flow"' in manifest.read_text(), f"the manifest was not made again after {label}")
    return problems


def changed_configuration_runs_init_again(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.run()
    with (scene.worktree / "infra/jobs/main.tf").open("a") as handle:
        handle.write('module "extra" {\n  source = "../services/tests/flow"\n}\n')
    code, output = scene.run()
    expect(problems, code == 0 and len(scene.terraform_calls()) == 2, f"a module added to the configuration was not installed: exit {code}: {output}")
    expect(problems, '"extra"' in (scene.worktree / "infra/jobs/.terraform/modules/modules.json").read_text(), "the manifest lacks the new module")
    code, output = scene.run()
    expect(
        problems, code == 0 and len(scene.terraform_calls()) == 2 and "verified infra/jobs/.terraform" in output, f"a complete cache was not accepted: {output}"
    )
    return problems


def each_declared_module_missing_from_the_manifest_runs_the_init_again(scene: Scene) -> list[str]:
    problems: list[str] = []
    block = 'module "{name}" {{\n  source = "{source}"\n}}\n'
    flow = "../services/tests/flow"
    config = block.format(name="flow", source=flow) + block.format(name="late", source=flow) + block.format(name="dynamic", source="${var.where}")
    (scene.worktree / "infra/jobs/main.tf").write_text(config)
    scene.run()
    manifest = scene.worktree / "infra/jobs/.terraform/modules/modules.json"
    keys = sorted(item["Key"] for item in json.loads(manifest.read_text())["Modules"])
    expect(problems, keys == ["", "dynamic", "flow", "late"], f"the stand-in made keys {keys}")
    code, output = scene.run()
    expect(
        problems, code == 0 and len(scene.terraform_calls()) == 1 and "verified infra/jobs/.terraform" in output, f"a complete cache was not accepted: {output}"
    )
    for missing in ("late", "dynamic", "flow"):
        data = json.loads(manifest.read_text())
        data["Modules"] = [item for item in data["Modules"] if item["Key"] != missing]
        manifest.write_text(json.dumps(data))
        before = len(scene.terraform_calls())
        code, output = scene.run()
        expect(problems, code == 0 and len(scene.terraform_calls()) == before + 1, f"the missing module {missing} was not noticed: exit {code}: {output}")
    return problems


def nested_local_module_is_required(scene: Scene) -> list[str]:
    problems: list[str] = []
    write(scene.worktree / "infra/services/tests/flow/main.tf", 'module "inner" {\n  source = "./inner"\n}\n')
    write(scene.worktree / "infra/services/tests/flow/inner/main.tf", "# inner\n")
    root = '{"Key":"","Source":"","Dir":"."}'
    flow = '{"Key":"flow","Source":"../services/tests/flow","Dir":"../services/tests/flow"}'
    inner = '{"Key":"flow.inner","Source":"./inner","Dir":"../services/tests/flow/inner"}'
    declared = "flow=../services/tests/flow flow.inner=./inner"
    code, output = scene.run(manifest=f'{{"Modules":[{root},{flow}]}}', declared=declared)
    expect(problems, code == 1 and "flow.inner" in output, f"a missing nested module was not noticed: exit {code}: {output}")
    code, output = scene.run(manifest=f'{{"Modules":[{root},{flow},{inner}]}}', declared=declared)
    expect(problems, code == 0 and len(scene.terraform_calls()) == 2, f"the complete manifest was not accepted: exit {code}: {output}")
    return problems


def stray_link_blocks_even_the_modules_check(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.run()
    manifest = scene.worktree / "infra/jobs/.terraform/modules/modules.json"
    os.link(manifest, scene.victim / "second_name.json")
    before = len(scene.terraform_commands())
    code, output = scene.run()
    expect(problems, code == 1 and "hard link" in output and "verified infra/jobs/.terraform" not in output, f"exit {code}: {output}")
    expect(problems, len(scene.terraform_commands()) == before, "terraform ran in a cache that holds a hard link")
    return problems


def failing_modules_command_means_init_and_never_ready(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.run()
    attempts = (("a modules command that exits 1", "modules"), ("a modules command that outlives its deadline", "modules_hang"))
    for label, mode in attempts:
        before = len(scene.terraform_calls())
        with mock.patch.object(worktree_setup, "TERRAFORM_DEADLINE", 2):
            code, output = scene.run(terraform_mode=mode)
        expect(problems, len(scene.terraform_calls()) == before + 1, f"{label}: init did not run again")
        expect(problems, code == 1 and "infra/jobs" in output and not output.strip().endswith(": ready"), f"{label} was taken as ready: exit {code}: {output}")
    return problems


def native_case(scene: Scene, config: str, folders: dict[str, str], tamper: Callable[[Path], None]) -> list[str]:
    """Real terraform decides: a complete cache is accepted, a cache that terraform finds incomplete makes init run again, and terraform accepts the result."""
    problems: list[str] = []
    if REAL_TERRAFORM is None:
        if os.environ.get("WORKTREE_SETUP_REQUIRE_NATIVE"):
            return ["terraform is not installed and WORKTREE_SETUP_REQUIRE_NATIVE is set"]
        raise Skipped("terraform is not installed")
    write(scene.bin / "terraform", RECORDER, 0o755)
    jobs = scene.worktree / "infra/jobs"
    write(jobs / ".terraform.lock.hcl", "")
    write(jobs / "main.tf", config)
    for folder, text in folders.items():
        write(scene.worktree / folder / "main.tf", text)
    env = {"REAL_TERRAFORM": REAL_TERRAFORM, "TF_CLI_CONFIG_FILE": os.devnull}
    code, output = scene.run(env=env)
    expect(problems, code == 0 and len(scene.terraform_calls()) == 1, f"the first run did not finish: exit {code}: {output}")
    code, output = scene.run(env=env)
    expect(
        problems, code == 0 and len(scene.terraform_calls()) == 1 and "verified infra/jobs/.terraform" in output, f"a complete cache was not accepted: {output}"
    )
    tamper(jobs)
    code, output = scene.run(env=env)
    expect(problems, code == 0 and len(scene.terraform_calls()) == 2, f"a cache that terraform finds incomplete was taken as ready: exit {code}: {output}")
    with mock.patch.dict(os.environ, {**env, "CHECKPOINT_DISABLE": "1"}):
        result = run_command("terraform", [f"-chdir={jobs}", "modules", "-json"], cwd=scene.worktree, timeout=120)
    expect(problems, result.returncode == 0, f"terraform still finds the modules incomplete: {result.stderr[-300:]}")
    return problems


def root_only_manifest(jobs: Path) -> None:
    (jobs / ".terraform/modules/modules.json").write_text('{"Modules":[{"Key":"","Source":"","Dir":"."}]}\n')


def native_commented_module_header(scene: Scene) -> list[str]:
    config = 'module /* a module call */ "flow" {\n  source = "../services/tests/flow"\n}\n'
    return native_case(scene, config, {}, root_only_manifest)


def native_comment_before_the_module_brace(scene: Scene) -> list[str]:
    config = 'module "flow" /* a module call */ {\n  source = "../services/tests/flow"\n}\n'
    return native_case(scene, config, {}, root_only_manifest)


def native_commented_source_attribute(scene: Scene) -> list[str]:
    config = 'module "flow" {\n  source /* the local source */ = "../services/tests/flow"\n}\n'

    def change_source(jobs: Path) -> None:
        write(jobs / "main.tf", 'module "flow" {\n  source /* the local source */ = "./new_flow"\n}\n')
        write(jobs / "new_flow/main.tf", "# new flow\n")

    return native_case(scene, config, {}, change_source)


def native_chain_of_eleven_local_modules(scene: Scene) -> list[str]:
    folders = {
        f"infra/services/tests/chain/m{index}": (f'module "child_{index + 1}" {{\n  source = "../m{index + 1}"\n}}\n' if index < 10 else "# leaf\n")
        for index in range(11)
    }

    def drop_the_deepest(jobs: Path) -> None:
        path = jobs / ".terraform/modules/modules.json"
        data = json.loads(path.read_text())
        data["Modules"] = data["Modules"][:-2]
        path.write_text(json.dumps(data))

    return native_case(scene, 'module "child_0" {\n  source = "../services/tests/chain/m0"\n}\n', folders, drop_the_deepest)


def terraform_arguments_are_checked(scene: Scene) -> list[str]:
    problems: list[str] = []
    code, output = scene.run()
    expect(problems, code == 0 and scene.terraform_calls() == [scene.vector()], f"exit {code}: {output}: {scene.terraform_calls()}")
    wt = scene.worktree
    for label, wrong in (
        ("no -chdir", f"init -backend=false -input=false -plugin-dir={wt}/infra/.terraform/providers"),
        ("another -chdir", scene.vector().replace("/infra/jobs", "/infra")),
        ("no -backend=false", scene.vector().replace(" -backend=false", "")),
        ("another plugin folder", scene.vector().replace("/infra/.terraform/providers", "/infra/jobs")),
    ):
        shutil.rmtree(wt / "infra/jobs/.terraform", ignore_errors=True)
        code, output = scene.run(expected=wrong)
        expect(problems, code == 1 and "unexpected terraform arguments" in output, f"the stand-in accepted {label}: exit {code}: {output}")
    return problems


def first_block(path: Path) -> int:
    """The place on the disk of the file's first block (macOS)."""
    with path.open("rb") as handle:
        os.fsync(handle.fileno())
        return int(struct.unpack("=Iqq", fcntl.fcntl(handle.fileno(), LOG_TO_PHYSICAL, struct.pack("=Iqq", 0, 0, 0)))[2])


def provider_files_share_their_disk_space(scene: Scene) -> list[str]:
    problems: list[str] = []
    source = scene.main / "infra/.terraform" / PROVIDER_FOLDER / PROVIDER_FILE
    if sys.platform != "darwin":
        raise Skipped("the place of a file on the disk is read with a macOS call")
    probe = scene.top / "probe"
    run_command("/bin/cp", ["-c", str(source), str(probe)], timeout=60, check=True)
    if first_block(probe) != first_block(source):
        raise Skipped("this volume has no copy-on-write copies")
    code, output = scene.run()
    expect(problems, code == 0, f"exit {code}: {output}")
    for stack in ("infra", "infra/platform"):
        relative = Path(stack) / ".terraform" / PROVIDER_FOLDER / PROVIDER_FILE
        source, copy = scene.main / relative, scene.worktree / relative
        expect(problems, first_block(copy) == first_block(source), f"{relative} takes its own disk space")
        own = not copy.is_symlink() and copy.stat().st_ino != source.stat().st_ino and copy.stat().st_nlink == 1
        expect(problems, own, f"{relative} is the main checkout's file under another name, not a file of its own")
    return problems


def damage_in_one_worktree_stays_there(scene: Scene) -> list[str]:
    problems: list[str] = []
    other = scene.main / ".worktrees" / "feat-other"
    git(scene.main, "worktree", "add", "--quiet", "-b", "feat/other", str(other))
    for path in (scene.worktree, other):
        code, output = scene.run(path=path)
        expect(problems, code == 0, f"{path.name}: exit {code}: {output}")
    before = {folder: snapshot(folder / "infra") for folder in (scene.main, other)}
    with (scene.worktree / "infra/platform/.terraform" / PROVIDER_FOLDER / PROVIDER_FILE).open("r+b") as handle:
        handle.write(b"written in place")
    package = scene.worktree / "infra/.terraform" / PROVIDER_FOLDER
    shutil.rmtree(package)
    write(package / PROVIDER_FILE, "filled again\n")
    for folder, held in before.items():
        expect(problems, snapshot(folder / "infra") == held, f"a write in one worktree changed the files of {folder.name}")
    return problems


def changed_provider_binary_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    package = Path("infra/.terraform") / PROVIDER_FOLDER
    with (scene.main / package / PROVIDER_FILE).open("r+b") as handle:
        handle.write(b"planted")
    code, output = scene.run()
    expect(problems, code == 1 and package.as_posix() in output and "lock file" in output, f"exit {code}: {output}")
    expect(problems, files_below(scene.worktree / package) == [], "a file of the changed package was copied")
    expect(problems, "verified infra/.terraform" not in output, f"a cache with no provider was called verified: {output}")
    expect(problems, (scene.worktree / "infra/platform/.terraform" / PROVIDER_FOLDER / PROVIDER_FILE).is_file(), "the verified package was not copied")
    expect(problems, (scene.worktree / PIN_FILE).is_file() and (scene.worktree / ".env").is_file(), "the other items were not done")
    return problems


def provider_changed_after_its_check_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    relative = Path("infra/.terraform") / PROVIDER_FOLDER / PROVIDER_FILE
    fired = {"count": 0}

    def change(name: str) -> None:
        if name == "LICENSE.txt" and not fired["count"]:
            fired["count"] += 1
            write(scene.main / relative, "half a provider", 0o755)

    code, output = scene.run(around=before_publish(change))
    expect(problems, fired["count"] == 1, "the change did not happen, so the case proved nothing")
    expect(problems, code == 1 and relative.as_posix() in output, f"exit {code}: {output}")
    expect(problems, not (scene.worktree / relative).exists(), "a provider file that changed after its check was published")
    expect(problems, not list(scene.scratch().rglob("*.part")), "a staging file was left behind")
    return problems


def unpinned_provider_left_out(scene: Scene) -> list[str]:
    problems: list[str] = []
    unpinned = Path("infra/.terraform") / PROVIDER_FOLDER.replace("6.66.0", "6.69.1")
    write(scene.main / unpinned / "terraform-provider-aws_v6.69.1_x5", BINARY, 0o755)
    link = scene.main / "infra/iam/.terraform" / PROVIDER_FOLDER.replace("6.66.0", "6.69.1")
    link.parent.mkdir(parents=True)
    link.symlink_to(scene.main / unpinned)
    code, output = scene.run()
    expect(problems, code == 0 and "6.69.1" in output, f"the version that no lock file pins is not reported: exit {code}: {output}")
    expect(problems, not list((scene.worktree / "infra").rglob("*6.69.1*")), "a version that no lock file pins was copied")
    return problems


def pinned_provider_missing_from_main_named(scene: Scene) -> list[str]:
    problems: list[str] = []
    write(scene.worktree / "infra/iam/.terraform.lock.hcl", LOCK.replace("6.66.0", "6.70.0"))
    code, output = scene.run()
    expect(problems, code == 1 and "infra/iam/.terraform" in output and "6.70.0" in output, f"exit {code}: {output}")
    return problems


def extra_file_in_a_provider_package_named(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.run()
    extra = scene.worktree / "infra/platform/.terraform" / PROVIDER_FOLDER / "extra.bin"
    write(extra, "not in the package\n")
    code, output = scene.run()
    expect(problems, code == 1 and extra.parent.relative_to(scene.worktree).as_posix() in output, f"exit {code}: {output}")
    expect(problems, extra.read_text() == "not in the package\n", "the extra file was removed")
    return problems


def provider_link_to_another_folder_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    payload = scene.main / "infra/.terraform/modules/payload"
    write(payload / PROVIDER_FILE, "not a provider\n", 0o755)
    relative = Path("infra/iam/.terraform") / PROVIDER_FOLDER
    (scene.main / relative).unlink()
    (scene.main / relative).symlink_to(payload)
    code, output = scene.run()
    expect(problems, code == 1 and relative.as_posix() in output and "same package" in output, f"exit {code}: {output}")
    expect(problems, not os.path.lexists(scene.worktree / relative), "a link to an unchecked folder was copied as a provider")
    return problems


def provider_hash_that_does_not_count_refused(scene: Scene) -> list[str]:
    """A hash that only another stack's lock file holds, while the stack pins the version itself, vouches for no package."""
    problems: list[str] = []
    package = Path("infra/.terraform") / PROVIDER_FOLDER
    write(scene.worktree / "infra/.terraform.lock.hcl", LOCK.replace(f'    "{package_h1(package_files("infra"))}",\n', ""))
    code, output = scene.run()
    expect(problems, code == 1 and package.as_posix() in output and "match no h1 hash" in output, f"exit {code}: {output}")
    expect(problems, files_below(scene.worktree / package) == [], "the package was copied")
    return problems


def provider_hash_beside_a_comment_refused(scene: Scene) -> list[str]:
    """The only hash of the package is where Terraform reads a comment, also behind a character that Python takes for the end of a line and Terraform does not.
    A lock file that Terraform did not write is refused, never guessed at."""
    problems: list[str] = []
    wanted = f'"{package_h1(package_files("infra"))}",'
    package = Path("infra/.terraform") / PROVIDER_FOLDER
    start, without = "  hashes = [\n", LOCK.replace(f"    {wanted}\n", "")
    texts = [without.replace(start, f"  hashes = [ // {wanted}\n")]
    texts += [without.replace(start, f"{start}    {text}\n") for text in (f"// {wanted}", f"# {wanted}", f"/* {wanted} */")]
    texts += [without.replace(start, f"{start}    # note{end}    {wanted}\n") for end in ("\r", "\v", "\f", "\x1c", "\x85", "\u2028", "\u2029")]
    for text in texts:
        (scene.worktree / "infra/.terraform.lock.hcl").write_bytes(text.encode())
        code, output = scene.run()
        expect(problems, code == 1 and "infra/.terraform.lock.hcl" in output and "terraform init writes" in output, f"exit {code}: {output}")
        expect(problems, files_below(scene.worktree / package) == [], f"the package was copied for {text!r}")
    return problems


def lock_file_with_another_registry_read(scene: Scene) -> list[str]:
    """Terraform also writes a registry with a port, a version with a prerelease part and a block with no constraints. The setup
    reads such a block and names the provider, which the main checkout does not have."""
    problems: list[str] = []
    other = LOCK.replace("registry.terraform.io/hashicorp/aws", "registry.example.org:8443/example/other").replace('"6.66.0"', '"1.2.3-beta1+build.4"')
    header = '# This file is maintained automatically by "terraform init".\n# Manual edits may be lost in future updates.\n\n'
    write(scene.worktree / "infra/.terraform.lock.hcl", header + LOCK + "\n" + other.replace('  constraints = "~> 6.0"\n', ""))
    code, output = scene.run()
    named = "no copy of the provider registry.example.org:8443/example/other 1.2.3-beta1+build.4"
    expect(problems, code == 1 and named in output and "terraform init writes" not in output, f"exit {code}: {output}")
    return problems


def lock_file_that_names_another_folder_refused(scene: Scene) -> list[str]:
    """The address and the version of a provider block are the folders of its package. One that is no address or no version is refused before any folder is
    read."""
    problems: list[str] = []
    addresses = ("../example:8443/other", "registry.example.org/../other", "registry.example.org:8443/example/other/extra", "registry.example.org//other")
    texts = [
        LOCK.replace("registry.terraform.io/hashicorp/aws", address) for address in (*addresses, "example/other", "registry.example.org:port/example/other")
    ]
    texts += [LOCK.replace('"6.66.0"', f'"{version}"') for version in ("../../../other", "..", "6.66.0/..")]
    for text in texts:
        write(scene.worktree / "infra/jobs/.terraform.lock.hcl", text)
        code, output = scene.run()
        expect(problems, code == 1 and "infra/jobs/.terraform.lock.hcl" in output and "terraform init writes" in output, f"exit {code}: {output}")
    return problems


def linked_provider_checked_against_its_own_lock(scene: Scene) -> list[str]:
    """The iam stack reads the package of infra through a link, and the lock file of iam holds another hash than the one of infra."""
    problems: list[str] = []
    write(scene.worktree / "infra/iam/.terraform.lock.hcl", LOCK.replace(f'    "{package_h1(package_files("infra"))}",\n', ""))
    code, output = scene.run()
    named = (Path("infra/iam/.terraform") / PROVIDER_FOLDER).as_posix()
    expect(problems, code == 1 and named in output and "h1 hash" in output, f"exit {code}: {output}")
    return problems


def provider_folder_link_between_stacks_accepted(scene: Scene) -> list[str]:
    problems: list[str] = []
    write(scene.worktree / "infra/iam/.terraform.lock.hcl", LOCK)
    shutil.rmtree(scene.main / "infra/iam/.terraform/providers")
    (scene.main / "infra/iam/.terraform/providers").symlink_to(scene.main / "infra/.terraform/providers")
    for turn in ("first", "second"):
        code, output = scene.run()
        expect(problems, code == 0, f"{turn} run: exit {code}: {output}")
    copy = scene.worktree / "infra/iam/.terraform" / PROVIDER_FOLDER / PROVIDER_FILE
    expect(problems, copy.resolve() == (scene.worktree / "infra/.terraform" / PROVIDER_FOLDER / PROVIDER_FILE).resolve(), "iam does not read infra's copy")
    return problems


def other_platform_gets_every_check(scene: Scene) -> list[str]:
    """A package of a second platform that only the worktree holds has the right bytes, and it is a hard link, cannot run or leads to the main checkout."""
    problems: list[str] = []
    scene.run()
    package = (Path("infra/.terraform") / PROVIDER_FOLDER).parent / "plan9_mips"
    source = scene.main / "infra/.terraform" / PROVIDER_FOLDER
    for name in ("sound", "hard link", "mode", "link"):
        place = scene.worktree / package
        if name == "link":
            place.symlink_to(source)
        else:
            for file, data in package_files("infra").items():
                write(place / file, data, 0o755 if file == PROVIDER_FILE and name != "mode" else 0o644)
        if name == "hard link":
            (place / PROVIDER_FILE).unlink()
            os.link(source / PROVIDER_FILE, place / PROVIDER_FILE)
        code, output = scene.run()
        expect(problems, code == (0 if name == "sound" else 1), f"{name}: exit {code}: {output}")
        expect(problems, name == "sound" or package.as_posix() in output, f"{name}: the package is not named: {output}")
        place.unlink() if name == "link" else shutil.rmtree(place)
    return problems


def executable_license_does_not_hide_the_provider(scene: Scene) -> list[str]:
    problems: list[str] = []
    package = Path("infra/platform/.terraform") / PROVIDER_FOLDER
    (scene.main / package / PROVIDER_FILE).chmod(0o644)
    (scene.main / package / "LICENSE.txt").chmod(0o755)
    code, output = scene.run()
    expect(problems, code == 1 and package.as_posix() in output and "cannot run" in output, f"exit {code}: {output}")
    expect(problems, files_below(scene.worktree / package) == [], "a provider that cannot run was copied")
    return problems


def provider_hard_link_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    relative = Path("infra/.terraform") / PROVIDER_FOLDER / PROVIDER_FILE
    (scene.worktree / relative).parent.mkdir(parents=True)
    os.link(scene.main / relative, scene.worktree / relative)
    code, output = scene.run()
    named = relative.parent.as_posix() in output and f"hard link ({PROVIDER_FILE})" in output
    expect(problems, code == 1 and named, f"exit {code}: {output}")
    return problems


def unchecked_provider_platform_named(scene: Scene) -> list[str]:
    problems: list[str] = []
    scene.run()
    package = (Path("infra/platform/.terraform") / PROVIDER_FOLDER).parent / "plan9_mips"
    write(scene.worktree / package / PROVIDER_FILE, "not a provider\n", 0o755)
    code, output = scene.run()
    expect(problems, code == 1 and package.as_posix() in output, f"exit {code}: {output}")
    expect(problems, (scene.worktree / package / PROVIDER_FILE).is_file(), "the package was removed")
    return problems


def provider_that_cannot_run_refused(scene: Scene) -> list[str]:
    problems: list[str] = []
    relative = Path("infra/platform/.terraform") / PROVIDER_FOLDER / PROVIDER_FILE
    scene.run()
    for name, folder in {"the worktree's file": scene.worktree, "the main checkout's file": scene.main}.items():
        (folder / relative).chmod(0o644)
        code, output = scene.run()
        expect(problems, code == 1 and relative.parent.as_posix() in output and "cannot run" in output, f"{name}: exit {code}: {output}")
        (folder / relative).chmod(0o755)
    code, output = scene.run()
    expect(problems, code == 0, f"exit {code}: {output}")
    return problems


CASES: dict[str, tuple[Case, dict[str, Any]]] = {
    "fresh_worktree_gets_every_ignored_input": (fresh_setup, {}),
    "second_run_changes_nothing": (second_run_changes_nothing, {}),
    "a_differing_file_is_refused_and_kept": (differing_file_refused, {}),
    "an_archive_other_than_the_record_is_named": (archive_other_than_the_record_named, {}),
    "a_missing_source_is_named_and_the_rest_is_done": (missing_source_named, {}),
    "an_empty_archive_folder_is_filled": (empty_folder_filled, {}),
    "a_differing_env_file_is_kept": (differing_env_kept, {}),
    "a_link_to_another_folder_is_refused": (link_to_another_folder_refused, {}),
    "a_stale_pin_file_is_refused": (stale_pin_file_refused, {}),
    "a_path_outside_the_worktrees_folder_is_refused": (not_a_worktree_of_the_folder_refused, {}),
    "a_failed_terraform_init_is_named": (terraform_failure_named, {}),
    "a_destination_git_does_not_ignore_is_refused": (destination_not_ignored_refused, {"ignore": GITIGNORE.replace("*.tfvars.json\n", "")}),
    "a_nested_link_in_a_copy_tree_is_refused": (nested_link_in_a_copy_tree_refused, {}),
    "a_dangling_link_for_a_generated_file_is_refused": (dangling_generated_link_refused, {}),
    "a_dangling_link_for_env_is_refused": (dangling_env_link_refused, {}),
    "a_link_in_a_destination_parent_is_refused": (link_in_a_destination_parent_refused, {}),
    "a_folder_swapped_for_a_link_during_the_run_cannot_redirect_a_write": (swap_during_the_run_cannot_redirect, {}),
    "a_file_created_before_publication_is_not_replaced": (file_created_before_publish_not_replaced, {}),
    "a_tracked_alias_of_a_destination_is_refused": (tracked_alias_refused, {}),
    "a_tracked_descendant_or_ancestor_of_a_destination_is_refused": (tracked_descendants_refused, {}),
    "other_tracked_names_do_not_block": (tracked_other_names_do_not_block, {}),
    "a_failed_init_is_retried_and_a_complete_cache_is_accepted": (failed_init_is_retried, {}),
    "an_incomplete_provider_cache_is_initialised_again": (incomplete_provider_reinitialised, {}),
    "an_empty_env_without_a_marker_is_not_ready": (empty_env_without_marker_not_ready, {}),
    "a_truncated_env_without_a_marker_is_not_ready": (truncated_env_without_marker_not_ready, {}),
    "owner_changes_to_env_after_setup_are_kept": (owner_changes_after_setup_are_kept, {}),
    "an_interrupted_publication_leaves_nothing_partial": (interrupted_publish_leaves_nothing_partial, {}),
    "a_crash_before_the_marker_is_adopted_on_retry": (crash_before_marker_adopted, {}),
    "a_leftover_staging_file_is_removed": (leftover_staging_removed, {}),
    "a_source_link_outside_the_main_checkout_is_not_copied": (source_link_outside_main_not_copied, {}),
    "a_pipe_in_place_of_a_file_is_refused_and_does_not_hang_the_run": (pipe_in_place_of_a_file_refused, {}),
    "a_tracked_path_below_the_jobs_cache_blocks_the_init": (tracked_path_below_the_jobs_cache_blocks_init, {}),
    "a_link_leaving_the_jobs_cache_blocks_the_init": (link_leaving_the_jobs_cache_blocks_the_init, {}),
    "a_marker_file_of_a_wrong_shape_is_ignored": (marker_file_with_wrong_shapes_is_ignored, {}),
    "a_symlinked_manifest_in_the_jobs_cache_blocks_the_init": (symlinked_manifest_blocks_the_init, {}),
    "a_linked_modules_folder_in_the_jobs_cache_blocks_the_init": (linked_modules_folder_blocks_the_init, {}),
    "a_hard_linked_manifest_in_the_jobs_cache_blocks_the_init": (hard_linked_manifest_blocks_the_init, {}),
    "a_linked_lock_file_blocks_the_init": (tracked_lock_file_link_blocks_the_init, {}),
    "a_terraform_made_provider_link_is_accepted_and_other_links_are_not": (native_provider_link_is_accepted_and_others_are_not, {}),
    "an_empty_or_root_only_or_foreign_manifest_runs_the_init_again": (incomplete_manifest_runs_init_again, {}),
    "a_module_added_to_the_configuration_runs_the_init_again": (changed_configuration_runs_init_again, {}),
    "each_declared_module_missing_from_the_manifest_runs_the_init_again": (each_declared_module_missing_from_the_manifest_runs_the_init_again, {}),
    "a_nested_local_module_is_required_in_the_manifest": (nested_local_module_is_required, {}),
    "a_hard_link_blocks_even_the_modules_check": (stray_link_blocks_even_the_modules_check, {}),
    "a_failing_or_timed_out_modules_command_runs_init_and_is_never_ready": (failing_modules_command_means_init_and_never_ready, {}),
    "native_a_comment_in_the_module_header_does_not_hide_the_module": (native_commented_module_header, {}),
    "native_a_comment_before_the_module_brace_does_not_hide_the_module": (native_comment_before_the_module_brace, {}),
    "native_a_comment_in_the_source_attribute_does_not_hide_a_changed_source": (native_commented_source_attribute, {}),
    "native_a_chain_of_eleven_local_modules_is_checked_to_the_end": (native_chain_of_eleven_local_modules, {}),
    "a_write_error_is_named_and_leaves_nothing_partial": (write_error_is_named_and_leaves_nothing_partial, {}),
    "the_terraform_stand_in_checks_the_whole_vector": (terraform_arguments_are_checked, {}),
    "provider_files_share_their_disk_space_with_the_main_checkout": (provider_files_share_their_disk_space, {}),
    "damage_to_the_providers_of_one_worktree_stays_there": (damage_in_one_worktree_stays_there, {}),
    "a_changed_provider_binary_is_refused": (changed_provider_binary_refused, {}),
    "a_provider_changed_after_its_check_is_refused": (provider_changed_after_its_check_refused, {}),
    "a_provider_version_no_lock_file_pins_is_left_out": (unpinned_provider_left_out, {}),
    "a_pinned_provider_the_main_checkout_lacks_is_named": (pinned_provider_missing_from_main_named, {}),
    "an_extra_file_in_a_provider_package_is_named": (extra_file_in_a_provider_package_named, {}),
    "a_provider_link_to_another_folder_is_refused": (provider_link_to_another_folder_refused, {}),
    "a_provider_hash_that_does_not_count_is_refused": (provider_hash_that_does_not_count_refused, {}),
    "a_lock_file_with_another_registry_is_read": (lock_file_with_another_registry_read, {}),
    "a_lock_file_that_names_another_folder_is_refused": (lock_file_that_names_another_folder_refused, {}),
    "a_provider_hash_beside_a_comment_is_refused": (provider_hash_beside_a_comment_refused, {}),
    "a_linked_provider_is_checked_against_its_own_lock_file": (linked_provider_checked_against_its_own_lock, {}),
    "a_link_of_a_whole_providers_folder_is_accepted": (provider_folder_link_between_stacks_accepted, {}),
    "a_provider_of_another_platform_gets_every_check": (other_platform_gets_every_check, {}),
    "an_executable_license_does_not_hide_a_provider_that_cannot_run": (executable_license_does_not_hide_the_provider, {}),
    "a_provider_hard_link_is_refused": (provider_hard_link_refused, {}),
    "a_provider_platform_no_lock_file_vouches_for_is_named": (unchecked_provider_platform_named, {}),
    "a_provider_that_cannot_run_is_refused": (provider_that_cannot_run_refused, {}),
}


def main(argv: list[str] | None = None) -> int:
    wanted = set(sys.argv[1:] if argv is None else argv)
    clear_git_environment()
    out = ROOT / "data" / "e2e" / "worktree_setup" / datetime.now(UTC).strftime("%Y%m%dT%H%M%S_%fZ")
    out.mkdir(parents=True)
    results: list[dict[str, Any]] = []
    for name, (case, settings) in CASES.items():
        if wanted and name not in wanted:
            continue
        top = Path(tempfile.mkdtemp(prefix="worktree_setup_e2e.")).resolve()
        skipped = ""
        try:
            problems = case(Scene(top, **settings))
        except Skipped as why:
            problems, skipped = [], str(why)
        except Exception as error:
            problems = [f"{type(error).__name__}: {error}"]
        finally:
            shutil.rmtree(top, ignore_errors=True)
        results.append({"case": name, "passed": False if problems else (None if skipped else True), "skipped": skipped, "problems": problems})
    passed = sum(result["passed"] is True for result in results)
    failed = sum(result["passed"] is False for result in results)
    report = out / "report.json"
    report.write_text(json.dumps({"pass": not failed, "cases": results}, indent=2) + "\n")
    for result in results:
        sys.stdout.write(f"{'PASS' if result['passed'] else 'SKIP' if result['passed'] is None else 'FAIL'} {result['case']}\n")
        if result["skipped"]:
            sys.stdout.write(f"  skipped: {result['skipped']}\n")
        for problem in result["problems"]:
            sys.stdout.write(f"  {problem}\n")
    skipped_count = sum(result["passed"] is None for result in results)
    sys.stdout.write(f"{passed}/{len(results)} passed, {skipped_count} skipped; report {report}\n")
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
