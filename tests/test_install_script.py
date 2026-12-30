"""``scripts/install.sh`` installs a checkout in order, stops at the first failed step and names it, and a rerun changes nothing.

Every case copies the script into a new fake checkout and runs it with stand-ins. The configured builder (``config/python_builder.txt`` names a stand-in
outside every PATH folder) runs the pinned-tool installer and the lock export (it writes ``$LOCK_TEXT`` as the export) and, for ``-m venv <folder>``,
makes a stand-in ``<folder>/bin/python`` with a ``pyvenv.cfg``, a ``bin/pip`` that names it with a ``pip.record`` of its checksum (as pip's RECORD holds its
hash) and a ``bin/activate`` that sets VIRTUAL_ENV to the shell-quoted folder (as CPython 3.13 writes it). That stand-in python records each call and
fails, breaks or ends the script when a case asks for it. ``PATH`` then holds only links to the system programs the script uses, so the host's own python3.X
is never reached. The real installers, the network and the real ``.env`` are never touched.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import sqlite3
import sys
from pathlib import Path

import pytest

from scripts.process import CompletedProcess, run_command
from scripts.quality import python_version
from tests.support import DIST_INFO_SCRIPT, check

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "install.sh"
PYTHON_STAND_IN = """#!/bin/bash
if [ "$1" = "--version" ]; then [ -e "${0%/*}/broken" ] && echo "Python 2.7.18" || echo "Python $PROJECT_MINOR.7"; exit 0; fi
[ "$1" = "-I" ] && exec /bin/sh "$DIST_SCRIPT" "$0" "$@"
printf '%s\\n' "$*" >> "$STAND_IN_LOG"
printf '%s\\n' "${PYTHONDONTWRITEBYTECODE:-unset}" >> "$STAND_IN_LOG.env"
printf '%s\\n' "${HAI_INSTALL_RUN_TOKEN:-unset}" >> "$STAND_IN_LOG.token"
[ "$PYTHONDONTWRITEBYTECODE" = 1 ] || : > "${0%/*}/stray.pyc"  # what a real python writes into its own environment when bytecode is allowed
case "$*" in *"$BREAK_ON"*) [ -n "$BREAK_ON" ] && : > "${0%/*}/broken" ;; esac
case "$*" in *"$KILL_ON"*) [ -n "$KILL_ON" ] && kill -9 "$PPID" ;; esac
case "$*" in *"$INT_ON"*) [ -n "$INT_ON" ] && { kill -INT "$PPID"; kill -INT $$; } ;; esac
case "$*" in *"$FAIL_ON"*) [ -n "$FAIL_ON" ] && { echo "stand-in failure" >&2; exit 1; } ;; esac
case "$*" in "-m scripts.quality.install_dvc"*) mkdir -p ".tools/dvc-$LOCK_TEXT" && ln -sfn "dvc-$LOCK_TEXT" .tools/dvc ;; esac
case "$*" in "-m pre_commit"*)
  # pre-commit's store: the real one is a folder with a database in PRE_COMMIT_HOME, made by every run (the stand-in records who made it)
  [ -n "$REAL_PRE_COMMIT_PATH" ] && PATH="$REAL_PRE_COMMIT_PATH" exec "$REAL_PYTHON" "$@"
  [ -n "$PRE_COMMIT_HOME" ] && mkdir -p "$PRE_COMMIT_HOME" && printf 'store used from %s\\n' "$PWD" >> "$PRE_COMMIT_HOME/db.db" ;;
esac
/bin/sh "$DIST_SCRIPT" "$0" "$@"
exit 0
"""
PROJECT_PYTHON = f"python{python_version.version()}"
PROJECT_STAND_IN = (
    """#!/bin/bash
if [ "$1" = "--version" ]; then echo "Python ${BUILDER_VERSION}"; exit 0; fi
if [ "$1 $2 $3" = "-m scripts.quality.python_version --switch" ] && [ -n "$FAIL_SWITCH" ]; then echo "stand-in switch failure" >&2; exit 1; fi
if [ "$1 $2" = "-m scripts.quality.python_version" ]; then shift 2; PYTHONPATH="$REAL_ROOT" exec "$REAL_PYTHON" -m scripts.quality.python_version "$@"; fi
printf '"""
    + PROJECT_PYTHON
    + r""" %s\n' "$*" >> "$STAND_IN_LOG"
case "$*" in *"$FAIL_ON"*) [ -n "$FAIL_ON" ] && { echo "stand-in failure" >&2; exit 1; } ;; esac
if [ "$1 $2" = "-m venv" ]; then
  mkdir -p "$3/bin"
  cp "$STAND_IN_PYTHON" "$3/bin/python"
  chmod 755 "$3/bin/python"
  printf 'home = %s\n' "${HOME_OVERRIDE:-$(dirname "$0")}" > "$3/pyvenv.cfg"
  printf '#!%s/bin/python\n' "$3" > "$3/bin/pip"
  cksum < "$3/bin/pip" > "$3/pip.record"
  printf "VIRTUAL_ENV='%s'\nexport VIRTUAL_ENV\n" "$(printf '%s' "$3" | sed "s/'/'\\\\''/g")" > "$3/bin/activate"
fi
if [ "$1 $2 $3" = "-m scripts.quality.lock_env export" ]; then mkdir -p "$6" && printf '%s\n' "$LOCK_TEXT" > "$6/requirements.txt"; fi
if [ "$1" = "scripts/quality/install_tools.py" ]; then mkdir -p .tools/bin && cp "$STAND_IN_PYTHON" .tools/bin/tflint && chmod 755 .tools/bin/tflint; fi
exit 0
"""
)
SYSTEM_PROGRAMS = (
    "awk",
    "cat",
    "chmod",
    "cksum",
    "cp",
    "cut",
    "dirname",
    "grep",
    "ln",
    "mkdir",
    "mktemp",
    "mv",
    "readlink",
    "realpath",
    "rm",
    "sed",
    "shasum",
    "tr",
)
TERRAFORM_STAND_IN = '#!/bin/bash\nprintf "%s\\non darwin_arm64\\n" "$TERRAFORM_BANNER"\n'
NODE_STAND_IN = '#!/bin/bash\nprintf "v%s\\n" "$NODE_VERSION"\n'
BUILDER_CONFIG = "config/python_builder.txt"


def printing(text: str, exit_code: int = 0) -> str:
    """A stand-in tool that prints ``text`` and exits with ``exit_code``."""
    return f"#!/bin/bash\nprintf '%s\\n' '{text}'\nexit {exit_code}\n"


GIT = "git version 2.54.0"
AWS = "aws-cli/2.37.10 Python/3.13.9 Darwin/27.2.0 source/arm64"
PLUGIN = "1.2.764.0"
EXPECTED_STEPS = (
    "scripts/quality/install_tools.py",
    "-m scripts.quality.lock_env export host --output",
    "-m venv",
    "-m pip install --no-cache-dir --require-hashes --only-binary=:all: -r",
    "-m pip check",
    "-m scripts.quality.install_markdownlint",
    "-m scripts.lakehouse.dbt_package_archive verify",
    "-m scripts.quality.install_sqlfluff",
    "-m scripts.quality.install_dvc",
    "-m scripts.quality.install_lint_tools",
    "--init --config .tflint.hcl",
    "-m pre_commit install",
    "-m scripts.quality.pre_push install-shim",
)


class Checkout:
    """A fake checkout with the install script, an ``.env.example``, a configured stand-in builder and a folder of stand-in tools."""

    def __init__(self, folder: Path, name: str = "checkout") -> None:
        self.root = folder / name
        (self.root / "scripts").mkdir(parents=True)
        shutil.copy(SCRIPT, self.root / "scripts" / "install.sh")
        (self.root / ".env.example").write_text("AWS_REGION=your-aws-region\n")
        (self.root / "pyproject.toml").write_text(f'[project]\nrequires-python = "=={python_version.version()}.*"\n')
        self.dist_script = folder / "dist_info.sh"
        self.dist_script.write_text(DIST_INFO_SCRIPT.replace("@MINOR@", python_version.version()))
        self.bin = folder / "bin"
        self.bin.mkdir()
        self.builder = folder / "builder" / PROJECT_PYTHON
        self.builder.parent.mkdir()
        (self.root / "config").mkdir()
        (self.root / BUILDER_CONFIG).write_text(f"{self.builder}\n")
        self.log = folder / "calls.log"
        self.temporary = folder / "tmp"
        self.temporary.mkdir()
        for name, text in {PROJECT_PYTHON: PROJECT_STAND_IN, "terraform": TERRAFORM_STAND_IN, "node": NODE_STAND_IN}.items():
            self.tool(name, text)
        for name, text in {"git": GIT, "aws": AWS, "session-manager-plugin": PLUGIN}.items():
            self.tool(name, printing(text))
        self.docker_app = folder / "Docker.app"
        self.docker_app.mkdir()
        (folder / "python_stand_in").write_text(PYTHON_STAND_IN)
        self.python_stand_in = folder / "python_stand_in"
        self.system = folder / "system"
        self.system.mkdir()
        self.later: list[Path] = []  # folders on PATH after the system programs
        for name in SYSTEM_PROGRAMS:
            found = shutil.which(name, path=f"/usr/bin{os.pathsep}/bin")
            check(found is not None, f"the system program {name} is missing")
            (self.system / name).symlink_to(found or name)

    def tool(self, name: str, text: str) -> None:
        """Write a stand-in tool on PATH; the project Python is the configured builder instead, which is on no PATH folder."""
        path = self.builder if name == PROJECT_PYTHON else self.bin / name
        path.write_text(text)
        path.chmod(0o755)

    def remove_tool(self, name: str) -> None:
        """Take the stand-in away; the run's PATH holds no other copy."""
        (self.builder if name == PROJECT_PYTHON else self.bin / name).unlink()

    def environment(
        self,
        fail_on: str = "",
        terraform: str = "1.16.1",
        node: str = "22.3.0",
        banner: str | None = None,
        break_on: str = "",
        home: str = "",
        lock: str = "lock A",
        builder_version: str = f"{python_version.version()}.7",
        kill_on: str = "",
        extra: dict[str, str] | None = None,
        interrupt_on: str = "",
        docker_app: bool = True,
    ) -> dict[str, str]:
        """The environment of a run: the stand-in tools on PATH and the settings the stand-ins read.

        ``docker_app`` false leaves ``HAI_DOCKER_APP`` unset, so the script looks for Docker as it does on a user's own host.
        """
        return {
            "INT_ON": interrupt_on,
            "REAL_PYTHON": sys.executable,
            "REAL_ROOT": str(ROOT),
            "DIST_SCRIPT": str(self.dist_script),
            "PATH": os.pathsep.join(map(str, [self.bin, self.system, *self.later])),
            "TMPDIR": str(self.temporary),
            "STAND_IN_LOG": str(self.log),
            "STAND_IN_PYTHON": str(self.python_stand_in),
            "PROJECT_MINOR": python_version.version(),
            "FAIL_ON": fail_on,
            "BREAK_ON": break_on,
            "KILL_ON": kill_on,
            "HOME_OVERRIDE": home,
            "LOCK_TEXT": f"{re.sub(r'[^a-z0-9]+', '-', lock.lower())}==1.0.0",
            "BUILDER_VERSION": builder_version,
            "TERRAFORM_BANNER": banner if banner is not None else f"Terraform v{terraform}",
            "NODE_VERSION": node,
            **({"HAI_DOCKER_APP": str(self.docker_app)} if docker_app else {}),
            **(extra or {}),
        }

    def run(
        self,
        fail_on: str = "",
        terraform: str = "1.16.1",
        node: str = "22.3.0",
        banner: str | None = None,
        break_on: str = "",
        home: str = "",
        lock: str = "lock A",
        builder_version: str = f"{python_version.version()}.7",
        kill_on: str = "",
        extra: dict[str, str] | None = None,
        interrupt_on: str = "",
        docker_app: bool = True,
    ) -> CompletedProcess[str]:
        """Run the script. The Terraform stand-in prints ``banner`` as its first line, by default the real form ``Terraform v<terraform>``."""
        environment = self.environment(fail_on, terraform, node, banner, break_on, home, lock, builder_version, kill_on, extra, interrupt_on, docker_app)
        return run_command("/bin/bash", ["scripts/install.sh"], cwd=self.root, env=environment, timeout=60)

    def calls(self) -> list[str]:
        return self.log.read_text().splitlines() if self.log.exists() else []


def test_a_first_install_runs_every_step_in_order_and_makes_the_env_file(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path)
    result = checkout.run()
    check(result.returncode == 0, f"a first install must succeed: {result.returncode}\n{result.stdout}\n{result.stderr}")
    calls = checkout.calls()
    check(calls[0] == f"{PROJECT_PYTHON} scripts/quality/install_tools.py", f"the configured builder must install the pinned tools first: {calls[:1]}")
    position = 0
    for expected in EXPECTED_STEPS:
        found = next((index for index, call in enumerate(calls) if index >= position and expected in call), None)
        check(found is not None, f"the step {expected!r} is missing or out of order in {calls}")
        position = (found or 0) + 1
    check((checkout.root / ".env").read_text() == "AWS_REGION=your-aws-region\n", "the script must copy .env.example to .env when .env is absent")
    check(not any(checkout.temporary.iterdir()), f"the script must remove its temporary folder: {list(checkout.temporary.iterdir())}")


def test_a_rerun_creates_nothing_again_and_never_overwrites_the_env_file(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path)
    check(checkout.run().returncode == 0, "the first install must succeed")
    (checkout.root / ".env").write_text("AWS_REGION=us-west-2\n")
    first = len(checkout.calls())
    result = checkout.run()
    check(result.returncode == 0, f"a rerun must succeed: {result.returncode}\n{result.stdout}\n{result.stderr}")
    check((checkout.root / ".env").read_text() == "AWS_REGION=us-west-2\n", "a rerun must never overwrite an existing .env")
    later = checkout.calls()[first:]
    check(not any("-m venv" in call for call in later), f"a rerun must not create the environment again: {later}")
    check(not any(checkout.temporary.iterdir()), "a rerun must remove its temporary folder")


def test_a_symbolic_link_named_env_is_not_replaced(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path)
    target = tmp_path / "elsewhere.env"
    target.write_text("AWS_REGION=us-west-2\n")
    (checkout.root / ".env").symlink_to(target)
    check(checkout.run().returncode == 0, "the install must succeed")
    check((checkout.root / ".env").is_symlink() and target.read_text() == "AWS_REGION=us-west-2\n", "an existing .env link must stay as it is")


def test_a_failed_step_stops_the_script_and_is_named(tmp_path: Path) -> None:
    for step, marker, later in (
        ("install_sqlfluff", "scripts.quality.install_sqlfluff", "scripts.quality.install_dvc"),
        ("pip install", "-m pip install", "-m pip check"),
        ("TFLint AWS ruleset", "--init --config .tflint.hcl", "pre_commit install"),
        ("install-shim", "install-shim", ""),
    ):
        folder = tmp_path / re.sub(r"\W", "_", step)
        folder.mkdir()
        checkout = Checkout(folder)
        result = checkout.run(fail_on=marker)
        check(result.returncode == 1, f"a failure in {step} must exit 1: {result.returncode}")
        output = result.stdout + result.stderr
        check(step in output and "FAILED" in output, f"the failure must name {step!r}: {output}")
        check(not later or not any(later in call for call in checkout.calls()), f"no step after {step} may run: {checkout.calls()}")
        check(not any(checkout.temporary.iterdir()), f"{step}: a failed run must remove its temporary folder")


def test_a_failed_step_leaves_the_env_file_alone(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path)
    (checkout.root / ".env").write_text("AWS_REGION=us-west-2\n")
    check(checkout.run(fail_on="install_dvc").returncode == 1, "the failure case must fail")
    check((checkout.root / ".env").read_text() == "AWS_REGION=us-west-2\n", "a failed run must not touch .env")


def test_missing_or_old_prerequisites_are_all_named_before_any_step(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path)
    for name in ("terraform", "aws", PROJECT_PYTHON):
        checkout.remove_tool(name)
    checkout.docker_app.rmdir()
    result = checkout.run(node="20.1.0")
    check(result.returncode == 1, f"missing prerequisites must exit 1: {result.returncode}")
    output = result.stdout + result.stderr
    for name in ("the Python builder", "terraform", "aws", "Docker Desktop", "node"):
        check(name in output, f"{name} must be named as missing: {output}")
    check(checkout.calls() == [], f"no step may run before the prerequisites pass: {checkout.calls()}")
    check(not (checkout.root / ".env").exists(), "no .env may be made before the prerequisites pass")


def test_a_release_of_the_pinned_terraform_minor_from_its_pinned_patch_on_is_accepted(tmp_path: Path) -> None:
    """The stacks require ``~> 1.16.1``, which 1.16.1 and any later 1.16 release meets. The patch is decimal: 08 is eight, not a bad octal."""
    for banner in ("Terraform v1.16.1", "Terraform v1.16.4", "Terraform v1.16.08", "Terraform v1.16.9", "Terraform v1.16.10"):
        checkout = Checkout(tmp_path / banner.replace(" ", "_"))
        result = checkout.run(banner=banner)
        check(result.returncode == 0, f"{banner} meets ~> 1.16.1: {result.returncode} {result.stdout + result.stderr}")
        check("value too great" not in result.stderr, f"{banner} must not be read as octal: {result.stderr}")


def test_another_terraform_release_or_output_is_refused_and_named(tmp_path: Path) -> None:
    """Only the full ``Terraform v<major>.<minor>.<patch>`` banner counts: a bare version, a prerelease and a partial or longer version are refused."""
    for banner in ("Terraform v1.15.0", "Terraform v1.16.0", "Terraform v1.17.0", "1.16.4", "Terraform v1.16.5-rc1", "Terraform v1.16", "Terraform v1.16.4.1"):
        checkout = Checkout(tmp_path / banner.replace(" ", "_"))
        result = checkout.run(banner=banner)
        output = result.stdout + result.stderr
        check(
            result.returncode == 1 and "terraform 1.16.1 or a later 1.16 release" in output, f"{banner} must be refused and named: {result.returncode} {output}"
        )
        check(checkout.calls() == [], f"no step may run with {banner}")


def test_a_later_session_manager_plugin_is_accepted(tmp_path: Path) -> None:
    """Each part of the version counts as a number: 1.2.1000.0 is later than 1.2.764.0, and so are a later minor and a later major release."""
    for version in ("1.2.936.0", "1.2.1000.0", "1.3.0.0", "2.0.1.0"):
        checkout = Checkout(tmp_path / version)
        checkout.tool("session-manager-plugin", printing(version))
        result = checkout.run()
        check(result.returncode == 0, f"{version} is later than 1.2.764.0: {result.returncode} {result.stdout + result.stderr}")


PROBLEMS = {
    "no session-manager-plugin": ("session-manager-plugin", None, "session-manager-plugin"),
    "a failing session-manager-plugin": ("session-manager-plugin", printing(PLUGIN, 42), "session-manager-plugin"),
    "a session-manager-plugin that does not sign its data channel": ("session-manager-plugin", printing("1.2.707.0"), "session-manager-plugin 1.2.764.0"),
    "an unreadable session-manager-plugin": ("session-manager-plugin", printing("not a version"), "session-manager-plugin 1.2.764.0"),
    "AWS CLI v1": ("aws", printing("aws-cli/1.27.0 Python/3.9.6 Darwin/23.0.0 botocore/1.29.0"), "AWS CLI v2"),
    "a failing aws": ("aws", printing(AWS, 42), "aws"),
    "an old Git": ("git", printing("git version 2.53.9"), "Git 2.54"),
    "a failing Git": ("git", printing(GIT, 42), "git"),
    "an unreadable Git": ("git", printing("not a version"), "git"),
    "a failing Terraform": ("terraform", printing("Terraform v1.16.1", 42), "terraform"),
    "a failing Node": ("node", printing("v22.3.0", 42), "node"),
    "an old Python": (PROJECT_PYTHON, printing(f"Python 3.{int(python_version.version()[2:]) - 1}.9"), "the Python builder"),
    "a failing Python": (PROJECT_PYTHON, printing(f"Python {python_version.version()}.7", 42), "the Python builder"),
    "a Python of the project minor with no patch number": (PROJECT_PYTHON, printing(f"Python {python_version.version()}.invalid"), "the Python builder"),
}


def test_each_prerequisite_problem_is_named_before_any_step(tmp_path: Path) -> None:
    for number, (case, (tool, stand_in, named)) in enumerate(PROBLEMS.items()):
        folder = tmp_path / f"case{number}"
        folder.mkdir()
        checkout = Checkout(folder)
        if stand_in is None:
            checkout.remove_tool(tool)
        else:
            checkout.tool(tool, stand_in)
        result = checkout.run()
        output = result.stdout + result.stderr
        check(result.returncode == 1, f"{case}: it must exit 1: {result.returncode} {output!r}")
        check("missing prerequisites" in output and named in output, f"{case}: the message must name {named!r}: {output!r}")
        check(checkout.calls() == [], f"{case}: no step may run: {checkout.calls()}")
        check(not (checkout.root / ".env").exists() and not any(checkout.temporary.iterdir()), f"{case}: nothing may be created")


def test_several_prerequisite_problems_are_all_named_at_once(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path)
    checkout.remove_tool("session-manager-plugin")
    checkout.tool("git", printing("git version 2.40.0"))
    checkout.tool("aws", printing("aws-cli/1.2.3"))
    checkout.tool("terraform", printing("Terraform v1.16.1", 42))
    result = checkout.run()
    output = result.stdout + result.stderr
    for named in ("session-manager-plugin", "Git 2.54", "AWS CLI v2", "terraform"):
        check(named in output, f"{named!r} must be named in one message: {output!r}")


def test_a_lock_file_that_git_lfs_did_not_fetch_is_named_with_its_fix_before_any_step(tmp_path: Path) -> None:
    """Git LFS can be installed and not set up: the clone then holds a pointer file in place of ``uv.lock``."""
    checkout = Checkout(tmp_path)
    lock = checkout.root / "uv.lock"
    lock.write_text(f"version https://git-lfs.github.com/spec/v1\noid sha256:{'0' * 64}\nsize 1\n")
    result = checkout.run()
    output = result.stdout + result.stderr
    check(result.returncode == 1 and "missing prerequisites" in output, f"a pointer file must stop the install: {result.returncode} {output!r}")
    check("git lfs install" in output and "git lfs pull" in output, f"the message must name the two commands: {output!r}")
    check(checkout.calls() == [] and not (checkout.root / ".env").exists(), f"no step may run: {checkout.calls()}")
    lock.write_text("version = 1\nrevision = 5\n")
    check(checkout.run().returncode == 0, "the fetched lock file must install")


def test_only_a_macos_host_needs_the_docker_desktop_folder(tmp_path: Path) -> None:
    for system in ("Linux", "Darwin"):
        folder = tmp_path / system
        folder.mkdir()
        checkout = Checkout(folder)
        script = checkout.root / "scripts" / "install.sh"
        script.write_text(script.read_text().replace("/Applications/Docker.app", str(folder / "absent" / "Docker.app")))
        checkout.tool("uname", printing(system))
        result = checkout.run(docker_app=False)
        output = result.stdout + result.stderr
        if system == "Linux":
            check(result.returncode == 0, f"a Linux host has no Docker Desktop folder and must install: {result.returncode} {output!r}")
            check("Docker is not checked on this host" in output, f"the script must say that it did not check Docker: {output!r}")
        else:
            check(result.returncode == 1 and "Docker Desktop (not found at" in output, f"a macOS host needs Docker Desktop: {result.returncode} {output!r}")
            check(checkout.calls() == [], f"no step may run: {checkout.calls()}")


def test_newer_and_vendor_versions_pass(tmp_path: Path) -> None:
    for number, git in enumerate(("git version 2.54.0", "git version 2.54.1 (Apple Git-155)", "git version 2.100.0", "git version 3.0.0")):
        folder = tmp_path / f"git{number}"
        folder.mkdir()
        checkout = Checkout(folder)
        checkout.tool("git", printing(git))
        result = checkout.run()
        check(result.returncode == 0, f"{git!r} must pass: {result.returncode} {result.stdout + result.stderr}")


def test_the_git_minimum_is_the_one_the_push_gate_requires() -> None:
    gate = re.search(r"^MINIMUM_GIT = \((\d+), (\d+)\)", (ROOT / "scripts" / "quality" / "pre_push.py").read_text(), re.MULTILINE)
    script = re.search(r'^git_minimum="(\d+)\.(\d+)"', SCRIPT.read_text(), re.MULTILINE)
    check(gate is not None and script is not None, "both files must name the Git minimum")
    check(gate is not None and script is not None and gate.groups() == script.groups(), f"the install script and pre_push.py must agree: {script} {gate}")


def test_the_readme_prerequisites_name_what_the_script_checks() -> None:
    line = next(line for line in (ROOT / "README.md").read_text().splitlines() if line.startswith("Prerequisites:"))
    for named in (
        "Git 2.54 or later",
        "AWS CLI v2",
        "Session Manager plugin",
        "Terraform 1.16.1",
        "Node.js 22 or later",
        "Docker Desktop",
        f"Python {python_version.version()}",
    ):
        check(named in line, f"the README prerequisites must name {named!r}: {line}")


def test_the_dbt_archive_is_fetched_only_when_its_verification_fails(tmp_path: Path) -> None:
    (tmp_path / "ok").mkdir()
    first = Checkout(tmp_path / "ok")
    check(first.run().returncode == 0, "the first install must succeed")
    check(not any("dbt_package_archive fetch" in call for call in first.calls()), "a verified archive must not be fetched again")

    folder = tmp_path / "fetch"
    folder.mkdir()
    checkout = Checkout(folder)
    result = checkout.run(fail_on="dbt_package_archive verify")
    check(result.returncode == 0, f"a failed verification followed by a good fetch must succeed: {result.returncode} {result.stdout + result.stderr}")
    calls = checkout.calls()
    verify = next(index for index, call in enumerate(calls) if "dbt_package_archive verify" in call)
    fetch = next(index for index, call in enumerate(calls) if "dbt_package_archive fetch" in call)
    check(verify < fetch, f"the fetch must follow the failed verification: {calls}")
    check(
        any("install_sqlfluff" in call for call in calls[fetch:]) and any("install-shim" in call for call in calls[fetch:]),
        "the steps after the fetch must run, the SQLFluff step that reads the archive among them",
    )

    folder = tmp_path / "both"
    folder.mkdir()
    checkout = Checkout(folder)
    result = checkout.run(fail_on="dbt_package_archive")
    output = result.stdout + result.stderr
    check(result.returncode == 1, f"a failed verification and a failed fetch must exit 1: {result.returncode}")
    check("FAILED at step 8 of 15 (dbt package archive)" in output, f"the failure must name the archive step: {output}")
    calls = checkout.calls()
    check(any("dbt_package_archive fetch" in call for call in calls), f"the fetch must have run: {calls}")
    check(not any("install_sqlfluff" in call or "install-shim" in call for call in calls), f"no later step may run: {calls}")
    check(not any(checkout.temporary.iterdir()), "the temporary folder must be removed")


def test_the_install_script_reached_through_a_symbolic_link_installs_its_own_checkout(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path)
    tools = tmp_path / "tools"
    tools.mkdir()
    (tools / "link").symlink_to(Path("..") / "checkout" / "scripts" / "install.sh")
    environment = {
        "PATH": f"{checkout.bin}{os.pathsep}{checkout.system}",
        "TMPDIR": str(checkout.temporary),
        "STAND_IN_LOG": str(checkout.log),
        "STAND_IN_PYTHON": str(checkout.python_stand_in),
        "PROJECT_MINOR": python_version.version(),
        "FAIL_ON": "",
        "INT_ON": "",
        "REAL_PYTHON": sys.executable,
        "REAL_ROOT": str(ROOT),
        "DIST_SCRIPT": str(checkout.dist_script),
        "LOCK_TEXT": "lock-a==1.0.0",
        "BUILDER_VERSION": f"{python_version.version()}.7",
        "TERRAFORM_BANNER": "Terraform v1.16.1",
        "NODE_VERSION": "22.3.0",
        "HAI_DOCKER_APP": str(checkout.docker_app),
    }
    result = run_command("/bin/bash", ["./link"], cwd=tools, env=environment, timeout=60)
    check(result.returncode == 0, f"a linked install must succeed: {result.returncode} {result.stdout + result.stderr}")
    check((checkout.root / ".venv" / "bin" / "python").exists() and (checkout.root / ".env").exists(), "the target checkout must be the one installed")
    check(not (tools / ".venv").exists() and not (tools / ".env").exists() and not (tmp_path / ".venv").exists(), "nothing may be installed beside the link")


def test_standalone_install_stops_at_each_failure_and_never_runs_full_setup(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path)
    checkout.remove_tool("aws")
    tool = checkout.root / ".tools" / "bin" / "tflint"
    tool.parent.mkdir(parents=True)
    tool.write_text(PYTHON_STAND_IN)
    tool.chmod(0o755)
    env = checkout.environment()

    def native() -> CompletedProcess[str]:
        return run_command("/bin/bash", ["scripts/install.sh", "--native-only"], cwd=checkout.root, env=env, timeout=60)

    expected = [f"{PROJECT_PYTHON} scripts/quality/install_tools.py", "--init --config .tflint.hcl"]
    for failure in ("install_tools.py", "--init", "", ""):
        checkout.log.write_text("")
        env["FAIL_ON"] = failure
        result = native()
        check((result.returncode == 0) == (not failure), f"unexpected native install status for {failure}: {result.stderr}")
        check(checkout.calls() == (expected[:1] if failure == "install_tools.py" else expected), f"wrong native commands: {checkout.calls()}")
    checkout.log.write_text("")
    extra = run_command("/bin/bash", ["scripts/install.sh", "--native-only", "extra"], cwd=checkout.root, env=env, timeout=60)
    unknown = run_command("/bin/bash", ["scripts/install.sh", "--native"], cwd=checkout.root, env=env, timeout=60)
    check(extra.returncode == unknown.returncode == 2 and not checkout.calls(), "unexpected arguments started the installer")
    checkout.remove_tool(PROJECT_PYTHON)
    check(native().returncode != 0 and not checkout.calls(), "missing builder started a step")
    check(not (checkout.root / ".env").exists() and not (checkout.root / ".venv").exists(), "native install changed the Python environment")
    checkout.tool(PROJECT_PYTHON, PROJECT_STAND_IN)
    venv = checkout.root / ".venv"
    for name, make in (("an empty folder", venv.mkdir), ("a file", lambda: venv.write_text("not an environment\n"))):
        make()
        checkout.log.write_text("")
        env["FAIL_ON"] = ""
        result = native()
        check(
            result.returncode == 0 and checkout.calls() == expected,
            f"an existing .venv ({name}) must not stop the native install: {result.stdout + result.stderr}",
        )
        check(venv.exists() and not venv.is_symlink(), f"the native install must leave .venv ({name}) alone")
        if venv.is_dir():
            venv.rmdir()
        else:
            venv.unlink()


def environment_python(folder: Path, reports: str, exit_code: int = 0) -> Path:
    """An environment folder whose python reports ``reports`` for ``--version`` (exiting ``exit_code``) and records any other call as ``old-venv``."""
    python = folder / "bin" / "python"
    python.parent.mkdir(parents=True)
    python.write_text(
        f'#!/bin/bash\nif [ "$1" = "--version" ]; then echo "{reports}"; exit {exit_code}; fi\n'
        '[ "$1" = "-I" ] && exec /bin/sh "$DIST_SCRIPT" "$0" "$@"\n'
        'printf "old-venv %s\\n" "$*" >> "$STAND_IN_LOG"\nexit 0\n'
    )
    python.chmod(0o755)
    (folder / "old_marker").write_text("made by another Python\n")
    return python


OTHER = f"3.{int(python_version.version()[2:]) - 1}"


def tree(folder: Path) -> dict[str, bytes | str]:
    """Every file's bytes and every link's target under ``folder``."""
    return {
        str(path.relative_to(folder)): (f"-> {os.readlink(path)}" if path.is_symlink() else path.read_bytes())
        for path in sorted(folder.rglob("*"))
        if path.is_symlink() or path.is_file()
    }


def state(checkout: Checkout) -> dict[str, bytes | str]:
    """The .venv link (or folder) and every environment folder: each file's bytes and each link's target."""
    found = tree(checkout.root / ".venvs") if (checkout.root / ".venvs").is_dir() else {}
    venv = checkout.root / ".venv"
    if venv.is_symlink():
        found[".venv"] = f"-> {os.readlink(venv)}"
    elif venv.exists():
        found |= {f".venv/{name}": data for name, data in tree(venv).items()}
    return found


def linked(checkout: Checkout) -> Path:
    """The environment folder .venv links to."""
    venv = checkout.root / ".venv"
    check(venv.is_symlink(), f".venv must be a link: {sorted(state(checkout))}")
    return checkout.root / os.readlink(venv)


def environments(checkout: Checkout) -> list[str]:
    folder = checkout.root / ".venvs"
    return sorted(path.name for path in folder.iterdir()) if folder.is_dir() else []


def builds(checkout: Checkout) -> list[str]:
    """The folders the builder made, in order."""
    prefix = f"{PROJECT_PYTHON} -m venv "
    return [call.removeprefix(prefix) for call in checkout.calls() if call.startswith(prefix)]


def activated(venv: Path) -> str:
    """VIRTUAL_ENV after sourcing the environment's activate script in a shell."""
    result = run_command("/bin/sh", ["-c", '. "$ACTIVATE" && printf %s "$VIRTUAL_ENV"'], env={**os.environ, "ACTIVATE": str(venv / "bin/activate")}, timeout=30)
    check(result.returncode == 0, f"sourcing {venv}/bin/activate must work: {result.stderr}")
    return result.stdout


def test_a_venv_folder_is_named_with_the_command_that_moves_it_and_kept(tmp_path: Path) -> None:
    """A .venv folder (an install from before environments were linked) cannot be switched by one rename: it is named with the command that moves it, it
    stays byte for byte and nothing runs."""
    checkout = Checkout(tmp_path)
    environment_python(checkout.root / ".venv", f"Python {OTHER}.99")
    before = state(checkout)
    result = checkout.run()
    output = result.stdout + result.stderr
    check(result.returncode == 1 and "missing prerequisites" in output and ".venv (a folder, not a link" in output and "upgrade_environments" in output, output)
    check(state(checkout) == before and checkout.calls() == [], f"nothing may change or run: {checkout.calls()}")


def test_a_linked_environment_of_another_python_is_refused_before_any_change(tmp_path: Path) -> None:
    """A linked worktree's .venv belongs to the main checkout: the installer names it and changes nothing there or here."""
    checkout = Checkout(tmp_path)
    target = tmp_path / "main_checkout_venv"
    python = environment_python(target, f"Python {OTHER}.99")
    (checkout.root / ".venv").symlink_to(target)
    result = checkout.run()
    output = result.stdout + result.stderr
    check(result.returncode == 1 and "missing prerequisites" in output and ".venv" in output, f"a stale linked environment must be refused: {output}")
    check(checkout.calls() == [], f"no step may run: {checkout.calls()}")
    check((checkout.root / ".venv").is_symlink() and python.exists() and (target / "old_marker").exists(), "the link and its environment must stay as they are")
    check(not (checkout.root / ".env").exists(), "nothing may be created")


def test_a_linked_environment_of_the_project_python_is_used_as_it_is(tmp_path: Path) -> None:
    """A .venv that links elsewhere belongs to its owner: when it is current it runs the later steps, but nothing is built or installed into it."""
    checkout = Checkout(tmp_path)
    target = tmp_path / "main_checkout_venv"
    environment_python(target, f"Python {python_version.version()}.3")
    (target / "pyvenv.cfg").write_text(f"home = {tmp_path / 'base_python'}\n")
    (site_packages(target) / "lock_a-1.0.0.dist-info").mkdir(parents=True)
    (checkout.root / ".venv").symlink_to(target)
    before = tree(target)
    result = checkout.run()
    calls = checkout.calls()
    check(result.returncode == 0, f"a current linked environment must pass: {result.returncode} {result.stdout + result.stderr}")
    check(not builds(checkout) and not any("-m pip install" in call for call in calls), f"nothing may be built or installed into it: {calls}")
    check(any(call.startswith("old-venv ") and "-m pip check" in call for call in calls), f"the steps must run on the linked environment: {calls}")
    check(tree(target) == before and os.readlink(checkout.root / ".venv") == str(target), "the link and its environment must stay as they are")


def test_a_venv_that_is_not_a_folder_or_a_link_is_refused_and_kept(tmp_path: Path) -> None:
    """Only a link is used: a regular file named .venv is the owner's, so the installer refuses it and deletes nothing."""
    checkout = Checkout(tmp_path)
    (checkout.root / ".venv").write_text("synthetic ordinary file\n")
    result = checkout.run()
    output = result.stdout + result.stderr
    check(result.returncode == 1 and "missing prerequisites" in output and ".venv (not a folder or a link" in output, f"the file must be refused: {output}")
    check((checkout.root / ".venv").read_text() == "synthetic ordinary file\n", "the file must stay as it was")
    check(checkout.calls() == [] and not (checkout.root / ".env").exists(), f"nothing may run or be made: {checkout.calls()}")


def test_a_new_environment_that_does_not_run_the_project_python_stops_before_any_install(tmp_path: Path) -> None:
    """The interpreter that runs every later step is checked after it is made: a builder whose venv runs another Python stops the install."""
    checkout = Checkout(tmp_path)
    (checkout.python_stand_in).write_text(PYTHON_STAND_IN.replace("$PROJECT_MINOR", OTHER))
    result = checkout.run()
    output = result.stdout + result.stderr
    calls = checkout.calls()
    check(result.returncode == 1, f"an environment of another Python must stop the install: {result.returncode} {output}")
    check("FAILED at step 3 of 15 (virtual environment)" in output, f"the environment step must be named: {output}")
    check(f"the new .venv runs Python {OTHER}, not Python {python_version.version()}" in output, f"the version found must be named: {output}")
    check(not any("-m pip" in call for call in calls) and not environments(checkout), f"no install may run on it and it is removed: {calls}")


def test_the_environment_is_built_at_its_final_path_and_venv_links_to_it(tmp_path: Path) -> None:
    """Register probes (apostrophe, RECORD, activate): nothing is moved or rewritten after the build, so every path venv and pip wrote is the folder .venv
    links to, even in a checkout whose path holds an apostrophe."""
    checkout = Checkout(tmp_path, "it's checkout")
    result = checkout.run()
    check(result.returncode == 0, f"the install must succeed: {result.returncode} {result.stdout + result.stderr}")
    folder = linked(checkout)
    check(re.fullmatch(r"py\d+-[0-9a-f]{16}", folder.name) is not None and folder.parent == checkout.root / ".venvs", f"the folder: {folder}")
    check(builds(checkout) == [str(folder)], f"the configured builder must build exactly the final folder: {checkout.calls()}")
    check((folder / "bin/pip").read_text() == f"#!{folder}/bin/python\n", f"pip names its own folder: {(folder / 'bin/pip').read_text()!r}")
    record = run_command("/bin/sh", ["-c", 'cksum < "$PIP_FILE"'], env={**os.environ, "PIP_FILE": str(folder / "bin/pip")}, timeout=30).stdout
    check(record == (folder / "pip.record").read_text(), "the recorded checksum of pip must match its bytes")
    check(activated(checkout.root / ".venv") == str(folder) and folder.is_dir(), f"activate names {activated(checkout.root / '.venv')}")
    check(environments(checkout) == [folder.name], f"one environment folder: {environments(checkout)}")


def test_a_rerun_with_the_same_inputs_builds_and_installs_nothing(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path)
    check(checkout.run().returncode == 0, "the first install must succeed")
    before, first = state(checkout), len(checkout.calls())
    result = checkout.run()
    later = checkout.calls()[first:]
    check(result.returncode == 0, f"a rerun must succeed: {result.stdout + result.stderr}")
    check(state(checkout) == before, "a rerun must change no environment")
    check(not any("-m venv" in call or "-m pip install" in call for call in later), f"nothing may be built or installed again: {later}")


def test_new_inputs_build_a_new_folder_switch_the_link_and_keep_the_old_one(tmp_path: Path) -> None:
    """A new lock is a new input: a new folder is built, .venv switches to it, activate names an existing folder and the old folder is removed by the
    last thing the run does, after every later step has succeeded, only lists. Nothing removes the old folder (owner decision A, Dec 11 2026, rule 42)."""
    checkout = Checkout(tmp_path)
    check(checkout.run().returncode == 0, "the first install must succeed")
    old = linked(checkout)
    result = checkout.run(lock="lock B")
    new = linked(checkout)
    check(result.returncode == 0 and new != old and builds(checkout)[-1] == str(new), f"a new folder must be built: {result.stdout + result.stderr}")
    check(sorted(environments(checkout)) == sorted([old.name, new.name]), f"the old folder stays beside the new one: {environments(checkout)}")
    check(activated(checkout.root / ".venv") == str(new), "activate must name the new folder")
    result = checkout.run(builder_version=f"{python_version.version()}.8", lock="lock B")
    check(result.returncode == 0 and linked(checkout) not in {old, new}, "a builder patch release is a new input too")


STEPS = {"build": "-m venv", "install": "-m pip install", "verify": "-m pip check", "switch": ""}


def test_a_failure_at_any_step_leaves_the_old_link_and_folder_byte_for_byte(tmp_path: Path) -> None:
    """The switch fails inside the helper that the builder runs (its stand-in exits 1 for ``--switch``): the same guarantee as every earlier step."""
    for number, (step, marker) in enumerate(STEPS.items()):
        folder = tmp_path / f"case{number}"
        folder.mkdir()
        checkout = Checkout(folder)
        check(checkout.run().returncode == 0, f"{step}: the first install must succeed")
        old = linked(checkout)
        before = state(checkout)
        result = checkout.run(lock="lock B", fail_on=marker, extra={"FAIL_SWITCH": "x"} if step == "switch" else None)
        output = result.stdout + result.stderr
        check(result.returncode == 1 and "FAILED at step" in output, f"{step}: the failure must stop the install: {result.returncode} {output}")
        check(state(checkout) == before and linked(checkout) == old, f"{step}: the old link and folder must stay byte for byte: {sorted(state(checkout))}")
        check(not [name for name in os.listdir(checkout.root) if name.startswith(".venv.switch")], f"{step}: no new link may stay")


def test_the_switch_uses_neither_mv_nor_ln_so_no_platform_flag_can_break_it(tmp_path: Path) -> None:
    """Register finding 1: ``mv -h`` is BSD only. Stand-ins that fail whatever they are given (GNU's ``mv`` has no ``-h``) and a ``ln`` that fails too:
    the first install and a switch of an existing link still succeed, because one Python helper makes the link."""
    checkout = Checkout(tmp_path)
    for name in ("mv", "ln"):
        checkout.tool(name, "#!/bin/bash\necho \"$0: invalid option -- 'h'\" >&2\nexit 1\n")
    first = checkout.run()
    check(first.returncode == 0, f"a first install must not need mv or ln: {first.returncode} {first.stdout + first.stderr}")
    old = linked(checkout)
    second = checkout.run(lock="lock B")
    check(second.returncode == 0 and linked(checkout) != old, f"a switch must not need mv or ln: {second.returncode} {second.stdout + second.stderr}")
    check(not [name for name in os.listdir(checkout.root) if name.startswith(".venv.switch")], f"no new link may stay: {os.listdir(checkout.root)}")


def old_and_new_after(tmp_path: Path, fail_on: str = "", kill_on: str = "", interrupt_on: str = "") -> tuple[Checkout, Path, Path, CompletedProcess[str]]:
    """A first install, then a run with new inputs that the case stops after the switch."""
    checkout = Checkout(tmp_path)
    check(checkout.run().returncode == 0, "the first install must succeed")
    old = linked(checkout)
    result = checkout.run(lock="lock B", fail_on=fail_on, kill_on=kill_on, interrupt_on=interrupt_on)
    return checkout, old, linked(checkout), result


def test_a_failure_after_the_switch_puts_the_old_link_back_and_removes_only_the_new_folder(tmp_path: Path) -> None:
    """Register M5 / b949687 finding 1: a lint-tool step that fails after the switch rolls back .venv via its journal, keeps the old folder intact and
    removes only the unconfirmed new folder, so the next whole run succeeds and builds beside the old folder."""
    checkout, old, new, result = old_and_new_after(tmp_path, fail_on="scripts.quality.install_lint_tools")
    output = result.stdout + result.stderr
    check(result.returncode == 1 and "FAILED at step 11 of 15 (install_lint_tools)" in output, f"the later step must fail: {output}")
    check(
        new == old and (old / "bin/python").exists() and environments(checkout) == [old.name],
        f"the old link is back and only the unconfirmed new folder is removed: {environments(checkout)}",
    )
    check(not (checkout.root / ".venv.switch-journal").exists(), "the switch journal is cleaned up on rollback")
    check(activated(checkout.root / ".venv") == str(old), "activate names the folder .venv links to")
    again = checkout.run(lock="lock B")
    check(
        again.returncode == 0 and linked(checkout) != old and len(environments(checkout)) == 2,
        f"the next run builds beside the old folder: {environments(checkout)}",
    )


def test_an_interrupt_after_the_switch_restores_the_old_link_and_a_kill_leaves_both_folders_whole(tmp_path: Path) -> None:
    """Register M5 / b949687 finding 1: SIGINT after the rename rolls back .venv to the old folder and removes only the unconfirmed new folder. An end by
    KILL runs no handler: .venv stays on the new folder, which is whole, and the old folder is in place."""
    marker = "-m scripts.quality.install_markdownlint"
    for number, how in enumerate(("interrupt", "kill")):
        folder = tmp_path / f"case{number}"
        folder.mkdir()
        checkout, old, new, result = old_and_new_after(folder, interrupt_on=marker if how == "interrupt" else "", kill_on=marker if how == "kill" else "")
        check(result.returncode != 0, f"{how}: the run must end: {result.returncode} {result.stdout + result.stderr}")
        check(new == old if how == "interrupt" else new != old, f"{how}: the link is restored by an interrupt and, after a kill, on the new folder: {new}")
        expected_count = 1 if how == "interrupt" else 2
        check((new / "bin/python").exists() and old.is_dir() and len(environments(checkout)) == expected_count, f"{how}: {environments(checkout)}")
        check(activated(checkout.root / ".venv") == str(new), f"{how}: activate must name the folder .venv links to")
        check(not any(checkout.temporary.iterdir()) or how == "kill", f"{how}: the temporary folder must be removed")


def test_an_interrupt_before_the_switch_removes_the_new_folder_and_keeps_the_old_link_and_folder(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path)
    check(checkout.run().returncode == 0, "the first install must succeed")
    before = state(checkout)
    result = checkout.run(lock="lock B", interrupt_on="-m pip install")
    check(result.returncode != 0, f"the interrupt must end the run: {result.returncode}")
    check(state(checkout) == before, f"the old link and folder stay byte for byte and the half-built folder is removed: {sorted(state(checkout))}")
    check(not any(checkout.temporary.iterdir()), "the temporary folder must be removed")


def test_a_locked_package_missing_from_the_linked_environment_is_rebuilt_in_a_new_folder(tmp_path: Path) -> None:
    """Register finding 5: a rerun whose linked environment lacks a locked package (or holds another version, or an extra package) is not current: it
    builds the next generation of the same key, switches to it and, when the run is whole, removes the old one. Nothing wrong and a pip of its own change
    nothing."""
    checkout = Checkout(tmp_path)
    check(checkout.run().returncode == 0, "the first install must succeed")
    (site_packages(linked(checkout)) / "pip-26.0.dist-info").mkdir()
    before = state(checkout)
    check(checkout.run().returncode == 0 and state(checkout) == before and len(builds(checkout)) == 1, "a current environment with its own pip changes nothing")
    for number, problem in enumerate(("missing", "version", "extra")):
        old = linked(checkout)
        leaf = site_packages(old) / "lock_a-1.0.0.dist-info"
        if problem == "missing":
            shutil.rmtree(leaf)
        elif problem == "version":
            leaf.rename(leaf.with_name("lock_a-0.0.1.dist-info"))
        else:
            (site_packages(old) / "unlocked_extra-1.0.dist-info").mkdir()
        result = checkout.run()
        new = linked(checkout)
        check(result.returncode == 0 and new != old, f"{problem}: a new environment must be built: {result.stdout + result.stderr}")
        check(
            re.fullmatch(r"py\d+-[0-9a-f]{16}(-r\d+)?", new.name) is not None and len(builds(checkout)) == number + 2,
            f"{problem}: {new.name} {builds(checkout)}",
        )
        check((site_packages(new) / "lock_a-1.0.0.dist-info").is_dir(), f"{problem}: the locked package is installed in the new folder")
        check(old.name in environments(checkout) and new.name in environments(checkout), f"{problem}: the old folder stays: {environments(checkout)}")


def site_packages(folder: Path) -> Path:
    return folder / "lib" / f"python{python_version.version()}" / "site-packages"


def worktree_of(owner: Checkout, tmp_path: Path) -> Checkout:
    """A linked worktree of ``owner``: its ``.git`` is a file naming a folder under ``worktrees`` and its ``.venv`` and ``.tools`` link to the owner's."""
    wt = Checkout(tmp_path / "wt_folder", "linked worktree")
    (wt.root / ".git").write_text(f"gitdir: {owner.root}/.git/worktrees/linked_worktree\n")
    (wt.root / ".venv").symlink_to(owner.root / ".venv")
    (owner.root / ".tools").mkdir(exist_ok=True)
    (wt.root / ".tools").symlink_to(owner.root / ".tools")
    return wt


def owner_state(owner: Checkout) -> dict[str, bytes | str]:
    return state(owner) | {f".tools/{name}": data for name, data in tree(owner.root / ".tools").items()}


def test_a_linked_worktree_builds_switches_and_removes_nothing_and_uses_the_owner_environment_read_only(tmp_path: Path) -> None:
    """Register finding 4: from a linked worktree the install builds nothing, switches nothing, removes nothing and installs no tool in the owner
    checkout's .venv, .venvs or .tools; a current environment is used (the installers that read it run), and a missing or not current one stops with
    a named error and no step after it."""
    owner = Checkout(tmp_path, "owner")
    check(owner.run().returncode == 0, "the owner installs first")
    (owner.root / ".tools").mkdir(exist_ok=True)
    (owner.root / ".tools" / "marker").write_text("owner tool\n")
    wt = worktree_of(owner, tmp_path)
    before, calls = owner_state(owner), len(owner.calls())
    result = wt.run()
    output = result.stdout + result.stderr
    check(result.returncode == 0, f"a current environment is used from a worktree: {result.returncode} {output}")
    forbidden = ("-m venv", "pip install", "install_tools.py", "install_markdownlint", "--init")
    check(not any(marker in call for call in wt.calls() for marker in forbidden), f"nothing may be built or installed from a worktree: {wt.calls()}")
    check(owner_state(owner) == before and len(owner.calls()) == calls, "the owner's .venv, .venvs and .tools must not change")
    stale = wt.run(lock="lock B")
    output = stale.stdout + stale.stderr
    check(stale.returncode == 1 and "linked worktree" in output and "not current" in output, f"a not current environment is named: {output}")
    check(owner_state(owner) == before and not any("pip install" in call or "-m venv" in call for call in wt.calls()), "still nothing may change")
    (owner.root / ".venv").unlink()
    gone = wt.run()
    check(gone.returncode == 1 and "linked worktree" in gone.stdout + gone.stderr, f"a missing owner environment is named: {gone.stdout + gone.stderr}")


def test_a_linked_worktree_keeps_the_pre_commit_cache_inside_the_worktree(tmp_path: Path) -> None:
    """Register finding 4: pre-commit's store (PRE_COMMIT_HOME) is made by the hook step. In a linked worktree it is a folder of the worktree, resolved to
    its real path before use; the owner checkout's ``.tools`` (which the worktree's ``.tools`` links to) never receives it."""
    owner = Checkout(tmp_path, "owner")
    check(owner.run().returncode == 0, "the owner installs first")
    wt = worktree_of(owner, tmp_path)
    before = owner_state(owner)
    result = wt.run()
    check(result.returncode == 0, f"{result.returncode} {result.stdout + result.stderr}")
    check(owner_state(owner) == before, "the owner checkout's .venv, .venvs and .tools must not change")
    store = wt.root / ".pre_commit_cache"
    check(
        store.is_dir() and not store.is_symlink() and "store used from" in (store / "db.db").read_text(),
        f"the store is in the worktree: {sorted(wt.root.iterdir())}",
    )


def test_a_pre_commit_cache_that_links_out_of_the_worktree_is_refused_before_the_hook_step_writes_anything(tmp_path: Path) -> None:
    """The cache path is resolved first: a link at it that leads into the owner's ``.tools`` (or anywhere outside the worktree) stops the install, and no
    file is written there."""
    owner = Checkout(tmp_path, "owner")
    check(owner.run().returncode == 0, "the owner installs first")
    wt = worktree_of(owner, tmp_path)
    (wt.root / ".pre_commit_cache").symlink_to(owner.root / ".tools" / "pre_commit_cache")
    before = owner_state(owner)
    result = wt.run()
    output = result.stdout + result.stderr
    check(result.returncode == 1 and "pre-commit hooks" in output and "inside this checkout" in output, f"{result.returncode} {output}")
    check(owner_state(owner) == before, "nothing may be written in the owner checkout")
    check(str(owner.root) not in output, f"the refusal names the cache and never a path value: {output}")


def git(folder: Path, *arguments: str) -> None:
    environment = {
        **os.environ,
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CONFIG_SYSTEM": "/dev/null",
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@example.com",
    }
    environment |= {"GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com"}
    result = run_command("git", list(arguments), cwd=folder, env=environment, timeout=60)
    check(result.returncode == 0, f"git {arguments}: {result.stderr}")


def test_the_real_pre_commit_store_of_a_linked_worktree_install_is_never_made_in_the_owner_tools_folder(tmp_path: Path) -> None:
    """Register finding 4, exercised for real: the owner is a Git repository, the worktree a ``git worktree``, the hook step runs the project's real
    pre-commit with the PRE_COMMIT_HOME the script gives it, and the owner's ``.tools`` holds no store afterward."""
    owner = Checkout(tmp_path, "owner")
    check(owner.run().returncode == 0, "the owner installs first")
    shutil.rmtree(owner.root / ".tools" / "pre_commit_cache")
    git(owner.root, "init", "-q")
    git(owner.root, "commit", "-q", "--allow-empty", "-m", "start")
    folder = tmp_path / "wt_folder"
    folder.mkdir()
    git(owner.root, "worktree", "add", "-q", "--detach", str(folder / "linked worktree"))
    wt = Checkout(folder, "linked worktree")
    (wt.root / ".pre-commit-config.yaml").write_text("repos: []\n")
    (wt.root / ".venv").symlink_to(owner.root / ".venv")
    (wt.root / ".tools").symlink_to(owner.root / ".tools")
    before = owner_state(owner)
    result = wt.run(extra={"REAL_PRE_COMMIT_PATH": os.environ["PATH"]})
    check(result.returncode == 0, f"{result.returncode} {result.stdout + result.stderr}")
    check(owner_state(owner) == before and not (owner.root / ".tools" / "pre_commit_cache").exists(), f"{sorted(owner_state(owner))}")
    check((wt.root / ".pre_commit_cache" / "db.db").is_file(), "the real store is in the worktree")


def test_a_builder_alias_through_an_environment_folder_is_refused_before_any_change(tmp_path: Path) -> None:
    """Register finding 3: an absolute alias outside the store that reaches the real interpreter through a link inside an environment folder is refused,
    because the next switch removes that link (every hop of the chain is checked, not only the first and the last)."""
    checkout = Checkout(tmp_path)
    check(checkout.run().returncode == 0, "the first install must succeed")
    hop = linked(checkout) / "bin" / "hop"
    hop.symlink_to(checkout.builder)
    alias = tmp_path / "alias" / PROJECT_PYTHON
    alias.parent.mkdir()
    alias.symlink_to(hop)
    (checkout.root / BUILDER_CONFIG).write_text(f"{alias}\n")
    before, calls = state(checkout), len(checkout.calls())
    result = checkout.run(lock="lock B")
    output = result.stdout + result.stderr
    check(result.returncode == 1 and "missing prerequisites" in output and "the Python builder" in output, f"the alias must be refused: {output}")
    check(state(checkout) == before and len(checkout.calls()) == calls, f"nothing may change or run: {checkout.calls()[calls:]}")


def test_a_build_interrupted_by_the_end_of_the_script_stays_and_the_rerun_builds_the_next_free_folder(tmp_path: Path) -> None:
    """The script ends (killed) in the middle of the pip install and leaves a half-built folder. No handler can run, and nothing deletes it later: the rerun
    leaves it whole and builds ``-r2`` beside it."""
    checkout = Checkout(tmp_path)
    stopped = checkout.run(kill_on="-m pip install")
    check(stopped.returncode != 0 and not os.path.lexists(checkout.root / ".venv"), f"the first run must end in the middle: {stopped.returncode}")
    half = environments(checkout)
    check(len(half) == 1, f"a half-built folder: {half}")
    (checkout.root / ".venvs" / half[0] / "half.txt").write_text("left by the interrupted build\n")
    result = checkout.run()
    check(result.returncode == 0 and linked(checkout).name == f"{half[0]}-r2", f"the rerun must build the next free folder: {result.stdout + result.stderr}")
    check((checkout.root / ".venvs" / half[0] / "half.txt").is_file(), "the half-built folder is left as it was")


BUILDERS = ("missing", "relative", "another Python", "no version", "inside .venvs", "a link into .venv")


def test_a_missing_or_wrong_builder_stops_with_a_named_error_and_changes_nothing(tmp_path: Path) -> None:
    """The builder is checked before anything changes: it must exist at an absolute path, report the project Python and lie, as named and with every link
    resolved, outside .venv, .venvs and .tools. A project python3.X on PATH is never used in its place."""
    for number, problem in enumerate(BUILDERS):
        folder = tmp_path / f"case{number}"
        folder.mkdir()
        checkout = Checkout(folder)
        check(checkout.run().returncode == 0, f"{problem}: the first install must succeed")
        decoy = folder / "decoy"
        decoy.mkdir()
        (decoy / PROJECT_PYTHON).write_text(PROJECT_STAND_IN.replace(f"'{PROJECT_PYTHON} %s", f"'decoy {PROJECT_PYTHON} %s"))
        (decoy / PROJECT_PYTHON).chmod(0o755)
        checkout.later = [decoy]
        inside = linked(checkout) / "bin" / PROJECT_PYTHON
        configured = {
            "missing": str(folder / "nowhere" / PROJECT_PYTHON),
            "relative": f"builder/{PROJECT_PYTHON}",
            "another Python": str(checkout.builder),
            "no version": str(checkout.builder),
            "inside .venvs": str(inside),
            "a link into .venv": str(folder / "link" / PROJECT_PYTHON),
        }[problem]
        if problem in {"inside .venvs", "a link into .venv"}:
            shutil.copy(checkout.builder, inside)
        if problem == "a link into .venv":
            (folder / "link").mkdir()
            (folder / "link" / PROJECT_PYTHON).symlink_to(checkout.root / ".venv" / "bin" / PROJECT_PYTHON)
        version = {"another Python": f"{OTHER}.9", "no version": ""}.get(problem, f"{python_version.version()}.7")
        before, calls = state(checkout), len(checkout.calls())
        (checkout.root / BUILDER_CONFIG).write_text(f"{configured}\n")
        result = checkout.run(lock="lock B", builder_version=version)
        output = result.stdout + result.stderr
        check(result.returncode == 1 and "missing prerequisites" in output, f"{problem}: it must stop: {result.returncode} {output}")
        check("the Python builder" in output and "config/python_builder.txt or HAI_PYTHON_BUILDER" in output, f"{problem}: the setting must be named: {output}")
        check(configured not in output, f"{problem}: the configured value must never be shown: {output}")
        check(state(checkout) == before and len(checkout.calls()) == calls, f"{problem}: nothing may change or run: {checkout.calls()[calls:]}")


def test_a_new_environment_on_an_interpreter_inside_an_environment_folder_is_never_linked(tmp_path: Path) -> None:
    """The new environment's base interpreter (its pyvenv.cfg home) must lie outside .venv, .venvs and .tools; one inside the folder .venv links to stops
    the build and the old link and folder stay byte for byte."""
    checkout = Checkout(tmp_path)
    check(checkout.run().returncode == 0, "the first install must succeed")
    before = state(checkout)
    result = checkout.run(lock="lock B", home=str(linked(checkout) / "bin"))
    output = result.stdout + result.stderr
    check(result.returncode == 1 and "FAILED at step 3 of 15 (virtual environment)" in output and "outside .venv" in output, output)
    check(state(checkout) == before, f"the old link and folder must stay byte for byte: {sorted(state(checkout))}")


def test_a_linked_environment_of_the_current_inputs_that_fails_its_checks_is_rebuilt_beside_it(tmp_path: Path) -> None:
    """The folder .venv links to carries the current key, so the next generation (``-r2``) is built beside it, never over it; the run switches to it and,
    being whole, keeps the old folder."""
    checkout = Checkout(tmp_path)
    check(checkout.run().returncode == 0, "the first install must succeed")
    old = linked(checkout)
    (old / "bin" / "broken").write_text("")
    result = checkout.run()
    new = linked(checkout)
    check(result.returncode == 0 and new.name == f"{old.name}-r2", f"the next generation must be built and linked: {new.name} {result.stdout + result.stderr}")
    check(builds(checkout)[1:] == [str(new)] and sorted(environments(checkout)) == sorted([old.name, new.name]), f"{builds(checkout)} {environments(checkout)}")


def test_a_venv_link_whose_folder_is_gone_is_built_again(tmp_path: Path) -> None:
    """.venv names a folder that no longer exists (removed by hand), of the current inputs or of older ones: there is nothing to keep, so the folder of
    the current inputs is built and linked."""
    for number, lock in enumerate(("lock A", "lock B")):
        folder = tmp_path / f"case{number}"
        folder.mkdir()
        checkout = Checkout(folder)
        check(checkout.run().returncode == 0, f"{lock}: the first install must succeed")
        shutil.rmtree(linked(checkout))
        result = checkout.run(lock=lock)
        check(result.returncode == 0 and linked(checkout).is_dir(), f"{lock}: the environment must be built again: {result.stdout + result.stderr}")
        check(environments(checkout) == [linked(checkout).name], f"{lock}: one folder: {environments(checkout)}")


def test_the_switch_checks_the_new_environment_again_after_its_install(tmp_path: Path) -> None:
    """The new environment's python is checked again before the switch: one that the install left reporting another Python is never linked, and the old
    link and folder stay byte for byte."""
    checkout = Checkout(tmp_path)
    check(checkout.run().returncode == 0, "the first install must succeed")
    before = state(checkout)
    result = checkout.run(lock="lock B", break_on="-m pip check")
    output = result.stdout + result.stderr
    check(result.returncode == 1 and "FAILED at step 6 of 15 (switch .venv to the new environment)" in output, f"{result.returncode} {output}")
    check(state(checkout) == before, f"the old link and folder must stay byte for byte: {sorted(state(checkout))}")


@pytest.mark.parametrize("alias", [False, True])
def test_sigterm_right_after_switch_restores_link_and_resolves_alias(tmp_path: Path, alias: bool) -> None:
    """Register b949687 finding 1 (check_switch_signal): SIGTERM after --switch exits 0 restores .venv, keeps prior folder, and resolves aliases."""
    fixture = Checkout(tmp_path)
    first = fixture.run()
    check(first.returncode == 0, first.stderr)
    root = fixture.root
    prior = os.readlink(root / ".venv")
    (root / prior / "legacy-only").mkdir()
    if alias:
        (root / ".tools/compat").symlink_to("../.venv/legacy-only")
        check((root / ".tools/compat").is_dir(), "alias resolves before upgrade")
    insert = (
        'if [ "$1 $2 $3" = "-m scripts.quality.python_version --switch" ] && [ "$REVIEW_TERM_AFTER_SWITCH" = 1 ]; then\n'
        "  shift 2\n"
        '  PYTHONPATH="$REAL_ROOT" "$REAL_PYTHON" -m scripts.quality.python_version "$@" || exit "$?"\n'
        '  kill -TERM "$PPID"\n'
        "  exit 0\n"
        "fi\n"
    )
    marker = 'if [ "$1 $2 $3" = "-m scripts.quality.python_version --switch" ]'
    check(marker in PROJECT_STAND_IN, "stand-in has switch marker")
    fixture.tool(PROJECT_PYTHON, PROJECT_STAND_IN.replace(marker, insert + marker, 1))
    result = fixture.run(lock="lock B", extra={"REVIEW_TERM_AFTER_SWITCH": "1"})
    current = os.readlink(root / ".venv")
    check(result.returncode != 0, f"expected nonzero exit: {result.returncode} {result.stderr}")
    check(current == prior, f"old target not restored: {current} != {prior}")
    check((root / ".venv/bin/python").is_file(), ".venv link must resolve")
    check((root / prior).is_dir(), "old folder intact")
    check(not any(fixture.temporary.iterdir()), "temp empty")
    if alias:
        check((root / ".tools/compat").is_dir(), "dependent alias must resolve")


@pytest.mark.parametrize("shape", ["local", "symlink", "hardlink"])
def test_worktree_pre_commit_cache_shapes_never_write_to_owner_store(tmp_path: Path, shape: str) -> None:
    """Register b949687 finding 4 (check_worktree): hardlinked and symlinked worktree cache db.db are refused before pre-commit Store runs."""
    owner = Checkout(tmp_path, "owner")
    check(owner.run().returncode == 0, "owner install succeeds")
    shutil.rmtree(owner.root / ".tools" / "pre_commit_cache")
    owner_cache = owner.root / ".tools" / "pre_commit_cache"
    owner_cfg = owner.root / ".pre-commit-config.yaml"
    owner_cfg.write_text("repos: []\n")
    run_command(
        sys.executable,
        ["-c", "from pre_commit.store import Store; import sys; Store(sys.argv[1]).mark_config_used(sys.argv[2])", str(owner_cache), str(owner_cfg)],
        timeout=30,
        check=True,
    )
    owner_db = owner_cache / "db.db"
    with sqlite3.connect(f"{owner_db.as_uri()}?mode=ro", uri=True) as conn:
        before_rows = [row[0] for row in conn.execute("select path from configs")]
    check(len(before_rows) == 1, f"{before_rows}")

    git(owner.root, "init", "-q")
    git(owner.root, "commit", "-q", "--allow-empty", "-m", "start")
    wt_folder = tmp_path / "wt_folder"
    wt_folder.mkdir()
    git(owner.root, "worktree", "add", "-q", "--detach", str(wt_folder / "linked worktree"))
    wt = Checkout(wt_folder, "linked worktree")
    (wt.root / ".venv").symlink_to(owner.root / ".venv")
    (wt.root / ".tools").symlink_to(owner.root / ".tools")
    (wt.root / ".pre-commit-config.yaml").write_text("repos: []\n")
    cache = wt.root / ".pre_commit_cache"
    if shape != "local":
        cache.mkdir()
    if shape == "symlink":
        (cache / "db.db").symlink_to(owner_db)
    if shape == "hardlink":
        os.link(owner_db, cache / "db.db")

    before = owner_state(owner)
    result = wt.run(extra={"REAL_PRE_COMMIT_PATH": os.environ["PATH"]})
    with sqlite3.connect(f"{owner_db.as_uri()}?mode=ro", uri=True) as conn:
        after_rows = [row[0] for row in conn.execute("select path from configs")]
    check(after_rows == before_rows, f"{shape}: owner db modified: {after_rows}")
    check(owner_state(owner) == before, f"{shape}: owner tree changed")
    if shape == "local":
        check(result.returncode == 0, f"local must succeed: {result.stderr}")
    else:
        check(result.returncode == 1 and "inside this checkout" in result.stderr, f"{shape}: expected refusal: {result.returncode} {result.stderr}")


def test_stale_journal_blocks_install_at_start_without_rollback_or_build(tmp_path: Path) -> None:
    """Reviewer reproduction (0d6532e): a stale A-to-B journal with .venv on B refuses at start, leaving A, B, .venv, and the journal intact."""
    checkout = Checkout(tmp_path)
    check(checkout.run(lock="lock A").returncode == 0, "install A must succeed")
    gen_a = os.readlink(checkout.root / ".venv")
    check(checkout.run(lock="lock B").returncode == 0, "install B must succeed")
    gen_b = os.readlink(checkout.root / ".venv")
    check(gen_a != gen_b, "A and B must be distinct generations")

    journal = checkout.root / ".venv.switch-journal"
    payload = {"link": str(checkout.root / ".venv"), "old": gen_a, "new": gen_b, "token": "a" * 32}
    journal.write_text(json.dumps(payload), encoding="utf-8")
    calls_before = len(checkout.calls())

    for fail_on in ("-m scripts.quality.pre_push install-shim", ""):
        result = checkout.run(lock="lock C", fail_on=fail_on)
        output = result.stdout + result.stderr
        check(result.returncode != 0, f"expected refusal at start: {output}")
        check(os.readlink(checkout.root / ".venv") == gen_b, f".venv must remain on B: {os.readlink(checkout.root / '.venv')}")
        check((checkout.root / gen_a).is_dir() and (checkout.root / gen_b).is_dir(), f"both A and B must stay intact: {output}")
        check(json.loads(journal.read_text(encoding="utf-8")) == payload, "stale journal must remain untouched")
        check(len(checkout.calls()) == calls_before, f"no build or step may run before journal refusal: {checkout.calls()[calls_before:]}")
        check(".venv" in output and gen_a in output and gen_b in output, f"output must name link, old, and new targets: {output}")
        check("--resolve-journal .venv keep-current|keep-old" in output, f"output must print resolve command: {output}")


@pytest.mark.parametrize("name", ["sqlfluff", "dvc", "import-linter", "check-jsonschema", "checkov"])
def test_a_stale_journal_beside_a_tool_link_blocks_install_before_any_step(tmp_path: Path, name: str) -> None:
    """install.sh checks every tool link it may switch, not only .venv, before its first step."""
    checkout = Checkout(tmp_path)
    (checkout.root / ".tools").mkdir()
    journal = checkout.root / ".tools" / f"{name}.switch-journal"
    journal.write_text(json.dumps({"link": str(checkout.root / ".tools" / name), "old": "a", "new": "b", "token": "a" * 32}), encoding="utf-8")
    result = checkout.run()
    check(result.returncode != 0 and f"--resolve-journal .tools/{name} keep-current|keep-old" in result.stderr, f"{result.returncode} {result.stderr}")
    check(checkout.calls() == [] and journal.is_file() and not (checkout.root / ".venvs").exists(), f"nothing may run: {checkout.calls()}")


def test_sigkill_right_after_switch_leaves_journal_and_blocks_next_install(tmp_path: Path) -> None:
    """SIGKILL right after --switch leaves the journal on disk; the next install refuses at start and leaves everything intact."""
    checkout = Checkout(tmp_path)
    check(checkout.run(lock="lock A").returncode == 0, "install A must succeed")
    gen_a = os.readlink(checkout.root / ".venv")
    killed = checkout.run(lock="lock B", kill_on="-m scripts.quality.install_markdownlint")
    check(killed.returncode != 0, "SIGKILL must fail the run")
    gen_b = os.readlink(checkout.root / ".venv")
    journal = checkout.root / ".venv.switch-journal"
    check(gen_b != gen_a and journal.is_file(), "SIGKILL leaves .venv on B with its switch journal")
    data = json.loads(journal.read_text(encoding="utf-8"))
    check(data["old"] == gen_a and data["new"] == gen_b and isinstance(data.get("token"), str) and len(data["token"]) >= 16, f"{data}")
    seen = (tmp_path / "calls.log.token").read_text().splitlines()[-1]
    check(seen == data["token"], f"the installers that the run starts get the run token: {seen}")

    calls_before = len(checkout.calls())
    refused = checkout.run(lock="lock C")
    output = refused.stdout + refused.stderr
    check(refused.returncode != 0 and len(checkout.calls()) == calls_before, f"next install must refuse at start: {output}")
    check(os.readlink(checkout.root / ".venv") == gen_b and (checkout.root / gen_a).is_dir() and (checkout.root / gen_b).is_dir(), "A, B, and .venv intact")
    check("--resolve-journal .venv keep-current|keep-old" in output, f"resolve command missing: {output}")


@pytest.mark.parametrize("choice", ["keep-current", "keep-old"])
def test_interrupted_switch_resolved_by_resolve_journal_allows_next_install(tmp_path: Path, choice: str) -> None:
    """Resolving a pending switch journal with keep-current or keep-old deletes no folder, updates .venv as chosen, and lets the next install succeed."""
    checkout = Checkout(tmp_path)
    check(checkout.run(lock="lock A").returncode == 0, "install A must succeed")
    gen_a = os.readlink(checkout.root / ".venv")
    killed = checkout.run(lock="lock B", kill_on="-m scripts.quality.install_markdownlint")
    check(killed.returncode != 0, "interrupted run ends nonzero")
    gen_b = os.readlink(checkout.root / ".venv")
    journal = checkout.root / ".venv.switch-journal"
    check(journal.is_file(), "interrupted run left journal")

    resolve = run_command(
        sys.executable,
        ["-m", "scripts.quality.python_version", "--resolve-journal", ".venv", choice],
        cwd=checkout.root,
        env={**os.environ, "PYTHONPATH": str(ROOT), "PROJECT_MINOR": python_version.version()},
        timeout=60,
    )
    check(resolve.returncode == 0, f"{choice} failed: {resolve.stdout} {resolve.stderr}")
    check(not journal.exists(), f"{choice} must remove the journal")
    expected_link = gen_b if choice == "keep-current" else gen_a
    unused_gen = gen_a if choice == "keep-current" else gen_b
    check(os.readlink(checkout.root / ".venv") == expected_link, f"{choice}: link must point to {expected_link}")
    check((checkout.root / gen_a).is_dir() and (checkout.root / gen_b).is_dir(), f"{choice} must delete no generation folder")

    report = run_command(
        sys.executable,
        ["-m", "scripts.quality.python_version", "--report"],
        cwd=checkout.root,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        timeout=60,
    )
    check(report.returncode == 0, report.stderr)
    unused_line = next((line for line in report.stdout.splitlines() if f"/{Path(unused_gen).name}:" in line), "")
    check("unreferenced" in unused_line, f"report must keep listing unused generation as unreferenced: {report.stdout}")

    again = checkout.run(lock="lock C")
    check(again.returncode == 0, f"next install after {choice} must succeed: {again.stdout} {again.stderr}")


# --- public links and aliases (owner rule 42) ---------------------------------------------------------------------------------------------------------

DVC_STAND_IN_LINE = 'case "$*" in "-m scripts.quality.install_dvc"*) mkdir -p ".tools/dvc-$LOCK_TEXT" && ln -sfn "dvc-$LOCK_TEXT" .tools/dvc ;; esac\n'
DVC_JOURNALED_LINE = (
    'case "$*" in "-m scripts.quality.install_dvc"*) for action in "--create-generation .tools/dvc-new" "--switch .tools/dvc dvc-new"; do '
    'PYTHONPATH="$REAL_ROOT" "$REAL_PYTHON" -m scripts.quality.python_version $action --token "$HAI_INSTALL_RUN_TOKEN" || exit 1; done ;; esac\n'
)


def journals(checkout: Checkout) -> list[str]:
    return sorted(path.name for path in checkout.root.rglob("*.switch-journal"))


@pytest.mark.parametrize("through", [".venv", "an alias the run repoints"])
def test_a_failed_install_restores_every_link_and_does_not_block_the_next_run(tmp_path: Path, through: str) -> None:
    """A tool link whose old target runs through another link the run changes (``.venv``, or an alias repointed without a journal) can only be judged
    after every link is back."""
    checkout = Checkout(tmp_path)
    check(checkout.run(lock="lock A").returncode == 0, "the first install must succeed")
    prior = os.readlink(checkout.root / ".venv")
    (checkout.root / prior / "dvc-env").mkdir()
    tool = checkout.root / ".tools/dvc"
    tool.unlink()
    line = DVC_JOURNALED_LINE
    text = "../.venv/dvc-env"
    if through != ".venv":
        (checkout.root / ".tools/compat").symlink_to("../.venv")
        text = "compat/dvc-env"
        line += 'case "$*" in "-m scripts.quality.install_dvc"*) ln -sfn nowhere .tools/compat ;; esac\n'
    tool.symlink_to(text)
    check(DVC_STAND_IN_LINE in PYTHON_STAND_IN, "the stand-in has the DVC line")
    checkout.python_stand_in.write_text(PYTHON_STAND_IN.replace(DVC_STAND_IN_LINE, line))

    failed = checkout.run(lock="lock B", fail_on="-m scripts.quality.install_lint_tools")
    output = failed.stdout + failed.stderr
    check(failed.returncode == 1 and "FAILED at step 11 of 15" in output, output)
    check(os.readlink(checkout.root / ".venv") == prior and os.readlink(tool) == text and tool.is_dir(), f"every link is back: {output}")
    check(journals(checkout) == [] and environments(checkout) == [Path(prior).name] and not (checkout.root / ".tools/dvc-new").exists(), output)

    again = checkout.run(lock="lock B")
    check(again.returncode == 0, f"the next install must start and succeed: {again.stdout}{again.stderr}")


def test_a_failed_install_keeps_its_new_folder_when_an_alias_names_it(tmp_path: Path) -> None:
    checkout = Checkout(tmp_path)
    check(checkout.run(lock="lock A").returncode == 0, "the first install must succeed")
    prior = os.readlink(checkout.root / ".venv")
    check(checkout.run(lock="lock B", fail_on="-m pip install").returncode == 1, "the trial run fails at pip")
    name = Path(builds(checkout)[-1]).name
    (checkout.root / ".tools/compat").symlink_to(f"../.venvs/{name}")

    failed = checkout.run(lock="lock B", fail_on="-m pip install")
    output = failed.stdout + failed.stderr
    check(failed.returncode == 1 and os.readlink(checkout.root / ".venv") == prior, output)
    check(sorted(environments(checkout)) == sorted([Path(prior).name, name]) and (checkout.root / ".tools/compat").is_dir(), output)
    check("kept" in failed.stderr and name in failed.stderr, f"the kept folder is reported: {failed.stderr}")


@pytest.mark.parametrize("name", [".venv", ".tools/dvc"])
def test_a_linked_worktree_refuses_on_a_journal_of_the_owner_checkout_and_never_resolves_it(tmp_path: Path, name: str) -> None:
    owner = Checkout(tmp_path)
    check(owner.run(lock="lock A").returncode == 0, "install A must succeed")
    generation_a = os.readlink(owner.root / ".venv")
    check(owner.run(lock="lock B").returncode == 0, "install B must succeed")
    generation_b = os.readlink(owner.root / ".venv")
    old, new = generation_a, generation_b
    if name == ".tools/dvc":
        old, new = "dvc-a", "dvc-b"
        shutil.copytree(owner.root / generation_a, owner.root / ".tools" / old, symlinks=True)
        shutil.copytree(owner.root / generation_b, owner.root / ".tools" / new, symlinks=True)
        (owner.root / name).unlink()
        (owner.root / name).symlink_to(new)
    worktree = worktree_of(owner, tmp_path)
    journal = owner.root / f"{name}.switch-journal"
    journal.write_text(json.dumps({"link": str(owner.root / name), "old": old, "new": new, "token": "a" * 32}), encoding="utf-8")
    before = (owner_state(owner), journal.read_bytes())
    in_the_owner = f"cd {shlex.quote(os.path.realpath(owner.root))} && "

    result = worktree.run(lock="lock B")
    output = result.stdout + result.stderr
    check(result.returncode != 0 and worktree.calls() == [], f"refused before step 1: {result.returncode} {output}")
    check(not (worktree.root / ".env").exists() and not (worktree.root / ".pre_commit_cache").exists(), "the worktree is not written")
    check(in_the_owner in output and f"--resolve-journal {name} keep-current|keep-old" in output, output)

    for choice in ("keep-old", "keep-current"):
        resolve = run_command(
            sys.executable,
            ["-m", "scripts.quality.python_version", "--resolve-journal", name, choice],
            cwd=worktree.root,
            env={**os.environ, "PYTHONPATH": str(ROOT)},
            timeout=60,
        )
        check(resolve.returncode != 0 and in_the_owner in resolve.stderr, f"{choice}: {resolve.returncode} {resolve.stderr}")
        check((owner_state(owner), journal.read_bytes()) == before, f"{choice}: the owner checkout is unchanged")
