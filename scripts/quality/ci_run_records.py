"""Records of the workers of a local run of scripts/run_ci.sh, and the check that lets a later run reuse them (``CI_RESUME=<run folder>``).

A resumed run takes over a pass only when the commit, a clean checkout and the content of every listed input are the same at the start of the earlier run, at
the start of the resumed run and at its end. Like every ordinary run, it does not see an input that is changed and put back while a run works. The checkout is
clean when ``git status`` shows no new, changed or staged file. The listed inputs are ``PARTS``. The dispatcher calls this module from the repository root:

- ``start`` gives the run its identity and writes ``state.json``: the commit, why the checkout was not clean, and the digests of the inputs.
- ``name`` prints the name of an earlier run (``CI_LOCAL_RUN``). A resumed run keeps it, so its combining steps accept the shards of both runs.
- ``end`` writes ``workers/<worker>.json`` when a worker has ended. A record can be reused only when the worker passed, when its evidence folder is there and
  when the checkout was clean at the start of the run.
- ``reuse`` compares the start of the earlier run with the start of this run. It prints the workers of the earlier run that passed, and copies their evidence
  folders and their records with ``reused_from``, the identity of the run that ran the worker.
- ``check`` compares the checkout with the start of this run. A resumed run that would pass calls it at its end, and a difference fails the run.
- ``finish`` writes ``run.json``, the final record: the result of the run and every worker of this run.

``start`` and ``check`` read the content (SHA-256) of every input. The digests are a key that compares two runs in one checkout: no result is claimed from them.
The hook partitions (the publication gates and privacy checks) and the combining steps (``ALWAYS_RUN``) are recorded and never reused. A record holds digests
and names of files of the repository, and no value of a setting.

Suites also start programs that ``PYTHON_BIN`` and ``PATH`` do not name, so the whole environment of the checkout (``.venv``) and the programs in
``PROGRAM_FOLDERS`` count too. The interpreter that builds environments does not count, because the suites use a stand-in for it. A TFLint plugin does not
count, because only a hook partition reads it. The other programs of the system folders count by the version of the system.

Not covered: an input that is changed and put back while a run works, in the earlier run or in the resumed one, as content, as a link or as a folder. An
ordinary run does not see it either, so leave the checkout, ``.venv`` and ``.tools`` alone while a run works. Also not covered: a service on the network, the
local Docker images, the date, the pre-commit environments, the standard library of Python (its version counts), the files beside a program outside ``.tools``
and ``.venv``, the collected publisher files in ``data/`` (a clean checkout has none) and the Terraform providers (the dispatcher checks them against the lock
files before the workers).

Nothing here catches a signal: TERM, HUP, a Ctrl-C and the alarm of ``COMMAND_SECONDS`` end the command. A TERM or a HUP that the caller ignores (``nohup``)
stays ignored. ``run_command`` only holds a Ctrl-C back while it starts or stops a program. After such a stop, a Git command that is reading may run on until it
has read. It changes no tracked file, no index and no record: only ``git status`` could write the index, and it runs with ``--no-optional-locks``. With Git LFS,
``git status`` can store a copy of a changed file in the local LFS cache, which is harmless. A record is replaced whole or not at all.
E2E: ``.venv/bin/python -m scripts.quality.run_worker_deadline_e2e``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import shutil
import signal
import stat
import sys
import sysconfig
import uuid
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from scripts.command_flags import Once
from scripts.process import SubprocessError, run_command
from scripts.quality import lock_env
from scripts.quality.case_shards import replace_text

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = 2
GIT_SECONDS = 60.0
# The longest time of one command: the dispatcher waits for every command except ``end``. The system ends a command that is past it (SIGALRM).
COMMAND_SECONDS = 300
# The status of a command that failed by itself: a record or an input cannot be used, or a program failed (EX_UNAVAILABLE). An error that the command does not
# expect ends it with the 1 of Python.
FAILED_STATUS = 69
# The threads that read files: hashing releases the interpreter lock.
READERS = 4
# The inputs of a result beside the commit, with the words that name them in a message.
PARTS = {
    "checkout": "the checkout folder",
    "files": "the files",
    "ignored": "the ignored input files",
    "git": "the Git configuration",
    "settings": "the settings",
    "runtime": "the Python or Bash runtime",
    "tools": "the tools",
}
ALWAYS_RUN = re.compile(r"hook_(?:privacy|documentation|code|orphans|lock)|combine_\w+|\w+_combine")
# Ignored paths that hold outputs, caches or an input that another part reads. Every other ignored path counts as an input.
OUTPUT_NAMES = {"__pycache__", ".DS_Store", ".grimp_cache", ".mypy_cache", ".pytest_cache", ".ruff_cache", ".terraform", "htmlcov"}
OUTPUT_PATHS = {".agent_handoff", ".pre_commit_cache", ".tools", ".venv", ".venvs", ".worktrees", "data", "dbt/logs", "dbt/target", "logs", "plans"}
# The orchestration checks write these ignored files from uv.lock, a tracked file, each time before they read them.
OUTPUT_PATHS |= {*lock_env.PIN_FILES.values(), *lock_env.UPGRADE_FILES.values()}
# The ignored input below data/: the archive of the dbt packages. The package sets beside it are no input: a dbt command writes a missing set from the archive,
# and each use compares the whole set with the archive and refuses another one (scripts/lakehouse/dbt_package_archive.py).
DATA_INPUTS = ("data/analytics/dbt/package_archive",)
# The caches in .tools that every run writes.
TOOL_CACHES = {"__pycache__", "lint_caches", "pre_commit_cache"}
PROGRAMS: tuple[str, ...] = ("aws", "bash", "docker", "duckdb", "git", "go", "gtimeout", "initdb", "jq", "node", "npm", "openssl", "pg_ctl", "postgres", "psql")
PROGRAMS += ("redis-cli", "redis-server", "shellcheck", "terraform", "tflint", "timeout")
# The folders outside PATH in which a suite looks for a program.
PROGRAM_FOLDERS: tuple[str, ...] = ("/usr/local/bin", "/opt/homebrew/bin", "/Applications/Docker.app/Contents/Resources/bin")
PROGRAM_FOLDERS += tuple(f"/opt/homebrew/opt/postgresql@{version}/bin" for version in (17, 16, 15))
SETTING_PREFIXES: tuple[str, ...] = ("ACQUISITION_", "AWS_", "CI_", "COVERAGE_", "DBT_", "DOCKER_", "GIT_", "HAI_", "LC_")
SETTING_PREFIXES += ("POLICY_", "PRE_COMMIT_", "PYTEST_", "PYTHON", "TF")
# The settings that name a program, its options or the libraries it loads.
SETTING_PREFIXES += ("BASH_", "DYLD_", "GO", "LD_", "NODE_", "PIP_", "UV_")
# The settings of the libraries and scripts that the suites run.
SETTING_PREFIXES += ("FEAST_", "MLFLOW_", "OM_", "PYICEBERG_", "REDIS_")
SETTING_NAMES = {"FEATURE_SHARD", "LANG", "LAUNCHER_SHARD", "MODEL_METADATA_WORKERS", "RANGE_END", "RANGE_START", "SECRET_METADATA", "SKIP", "TMPDIR", "TZ"}
SETTING_NAMES |= {"HOST_BOOT", "SERVICES_MAIN"}
# Settings that name the folders of one run, that only order its workers or that belong to a terminal or to the program that started the run. CI_LOCAL_RUN is
# not one of them: the evidence of a shard holds that name and a combining step refuses another one, so a run with another name must not take a shard over.
RUN_SETTINGS = {"CI_CORE_BUDGET", "CI_TIMING_FILE", "E2E_ARTIFACT_DIR", "GITHUB_STEP_SUMMARY", "QUALITY_ARTIFACT_DIR"}
RUN_SETTINGS |= {"GIT_ASKPASS", "GIT_EDITOR", "GIT_PAGER", "PROCESS_LAUNCH_SESSION", "PROCESS_STOP_RECORD_FD"}
# git status without a cache or a setting that can hide a change, and without a write to the index beside a running worker.
STATUS_SETTINGS = ("core.fsmonitor=false", "core.untrackedCache=false", "core.trustctime=true", "core.checkStat=default")
STATUS = ("status", "--porcelain=v1", "-z", "--no-renames", "--untracked-files=all", "--ignore-submodules=none")


class NotReusableError(Exception):
    """Why a worker runs again, or why a run cannot be resumed."""


def digest(lines: Iterable[str]) -> str:
    return hashlib.sha256("\0".join(lines).encode("utf-8", "surrogateescape")).hexdigest()


def git(*arguments: str) -> str:
    return run_command("git", list(arguments), cwd=ROOT, timeout=GIT_SECONDS, check=True, errors="surrogateescape").stdout


def commit() -> str:
    found = run_command("git", ["rev-parse", "--verify", "--quiet", "HEAD"], cwd=ROOT, timeout=GIT_SECONDS)
    return found.stdout.strip() or "none"


def tracked_files() -> tuple[list[str], str]:
    """The paths of the tracked files, and why the checkout is not a clean one of its commit, or nothing."""
    entries = [entry.split(" ", 1) for entry in git("ls-files", "-v", "-z").split("\0") if entry]
    hidden = [name for tag, name in entries if tag != "H"]
    changed = [
        entry[3:] for entry in git("--no-optional-locks", *(word for setting in STATUS_SETTINGS for word in ("-c", setting)), *STATUS).split("\0") if entry
    ]
    reason = f"{changed[0]} is new, changed or staged" if changed else f"{hidden[0]} is hidden from git status" if hidden else ""
    return [str(ROOT / name) for _, name in entries], reason


def files_below(top: str, skipped: set[str]) -> Iterator[str]:
    """Every file and link below a folder, without following a link and without the folders named in ``skipped``."""
    for current, folders, names in os.walk(top):
        links = [name for name in folders if os.path.islink(f"{current}/{name}")]
        folders[:] = sorted(name for name in folders if name not in skipped and name not in links)
        yield from (f"{current}/{name}" for name in sorted([*names, *links]))


def with_targets(paths: Iterable[str], covered: Callable[[str], bool]) -> list[str]:
    """The paths, and the files behind each link whose target is not ``covered`` by the paths themselves."""
    found = list(paths)
    seen = set()
    for path in found:
        target = os.path.realpath(path) if os.path.islink(path) else ""
        if target and target not in seen and not covered(target):
            seen.add(target)
            found += files_below(target, OUTPUT_NAMES) if os.path.isdir(target) else [target]
    return found


def tree(top: str, skipped: set[str]) -> list[str]:
    """The files below a folder and behind the links that leave it."""
    real = os.path.realpath(top)
    return with_targets(files_below(real, skipped), lambda target: Path(target).is_relative_to(real) and not skipped & set(Path(target).parts))


def is_output(path: Path) -> bool:
    return bool(OUTPUT_NAMES & set(path.parts)) or any(part.as_posix() in OUTPUT_PATHS for part in (path, *path.parents)) or path.name.startswith(".coverage")


def in_checkout(target: str) -> bool:
    return Path(target).is_relative_to(ROOT) and not is_output(Path(target).relative_to(ROOT))


def ignored_inputs() -> list[str]:
    """The ignored files outside ``OUTPUT_PATHS``, such as ``.env`` and the generated requirement files, and the archive of the dbt packages."""
    found: list[str] = []
    for name in filter(None, git("ls-files", "--others", "--ignored", "--exclude-standard", "--directory", "-z").split("\0")):
        path = str(ROOT / name).rstrip("/")
        if not is_output(Path(name)):
            paths = files_below(path, OUTPUT_NAMES) if os.path.isdir(path) and not os.path.islink(path) else [path]
            found += (item for item in paths if not is_output(Path(item).relative_to(ROOT)))
    return [*with_targets(found, in_checkout), *(path for name in DATA_INPUTS for path in tree(str(ROOT / name), set()))]


def runtime_files(bash: str) -> list[str]:
    """The interpreters, the installed packages and their programs: those of PYTHON_BIN, and the environment of the checkout, which suites start directly."""
    folders = {str(ROOT / ".venv"), *(sysconfig.get_path(name) for name in ("purelib", "platlib", "scripts"))}
    found = (path for folder in sorted(folders) for path in tree(folder, {"__pycache__"}))
    return list(dict.fromkeys([os.path.realpath(bash), os.path.realpath(sys.executable), *found]))


def tool_files() -> list[str]:
    """Each copy of the programs on PATH and in PROGRAM_FOLDERS, the file that can name other Terraform providers and the pinned tools in .tools."""
    found = (shutil.which(name, path=folder) for name in PROGRAMS for folder in (*os.get_exec_path(), *PROGRAM_FOLDERS))
    programs = dict.fromkeys(os.path.realpath(path) for path in found if path)
    terraform_settings = os.environ.get("TF_CLI_CONFIG_FILE") or os.path.expanduser("~/.terraformrc")
    return [*programs, os.path.realpath(terraform_settings), *tree(str(ROOT / ".tools"), TOOL_CACHES)]


def git_configuration() -> str:
    """Every setting that Git reads here, without the tracking entries of branches: a new branch of another worktree adds one."""
    return digest(entry for entry in git("config", "--list", "-z").split("\0") if not entry.startswith("branch."))


def settings() -> str:
    """The variables that the checks read: those of config/quality/env_names.json and the families of ``SETTING_PREFIXES``."""
    known = json.loads((ROOT / "config/quality/env_names.json").read_text(encoding="utf-8"))
    names = {*known["env_file"], *known["names"], *SETTING_NAMES, *(name for name in os.environ if name.startswith(SETTING_PREFIXES))} - RUN_SETTINGS
    return digest(f"{name}={os.environ[name]}" for name in sorted(names) if name in os.environ)


def content(path: str) -> str:
    """The type, the executable bit and the content of a path; a link counts by its target text."""
    try:
        status = os.lstat(path)
        if stat.S_ISLNK(status.st_mode):
            return f"{path} link {os.readlink(path)}"
        if not stat.S_ISREG(status.st_mode):
            return f"{path} {stat.S_IFMT(status.st_mode)}"
        with open(path, "rb") as file:
            return f"{path} {'x' if status.st_mode & stat.S_IXUSR else '-'} {hashlib.file_digest(file, 'sha256').hexdigest()}"
    except FileNotFoundError:
        return f"{path} absent"


def observe(bash: str) -> dict[str, Any]:
    """The commit, why the checkout is not clean, and the ``parts``: a digest of the contents of each kind of input."""
    tracked, reason = tracked_files()
    files = {"files": with_targets(tracked, in_checkout), "ignored": ignored_inputs(), "runtime": runtime_files(bash), "tools": tool_files()}
    with ThreadPoolExecutor(READERS) as readers:
        parts = {name: digest(readers.map(content, paths, chunksize=64)) for name, paths in files.items()}
    parts["runtime"] = digest([parts["runtime"], sys.version, platform.platform()])
    return {"commit": commit(), "reason": reason, "parts": {**parts, "git": git_configuration()}}


def difference(before: dict[str, Any], now: dict[str, Any]) -> str:
    """Why ``now`` is not the clean checkout ``before``, or nothing."""
    if now["reason"]:
        return str(now["reason"])
    changed = ["the commit"] if now["commit"] != before["commit"] else []
    changed += [words for name, words in PARTS.items() if name in now["parts"] and now["parts"][name] != before["parts"].get(name)]
    return f"{', '.join(changed)} changed" if changed else ""


def evidence_digest(folder: Path) -> str:
    """The names and contents of the files of an evidence folder, or nothing when it holds no file."""
    names = list(files_below(str(folder), set())) if folder.is_dir() and not folder.is_symlink() else []
    return digest(content(path).removeprefix(str(folder)) for path in names) if names else ""


def write_record(path: Path, body: dict[str, Any]) -> None:
    """Replace a record whole, with the digest of its content."""
    replace_text(path, json.dumps({**body, "sha256": digest([json.dumps(body, sort_keys=True)])}, indent=2) + "\n")


def read_record(path: Path) -> dict[str, Any]:
    try:
        body = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise NotReusableError("it has no record") from None
    except (OSError, ValueError) as error:
        raise NotReusableError(f"the record is damaged ({type(error).__name__})") from None
    if not isinstance(body, dict) or body.pop("sha256", None) != digest([json.dumps(body, sort_keys=True)]):
        raise NotReusableError("the record is damaged (its content does not match its digest)")
    if body.get("schema") != SCHEMA:
        raise NotReusableError("the record has another format")
    return body


def read_state(folder: Path, run: str = "") -> dict[str, Any]:
    """The state at the start of the run of a folder, which must be ``run`` when that is given."""
    try:
        state = read_record(folder / "state.json")
    except NotReusableError as error:
        raise NotReusableError(f"the state of the run cannot be used: {error}") from None
    if run and state["run"] != run:
        raise NotReusableError("the run folder belongs to another run")
    return state


def start(folder: Path, bash: str) -> str:
    """Write the state of a new run and return its identity, and after a space why no later run can reuse its results, if so."""
    run = uuid.uuid4().hex
    found = observe(bash)
    found["parts"] |= {"checkout": digest([str(ROOT)]), "settings": settings()}
    write_record(
        folder / "state.json",
        {"schema": SCHEMA, "run": run, "name": os.environ["CI_LOCAL_RUN"], "started": datetime.now(UTC).isoformat(timespec="seconds"), **found},
    )
    return f"{run} {found['reason']}".strip()


def end(state: dict[str, Any], folder: Path, worker: str, result: str, seconds: int, evidence: str) -> None:
    held = evidence_digest(folder / evidence) if evidence else ""
    if result != "passed":
        reason = "it did not pass"
    elif ALWAYS_RUN.fullmatch(worker):
        reason = "it runs in every run"
    elif evidence and not held:
        reason = f"its evidence folder {evidence} holds no file"
    else:
        reason = f"{state['reason']} at the start of the run" if state["reason"] else ""
    body = {
        "schema": SCHEMA,
        "run": state["run"],
        "worker": worker,
        "result": result,
        "seconds": seconds,
        "ended": datetime.now(UTC).isoformat(timespec="seconds"),
        "reusable": not reason,
        "reason": reason,
        "evidence": evidence,
        "evidence_sha256": held,
    }
    write_record(folder / "workers" / f"{worker}.json", body)


def check(state: dict[str, Any], bash: str) -> None:
    changed = difference(state, observe(bash))
    if changed:
        raise NotReusableError(f"the checkout is not the clean one that this run started with: {changed}")


def reuse(state: dict[str, Any], folder: Path, origin: str, earlier: Path, worker: str) -> str:
    """Take the record of a worker from the folder of the run ``origin`` and return the identity of the run that ran it."""
    if ALWAYS_RUN.fullmatch(worker):
        raise NotReusableError("it runs in every run")
    record = read_record(earlier / "workers" / f"{worker}.json")
    if record["worker"] != worker or record["run"] != origin:
        raise NotReusableError(f"the record belongs to {record['worker']} of the run {record['run']}")
    if record["result"] != "passed" or record["reusable"] is not True:
        raise NotReusableError(str(record["reason"]))
    ran = str(record.get("reused_from") or origin)
    taken = {**record, "run": state["run"], "reused_from": ran}
    if not record["evidence"]:
        write_record(folder / "workers" / f"{worker}.json", taken)
        return ran
    source, target = earlier / record["evidence"], folder / record["evidence"]
    if evidence_digest(source) != record["evidence_sha256"]:
        raise NotReusableError(f"its evidence {record['evidence']} is missing or changed")
    if target.exists():
        raise NotReusableError(f"the new run folder already holds {record['evidence']}")
    # The copy is made beside the records and moves to its place whole. After a takeover that failed the worker runs again and writes to the target, so nothing
    # of that takeover may be there. What cannot be removed stays in the staging folder, which no step reads.
    staging = folder / "workers" / f"{worker}.taking"
    try:
        shutil.copytree(source, staging, symlinks=True)
        if evidence_digest(staging) != record["evidence_sha256"]:
            raise NotReusableError(f"the copy of its evidence {record['evidence']} differs")
        target.parent.mkdir(parents=True, exist_ok=True)
        staging.rename(target)
        try:
            write_record(folder / "workers" / f"{worker}.json", taken)
        except OSError:
            target.rename(staging)
            raise
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return ran


def reuse_all(state: dict[str, Any], folder: Path, earlier: Path, workers: list[str]) -> list[str]:
    before = read_state(earlier)
    if before["reason"]:
        raise NotReusableError(f"the checkout of the run in CI_RESUME was not clean when it started: {before['reason']}")
    changed = difference(before, state)
    if changed:
        raise NotReusableError(f"{changed} since the run in CI_RESUME started")
    kept = []
    for worker in workers:
        try:
            ran = reuse(state, folder, before["run"], earlier, worker)
        except (NotReusableError, OSError) as error:
            sys.stderr.write(f"Not reused {worker}: {error}\n")
            continue
        sys.stderr.write(f"Reused {worker}: it passed in the run {ran}\n")
        kept.append(worker)
    return kept


def finish(state: dict[str, Any], folder: Path, result: str) -> None:
    rows = []
    for path in sorted((folder / "workers").glob("*.json")):
        try:
            record = read_record(path)
        except NotReusableError as error:
            rows.append({"worker": path.stem, "result": "unknown", "reason": str(error)})
            continue
        if record["run"] == state["run"]:
            rows.append({key: record[key] for key in ("worker", "result", "seconds", "ended", "reusable", "reason", "reused_from") if key in record})
    reused = [row["worker"] for row in rows if "reused_from" in row]
    ended = datetime.now(UTC).isoformat(timespec="seconds")
    body = {"schema": SCHEMA, "run": state["run"], "commit": state["commit"], "ended": ended, "result": result, "reused": reused, "workers": rows}
    write_record(folder / "run.json", body)
    sys.stdout.write(f"Local CI final record: {folder / 'run.json'} ({len(rows)} workers, reused: {' '.join(reused) or 'none'})\n")


def main() -> int:
    """Run one command of the dispatcher. The status is 0 or ``FAILED_STATUS``, unless a signal or an error that the command does not expect ends it or a
    program of it is not confirmed stopped (70)."""
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    signal.signal(signal.SIGALRM, signal.SIG_DFL)
    signal.alarm(COMMAND_SECONDS)
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("start", "name", "end", "reuse", "check", "finish"):
        command = commands.add_parser(name)
        command.add_argument("--folder", type=Path, required=True, help="the run folder")
        if name not in ("start", "name"):
            command.add_argument("--run", required=True, help="the identity that start printed")
        if name in ("start", "check"):
            command.add_argument("--bash", required=True, help="the Bash that runs the workers")
        if name == "end":
            command.add_argument("--worker", required=True)
            command.add_argument("--seconds", type=int, required=True)
            command.add_argument("--evidence", default="", help="the folder below the run folder that a combining step reads")
        if name in ("end", "finish"):
            command.add_argument("--result", action=Once, choices=("passed", "failed"), required=True)
        if name == "reuse":
            command.add_argument("--from", action=Once, dest="earlier", type=Path, required=True, help="the earlier run folder")
            command.add_argument("workers", nargs="+")
    arguments = parser.parse_args()
    folder = arguments.folder.absolute()
    try:
        if arguments.command == "start":
            sys.stdout.write(start(folder, arguments.bash) + "\n")
            return 0
        if arguments.command == "name":
            sys.stdout.write(f"{read_state(folder)['name']}\n")
            return 0
        state = read_state(folder, arguments.run)
        if arguments.command == "end":
            end(state, folder, arguments.worker, arguments.result, arguments.seconds, arguments.evidence)
        elif arguments.command == "reuse":
            sys.stdout.write(" ".join(reuse_all(state, folder, arguments.earlier.absolute(), arguments.workers)) + "\n")
        elif arguments.command == "check":
            check(state, arguments.bash)
        else:
            finish(state, folder, arguments.result)
    except NotReusableError as error:
        sys.stderr.write(f"Local CI records: {error}\n")
        return FAILED_STATUS
    except (OSError, ValueError, KeyError, SubprocessError) as error:
        sys.stderr.write(f"Local CI records: {arguments.command} failed: {type(error).__name__}: {error}\n")
        return FAILED_STATUS
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
