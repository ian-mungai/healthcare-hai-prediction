"""The changed-file checks that start the pre-push run, before its long groups (scripts/quality/pre_push.py).

They read only the files the pushed range changed and take a few minutes:

- ``ruff_format`` and ``ruff_check`` on the changed Python files;
- ``mypy`` on the changed Python files that the type check covers (the files in ``config/quality/mypy_runtimes.json`` under ``pending`` wait for their runtime)
  and on every covered file that imports a changed or deleted module (scripts/quality/typecheck_importers.py), so a removed Python name fails where it is used;
- ``sqlfluff`` on the changed dbt SQL files;
- ``docker_calls``, the Docker-call guard, and ``ci_group_files``, the guard of the check group files, which run for every range.

The steps run at once. Every step has the deadline ``pre_push.changed_file_seconds`` of config/quality/ci_groups.json and fails visibly with its name. The
run exits 1 when any step fails, and the pre-push run then stops before the long groups.

    .venv/bin/python -m scripts.quality.ci_changed_files --from <sha> --to <sha> [--root DIR] [--only NAME]...
    .venv/bin/python -m scripts.quality.ci_changed_files --file <path> [--file <path>] [--root DIR] [--only NAME]...

E2E: ``.venv/bin/python -m scripts.quality.run_ci_groups_e2e --selection-only``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from scripts.command_flags import Once
from scripts.lakehouse import dbt_package_archive
from scripts.process import CompletedProcess, TimeoutExpired, run_command
from scripts.quality import typecheck, typecheck_importers

CONFIG = Path("config/quality/ci_groups.json")
GIT_SECONDS = 120
NAMES = ("ruff_format", "ruff_check", "mypy", "sqlfluff", "docker_calls", "ci_group_files")


def changed_in_range(root: Path, start: str, end: str) -> list[str]:
    """The added, copied, modified and renamed paths from ``start`` to ``end``."""
    result = run_command("git", ["-C", str(root), "diff", "--name-only", "--diff-filter=ACMR", start, end], timeout=GIT_SECONDS, check=True)
    return [line for line in result.stdout.splitlines() if line]


def covered_by_mypy(files: list[str]) -> list[str]:
    """The files the type check covers: all but those that wait for their runtime (``pending`` in config/quality/mypy_runtimes.json)."""
    pending = json.loads(typecheck.CONFIG.read_text(encoding="utf-8"))["pending"]
    waiting = typecheck.pending_by_import(typecheck.source_files(), pending)
    return [path for path in files if path not in waiting]


def deleted_in_range(root: Path, start: str, end: str) -> list[str]:
    """The paths deleted from ``start`` to ``end``, a rename counting as a deletion of its old path."""
    result = run_command("git", ["-C", str(root), "diff", "--name-only", "--no-renames", "--diff-filter=D", start, end], timeout=GIT_SECONDS, check=True)
    return [line for line in result.stdout.splitlines() if line]


def no_importers(paths: list[str]) -> list[str]:
    return []


def steps(
    root: Path,
    files: list[str],
    covered: Callable[[list[str]], list[str]] = covered_by_mypy,
    importers: Callable[[list[str]], list[str]] = no_importers,
) -> list[dict[str, Any]]:
    """The checks for the changed files: name and the files each reads. A check with no file to read is left out.

    ``importers`` returns the covered files that import the given changed Python paths; MyPy reads them with the changed files that it covers.
    """
    python = [path for path in files if path.endswith(".py")]
    sql = [path for path in files if path.startswith("dbt/") and path.endswith(".sql")]
    chosen: list[dict[str, Any]] = []
    if python:
        chosen.append({"name": "ruff_format", "files": python})
        chosen.append({"name": "ruff_check", "files": python})
    typed = covered(python) if python else []
    typed += [path for path in importers(python) if path not in typed]
    if typed:
        chosen.append({"name": "mypy", "files": typed})
    if sql:
        chosen.append({"name": "sqlfluff", "files": [f"./{path}" for path in sql]})
    chosen.append({"name": "docker_calls", "files": []})
    chosen.append({"name": "ci_group_files", "files": []})
    return chosen


def launch(root: Path, step: dict[str, Any], seconds: int) -> CompletedProcess[str]:
    """Start the step's command, written out with literal programs and modules for the Docker-call guard."""
    name, listed = step["name"], step["files"]
    if name == "ruff_format":
        return run_command(sys.executable, ["-m", "ruff", "format", "--check", *listed], cwd=root, timeout=seconds)
    if name == "ruff_check":
        return run_command(sys.executable, ["-m", "ruff", "check", *listed], cwd=root, timeout=seconds)
    if name == "mypy":
        return run_command(sys.executable, ["-m", "mypy", "--check-untyped-defs", "--disallow-untyped-defs", "--", *listed], cwd=root, timeout=seconds)
    if name == "sqlfluff":
        environment = {**os.environ, **dbt_package_archive.dbt_setting(root / "dbt")}
        return run_command(".tools/sqlfluff/bin/sqlfluff", ["lint", "--config", ".sqlfluff", *listed], cwd=root, env=environment, timeout=seconds)
    if name == "docker_calls":
        return run_command(sys.executable, ["-m", "scripts.quality.docker_calls"], cwd=root, timeout=seconds)
    return run_command(sys.executable, ["-m", "scripts.quality.ci_group_files", "--root", str(root)], cwd=root, timeout=seconds)


def run_step(root: Path, step: dict[str, Any], seconds: int) -> dict[str, Any]:
    started = time.monotonic()
    error = ""
    try:
        result = launch(root, step, seconds)
        code, text = result.returncode, result.stdout + result.stderr
    except TimeoutExpired:
        code, text, error = 1, "", f"check {step['name']} exceeded its deadline of {seconds} seconds and was stopped"
    except (FileNotFoundError, dbt_package_archive.ArchiveError) as missing:
        code, text, error = 1, "", f"check {step['name']} could not start: {missing}"
    return {"name": step["name"], "exit": code, "seconds": round(time.monotonic() - started, 1), "output": text, "error": error}


def run(root: Path, files: list[str], only: Sequence[str] = (), base: str = "HEAD", deleted: Sequence[str] = ()) -> int:
    config = json.loads((root / CONFIG).read_text(encoding="utf-8"))
    seconds = int(config["pre_push"]["changed_file_seconds"])
    removed = [path for path in deleted if path.endswith(".py")]

    def importers(python: list[str]) -> list[str]:
        return typecheck_importers.covered(typecheck_importers.importing_files(root, base, [*python, *removed]))

    try:
        chosen = [step for step in steps(root, files, importers=importers if not only or "mypy" in only else no_importers) if not only or step["name"] in only]
    except (ValueError, OSError, TimeoutExpired) as error:
        sys.stdout.write(f"changed-file checks: the import graph failed: {error}\n")
        return 1
    sys.stdout.write(f"changed-file checks: {len(files)} changed files, checks {', '.join(step['name'] for step in chosen) or 'none'}\n")
    sys.stdout.flush()
    with ThreadPoolExecutor(max_workers=max(1, len(chosen))) as pool:
        results = list(pool.map(lambda step: run_step(root, step, seconds), chosen))
    for result in results:
        sys.stdout.write(f"changed-file checks: {'PASS' if result['exit'] == 0 else 'FAIL'} {result['name']} ({result['seconds']} s)\n")
        if result["exit"] != 0:
            sys.stdout.write("\n".join(result["output"].splitlines()[-40:]) + "\n" + result["error"] + "\n")
    failed = [result["name"] for result in results if result["exit"] != 0]
    if failed:
        sys.stdout.write(f"changed-file checks: failed: {', '.join(failed)}\n")
        return 1
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--from", action=Once, dest="start", default="")
    parser.add_argument("--to", action=Once, dest="end", default="")
    parser.add_argument("--file", action="append", default=[], help="a changed path (instead of --from and --to)")
    parser.add_argument(
        "--only", action="append", default=[], choices=("", *NAMES), help="run this check only; repeat it for more. An empty name selects every check"
    )
    args = parser.parse_args(argv)
    root = args.root.resolve()
    deleted: list[str] = []
    if args.file:
        files = args.file
    elif args.start and args.end:
        files = changed_in_range(root, args.start, args.end)
        deleted = deleted_in_range(root, args.start, args.end)
    else:
        sys.stderr.write("give --from and --to, or at least one --file\n")
        return 2
    return run(root, files, () if "" in args.only else args.only, args.start or "HEAD", deleted)


if __name__ == "__main__":
    raise SystemExit(main())
