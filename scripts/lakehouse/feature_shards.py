"""Plan, gather and combine complete feature E2E shards without running feature builds."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import sys
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from scripts.command_flags import Once
from scripts.quality import case_shards

ROOT = Path(__file__).resolve().parents[2]
SUITES = ("sources", "columns")
# The artifact of one shard job: feature_<suite>_shard_<index>_<run id>_<attempt>. Its files start at the suite folder (sources/shard_3/report.json).
SHARD_ARTIFACT = re.compile(r"feature_(sources|columns)_shard_(\d+)_(\d+)_(\d+)")
GATHERED = "gathered.json"


@contextmanager
def timed_case(suite: str, name: str) -> Iterator[float]:
    """Print and flush a case's start and end times, including when the case raises an error."""
    started = time.monotonic()
    stamp = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    sys.stdout.write(f"[timing] start feature {suite} case {name} at {stamp}\n")
    sys.stdout.flush()
    try:
        yield started
    finally:
        stamp = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        sys.stdout.write(f"[timing] end feature {suite} case {name} at {stamp}: {time.monotonic() - started:.3f} s\n")
        sys.stdout.flush()


def case_costs(suite: str) -> dict[str, float]:
    """The saved cost in seconds of each case of the suite (config/quality/feature_case_costs.json)."""
    costs: dict[str, float] = json.loads((ROOT / "config/quality/feature_case_costs.json").read_text(encoding="utf-8"))[suite]
    return costs


def weighted_shards(names: list[str], costs: dict[str, float], count: int) -> list[list[str]]:
    """Pack the cases into ``count`` shards: heaviest first, each into the lightest shard so far (ties: the earlier case, the lower shard).

    A case without a saved cost counts as the median cost. Every case is in exactly one shard, and each shard lists its cases in inventory order.
    """
    known = sorted(costs[name] for name in names if name in costs)
    fallback = known[len(known) // 2] if known else 1.0
    weight = [costs.get(name, fallback) for name in names]
    loads = [0.0] * count
    members: list[list[int]] = [[] for _ in range(count)]
    for index in sorted(range(len(names)), key=lambda position: (-weight[position], position)):
        target = min(range(count), key=lambda shard: (loads[shard], shard))
        members[target].append(index)
        loads[target] += weight[index]
    return [[names[index] for index in sorted(shard)] for shard in members]


def select(names: list[str], shard: str = "", only: list[str] | None = None, suite: str = "") -> list[str]:
    """Select the cases of one-based K/N after applying the optional substring filter.

    With a ``suite`` the shards are packed by the saved case costs over the whole inventory and the filter then applies to the shard; without one, every Nth.
    """
    if len(names) != len(set(names)) or not names:
        raise ValueError("feature case inventory must be nonempty and contain unique names")
    filtered = [name for name in names if not only or any(part in name for part in only)]
    if not filtered:
        raise ValueError("no feature cases match --only")
    if not shard:
        return filtered
    match = re.fullmatch(r"([1-9][0-9]*)/([1-9][0-9]*)", shard)
    if match is None or int(match[1]) > int(match[2]):
        raise ValueError(f"--shard must be K/N with 1 <= K <= N, not {shard!r}")
    index, count = int(match[1]), int(match[2])
    if suite:
        wanted = set(filtered)
        selected = [name for name in weighted_shards(names, case_costs(suite), count)[index - 1] if name in wanted]
    else:
        selected = filtered[index - 1 :: count]
    if not selected:
        raise ValueError(f"shard {shard} has no feature cases")
    return selected


def names_of(suite: str) -> list[str]:
    if suite == "sources":
        from scripts.lakehouse import run_feature_sources_e2e

        return run_feature_sources_e2e.case_names()
    if suite == "columns":
        from scripts.lakehouse import run_feature_columns_e2e

        return run_feature_columns_e2e.case_names()
    raise ValueError(f"unknown feature suite {suite!r}")


def snapshot(suite: str) -> dict[str, str]:
    """Hash the feature implementation and committed dbt inputs, excluding generated project folders."""
    files = [
        ROOT / f"scripts/lakehouse/run_feature_{suite}_e2e.py",
        ROOT / "scripts/lakehouse/feature_shards.py",
        ROOT / "scripts/quality/case_shards.py",
        ROOT / "config/quality/feature_case_costs.json",
        ROOT / "scripts/lakehouse/feature_sources.py",
        ROOT / "scripts/lakehouse/feature_columns.py",
        ROOT / "scripts/lakehouse/feature_allowlist.py",
        ROOT / "data_contracts/lakehouse/gold_contract.json",
        ROOT / "uv.lock",
        ROOT / "pyproject.toml",
        ROOT / "scripts/command_flags.py",
        ROOT / "scripts/process.py",
        ROOT / "scripts/lakehouse/pipeline_build.py",
        ROOT / "scripts/lakehouse/run_gold_e2e.py",
        ROOT / "config/lakehouse/dbt_package_archive.json",
    ]
    files += [
        path
        for path in (ROOT / "dbt").rglob("*")
        if path.is_file() and not {"target", "logs", "dbt_packages"}.intersection(path.relative_to(ROOT / "dbt").parts)
    ]
    return {path.relative_to(ROOT).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest() for path in sorted(files)}


def write_unfinished(directory: Path, name: str, identity: dict[str, Any]) -> None:
    """Write the failed ``name`` that stands until an attempt has its own, so an attempt that raises never leaves an earlier pass in the folder."""
    failed = {**identity, "status": "fail", "problems": ["this attempt did not reach a result, so it proves nothing"]}
    case_shards.replace_text(directory / name, json.dumps(failed, indent=2) + "\n")


def fail_early(suite: str) -> None:
    """Write the failed report of the output folder that a runner's command line names, before anything can refuse the line."""
    read = case_shards.known_arguments(None, ("--output-directory", "--shard", "--only"), ("--list-cases",))
    if read is None or read[0].output_directory is None or read[0].list_cases:
        return
    write_unfinished(Path(read[0].output_directory), "report.json", {"suite": suite, "shard": read[0].shard or "1/1"})


def finish(output: Path, suite: str, shard: str, inventory: list[str], selected: list[str], before: dict[str, str], report: dict[str, Any]) -> dict[str, Any]:
    """Persist one shard's exact membership and candidate identity, failing if inputs changed during execution."""
    actual = [row["case"] for row in report["cases"]]
    problems = []
    if Counter(actual) != Counter(selected):
        problems.append("executed cases differ from the selected shard")
    if snapshot(suite) != before:
        problems.append("feature inputs changed during the run")
    report.update(
        {
            "suite": suite,
            "shard": shard or "1/1",
            "context": case_shards.ci_context(),
            "case_inventory": inventory,
            "selected_cases": selected,
            "source_hashes": before,
            "problems": problems,
        }
    )
    if problems:
        report["status"] = "fail"
    case_shards.replace_text(output / "report.json", json.dumps(report, indent=2) + "\n")
    return report


def gather(downloads: Path, run_id: str, directory: Path) -> dict[str, Any]:
    """Copy the newest attempt's report of each shard of one run from the per-artifact downloads to where ``combine`` reads it.

    Re-run failed jobs starts only the shards that failed, so a run's shard reports sit in the artifacts of several attempts. A shard of another run
    never counts, and an attempt that uploaded no report leaves the earlier attempt's report of that shard in place.
    """
    newest: dict[tuple[str, int], tuple[int, Path]] = {}
    seen: list[str] = []
    for folder in sorted(downloads.iterdir()) if downloads.is_dir() else []:
        found = SHARD_ARTIFACT.fullmatch(folder.name)
        if found is None or found.group(3) != run_id:
            continue
        seen.append(folder.name)
        suite, index, attempt = found.group(1), int(found.group(2)), int(found.group(4))
        report = folder / suite / f"shard_{index}" / "report.json"
        if report.is_file() and attempt > newest.get((suite, index), (0, report))[0]:
            newest[(suite, index)] = (attempt, report)
    reports: dict[str, dict[str, int]] = {}
    for (suite, index), (attempt, report) in sorted(newest.items()):
        target = directory / suite / f"shard_{index}" / "report.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(report, target)
        reports.setdefault(suite, {})[str(index)] = attempt
    record = {"run_id": run_id, "artifacts": seen, "newest_attempt_of_each_report": reports}
    directory.mkdir(parents=True, exist_ok=True)
    (directory / GATHERED).write_text(json.dumps(record, indent=2) + "\n")
    return record


def missing_cause(directory: Path, suite: str, index: int, error: Exception) -> str:
    """Why a shard's report is absent or unreadable, from the record that ``gather`` leaves beside the suite folders."""
    try:
        gathered = json.loads((directory.parent / GATHERED).read_text())
    except (OSError, json.JSONDecodeError):
        return f"{error}. The shard run did not write its report here (it ended before it wrote one, or it ran elsewhere)"
    attempt = gathered.get("newest_attempt_of_each_report", {}).get(suite, {}).get(str(index))
    if attempt is None:
        names = ", ".join(gathered.get("artifacts", [])) or "none"
        return (
            f"no attempt of run {gathered.get('run_id')} uploaded a report for shard {index}: its job did not start, was cancelled or "
            f"ended before it wrote one. Open that job's log. Shard artifacts found for the run: {names}"
        )
    return f"the report of attempt {attempt} cannot be read: {error}"


def combine(suite: str, count: int, directory: Path) -> dict[str, Any]:
    """Require a successful report of this CI run from every shard with the current candidate and exactly the expected cases.

    Until the attempt has its result, ``combined.json`` says fail.
    """
    write_unfinished(directory, "combined.json", {"suite": suite, "shards": count})
    inventory = names_of(suite)
    identity = snapshot(suite)
    rows: list[dict[str, Any]] = []
    problems: list[str] = []
    if count < 1 or count > len(inventory):
        raise ValueError("shard count must be between 1 and the number of cases")
    for index in range(1, count + 1):
        shard = f"{index}/{count}"
        path = directory / f"shard_{index}" / "report.json"
        try:
            report = json.loads(path.read_text())
        except (OSError, json.JSONDecodeError) as error:
            problems.append(f"missing or invalid shard {shard}: {missing_cause(directory, suite, index, error)}")
            continue
        expected = select(inventory, shard, suite=suite)
        if not isinstance(report, dict):
            problems.append(f"invalid shard {shard}: report is not an object")
            continue
        if report.get("suite") != suite or report.get("shard") != shard:
            problems.append(f"shard {shard}: suite or shard identity differs")
        provenance = case_shards.other_run(report.get("context"))
        if provenance:
            problems.append(f"shard {shard} {provenance}")
        if report.get("status") != "pass" or report.get("problems"):
            problems.append(f"shard {shard}: did not pass")
        if report.get("source_hashes") != identity or report.get("case_inventory") != inventory:
            problems.append(f"shard {shard}: candidate or case inventory differs")
        cases = report.get("cases")
        if not isinstance(cases, list) or any(not isinstance(row, dict) or not isinstance(row.get("case"), str) or row.get("ok") is not True for row in cases):
            problems.append(f"shard {shard}: invalid or failed case results")
            continue
        names = [row["case"] for row in cases]
        if Counter(names) != Counter(expected) or report.get("selected_cases") != expected:
            problems.append(f"shard {shard}: missing, repeated or unexpected cases")
        rows.extend(cases)
    if Counter(row["case"] for row in rows) != Counter(inventory):
        problems.append("combined cases do not cover every expected case exactly once")
    result = {
        "written_utc": datetime.now(UTC).isoformat(),
        "suite": suite,
        "shards": count,
        "source_hashes": identity,
        "case_inventory": inventory,
        "cases": rows,
        "problems": problems,
        "status": "fail" if problems else "pass",
    }
    case_shards.write_combined(directory, result)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, epilog=case_shards.RUN_HELP)
    parser.add_argument("command", choices=("plan", "combine", "gather"))
    parser.add_argument("--suite", action=Once, choices=SUITES)
    parser.add_argument("--count", type=int)
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--downloads", type=Path, help="gather: the folder with one subfolder per downloaded shard artifact")
    parser.add_argument("--run-id", help="gather: the workflow run whose shard artifacts count")
    read = case_shards.known_arguments(None, ("--suite", "--count", "--directory", "--downloads", "--run-id"))
    if read is not None and read[0].directory is not None and next((word for word in read[1] if word in ("plan", "combine", "gather")), None) == "combine":
        write_unfinished(Path(read[0].directory), "combined.json", {"suite": read[0].suite, "shards": read[0].count})
    args = parser.parse_args()
    if args.command == "gather":
        if args.downloads is None or args.run_id is None or args.directory is None:
            parser.error("gather requires --downloads, --run-id and --directory")
        sys.stdout.write(json.dumps(gather(args.downloads, args.run_id, args.directory), indent=2) + "\n")
        return 0
    if args.suite is None or args.count is None:
        parser.error(f"{args.command} requires --suite and --count")
    try:
        if args.count < 1 or args.count > len(names_of(args.suite)):
            raise ValueError("shard count must be between 1 and the number of cases")
        if args.command == "plan":
            names = names_of(args.suite)
            result = {
                "suite": args.suite,
                "case_inventory": names,
                "source_hashes": snapshot(args.suite),
                "shards": {f"{index}/{args.count}": select(names, f"{index}/{args.count}", suite=args.suite) for index in range(1, args.count + 1)},
            }
        else:
            if args.directory is None:
                parser.error("combine requires --directory")
            result = combine(args.suite, args.count, args.directory)
    except ValueError as error:
        parser.error(str(error))
    sys.stdout.write(json.dumps(result, indent=2) + "\n")
    return int(result.get("status") == "fail")


if __name__ == "__main__":
    raise SystemExit(main())
