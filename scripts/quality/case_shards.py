"""Plan, record and combine case shards for any E2E runner or check that splits its cases into independent parts.

A suite names its cases in a fixed inventory order. The helper packs them into ``--shard K/N`` by the saved cost of each case
(``config/quality/shard_costs.json``), heaviest first, each into the lightest shard so far, so the assignment is a pure function of the inventory and the
costs. Each shard writes one manifest of the cases it selected and ran, and ``combine`` fails when a shard is missing or belongs to another CI run or commit, a
case is missing, a case runs twice or a case failed. The same rules serve every suite, in place of one combine step per suite. Run from the repository root:

    .venv/bin/python -m scripts.quality.case_shards plan --suite <name> --inventory <cases.json> --count <N>
    .venv/bin/python -m scripts.quality.case_shards select --suite <name> --inventory <cases.json> --shard <K/N>
    .venv/bin/python -m scripts.quality.case_shards combine --suite <name> --inventory <cases.json> --count <N> --directory <folder>

``combine`` reads ``<folder>/shard_<K>/manifest.json`` for every K and writes ``<folder>/combined.json``. Outside GitHub a run is named by ``CI_LOCAL_RUN``:
``scripts/run_ci.sh`` sets it for its workers, and a person who starts shards by hand sets one new value for the shards and their combine step.
E2E: ``.venv/bin/python -m scripts.quality.run_case_shards_e2e``.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import math
import os
import re
import sys
import tempfile
import time
from collections import Counter
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from scripts.command_flags import Once
from scripts.process import run_command

ROOT = Path(__file__).resolve().parents[2]
COSTS = ROOT / "config" / "quality" / "shard_costs.json"
SHARD = re.compile(r"([1-9][0-9]*)/([1-9][0-9]*)")
# The longest deadline a case may have: well under the six hours a hosted job may run, so a typo cannot leave a hung case waiting for a day.
MAX_DEADLINE_SECONDS = 7200.0
GIT_SECONDS = 60.0
RUN_HELP = "Outside GitHub, set CI_LOCAL_RUN to one value for the shards and their combine step (a new value for each run). A combine step without it fails."
# The lock file of a result folder, and the longest wait for it: a write is a few milliseconds, so a longer hold is a stuck writer.
LOCK_FILE = ".write.lock"
LOCK_SECONDS = 60.0
LOCK_POLL_SECONDS = 0.05


def check_deadline(seconds: float) -> float:
    """The deadline of a case when it is finite, above 0 and at most ``MAX_DEADLINE_SECONDS``; any other value (``nan`` never expires) raises ``ValueError``."""
    if not math.isfinite(seconds) or not 0 < seconds <= MAX_DEADLINE_SECONDS:
        raise ValueError(f"the deadline must be a finite number of seconds above 0 and at most {MAX_DEADLINE_SECONDS:g}, not {seconds!r}")
    return seconds


def parse_shard(text: str) -> tuple[int, int]:
    """Read one-based ``K/N`` into (K, N)."""
    match = SHARD.fullmatch(text)
    if match is None or int(match[1]) > int(match[2]):
        raise ValueError(f"--shard must be K/N with 1 <= K <= N, not {text!r}")
    return int(match[1]), int(match[2])


def check_inventory(names: list[str]) -> None:
    if not names or len(names) != len(set(names)):
        raise ValueError("the case inventory must be nonempty and contain unique names")


def check_count(names: list[str], count: int) -> None:
    if count < 1 or count > len(names):
        raise ValueError("the shard count must be between 1 and the number of cases")


def saved_costs(suite: str, path: Path = COSTS) -> dict[str, float]:
    """The saved cost in seconds of each case of the suite; a suite or a case without a saved cost counts as the median cost when packing."""
    suites = json.loads(path.read_text(encoding="utf-8")).get("suites", {})
    costs = suites.get(suite, {}) if isinstance(suites, dict) else {}
    for name, cost in costs.items():
        if isinstance(cost, bool) or not isinstance(cost, int | float) or cost <= 0:
            raise ValueError(f"the saved costs must be positive numbers: {name!r} of suite {suite!r} is {cost!r}")
    return {name: float(cost) for name, cost in costs.items()}


def weighted_shards(names: list[str], costs: dict[str, float], count: int) -> list[list[str]]:
    """Pack the cases into ``count`` shards: heaviest first, each into the lightest shard so far (ties: the earlier case, the lower shard).

    A case without a saved cost counts as the median saved cost, or as 1 when no case has one, which gives round robin in inventory order. Every case is in
    exactly one shard, and each shard lists its cases in inventory order.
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


def select(names: list[str], shard: str, costs: dict[str, float]) -> list[str]:
    """The cases of one-based K/N."""
    check_inventory(names)
    index, count = parse_shard(shard)
    check_count(names, count)
    return weighted_shards(names, costs, count)[index - 1]


def ci_context() -> dict[str, str]:
    """The CI run of a manifest or a gate: GitHub's commit, run id and attempt, or outside GitHub the checked-out commit and the run in ``CI_LOCAL_RUN``.

    A commit or a run that nothing names is empty, and ``other_run`` accepts no manifest then.
    """
    hosted = {
        name: os.environ.get(variable, "") for name, variable in (("sha", "GITHUB_SHA"), ("run_id", "GITHUB_RUN_ID"), ("run_attempt", "GITHUB_RUN_ATTEMPT"))
    }
    if hosted["run_id"]:
        return hosted
    commit = run_command("git", ["rev-parse", "--verify", "--quiet", "HEAD"], cwd=ROOT, timeout=GIT_SECONDS).stdout.strip()
    return {"sha": commit, "run_id": os.environ.get("CI_LOCAL_RUN", ""), "run_attempt": "local"}


def name_local_run() -> None:
    """Name the run of a command that starts its shards and combines them itself, unless ``CI_LOCAL_RUN`` names it already."""
    if not os.environ.get("CI_LOCAL_RUN"):
        os.environ["CI_LOCAL_RUN"] = f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}_{os.getpid()}"


def same_run(context: Any, here: dict[str, str]) -> bool:
    """Whether a manifest's context is this run of this commit. Its attempt can be an earlier one: a rerun of the failed jobs starts no shard that passed."""
    if not isinstance(context, dict) or {**context, "run_attempt": here["run_attempt"]} != here:
        return False
    attempt, latest = context.get("run_attempt"), here["run_attempt"]
    return attempt == latest or (isinstance(attempt, str) and attempt.isdecimal() and latest.isdecimal() and int(attempt) < int(latest))


def other_run(context: Any) -> str:
    """What is wrong when a manifest's context is not this run (``same_run``), as the end of a sentence that starts with the shard; empty when it is."""
    here = ci_context()
    if not here["run_id"]:
        return "cannot be matched, because nothing names this run: set CI_LOCAL_RUN to one value for the shards and their combine step"
    if not here["sha"]:
        return "cannot be matched, because the commit of this run is not known"
    return "" if same_run(context, here) else f"belongs to another CI run: {context} instead of {here}"


def inventory_sha256(names: list[str]) -> str:
    return hashlib.sha256(json.dumps(names).encode()).hexdigest()


@contextmanager
def folder_lock(directory: Path) -> Iterator[None]:
    """Hold the exclusive lock of a result folder, so that one writer at a time replaces a file in it; waiting past ``LOCK_SECONDS`` raises."""
    descriptor = os.open(directory / LOCK_FILE, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        end = time.monotonic() + LOCK_SECONDS
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= end:
                    raise TimeoutError(f"the write lock of {directory} was still held after {LOCK_SECONDS:g} s") from None
                time.sleep(LOCK_POLL_SECONDS)
        yield
    finally:
        os.close(descriptor)


def replace_text(path: Path, text: str) -> None:
    """Replace ``path`` with ``text`` whole, from a staging file that no other writer shares, under the lock of its folder."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with folder_lock(path.parent):
        descriptor, name = tempfile.mkstemp(dir=path.parent, prefix=f"{path.name}.", suffix=".partial")
        staging = Path(name)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                os.fchmod(handle.fileno(), 0o644)
                handle.write(text)
            staging.replace(path)
        finally:
            staging.unlink(missing_ok=True)


def replace_manifest(directory: Path, manifest: dict[str, Any]) -> None:
    replace_text(directory / "manifest.json", json.dumps(manifest, indent=2) + "\n")


def write_started(directory: Path, suite: str, shard: str) -> None:
    """Write the failed manifest that stands until a shard attempt has its own, so a retry that raises never leaves an earlier pass in the folder."""
    problems = ["this attempt of the shard is in progress or did not reach a result, so it proves nothing"]
    replace_manifest(directory, {"suite": suite, "shard": shard, "context": ci_context(), "problems": problems, "status": "fail"})


def write_started_at(directory: Path, suite: str | None, shard: str | None) -> None:
    """``write_started`` in the ``shard_<K>`` folder of a run directory; a shard that is not K/N names no folder, so nothing is written."""
    try:
        index = parse_shard(shard or "")[0]
    except ValueError:
        return
    write_started(directory / f"shard_{index}", suite or "", shard or "")


def known_arguments(argv: Sequence[str] | None, options: Sequence[str], flags: Sequence[str] = ()) -> tuple[argparse.Namespace, list[str]] | None:
    """Read the named ``options`` (each with a value) and ``flags`` of a command line before its full parse, which may refuse the line.

    A shard CLI uses this to learn its run folder and write its failed result first. Name every option of the full parser, so that an abbreviation means
    the same here. A repeated option gives its last value, so that the failed result is still written; the full parser refuses the repeat.
    Returns the values and the arguments that are left, or None for a request for help or a line that cannot be read.
    """
    parser = argparse.ArgumentParser(add_help=False, exit_on_error=False)
    parser.add_argument("-h", "--help", action="store_true")
    for flag in flags:
        parser.add_argument(flag, action="store_true")
    for option in options:
        parser.add_argument(option, nargs="?", action="append")
    try:
        known, rest = parser.parse_known_args(argv)
    except argparse.ArgumentError:
        return None
    values = {name: value[-1] if isinstance(value, list) else value for name, value in vars(known).items()}
    return None if known.help else (argparse.Namespace(**values), rest)


def write_manifest(
    directory: Path, suite: str, shard: str, inventory: list[str], selected: list[str], rows: list[dict[str, Any]], shared: dict[str, Any] | None = None
) -> dict[str, Any]:
    """Write the manifest of one shard: the cases it selected and the rows (``case``, ``ok``, ``seconds``, and the detail of the case) of the cases it ran.

    ``shared`` is what every shard of the suite must hold alike, such as the result of a baseline run; ``combine`` refuses shards whose ``shared`` differ.
    The status is ``fail`` when the cases that ran are not the cases selected, each once, or when a case failed.
    """
    problems = []
    if Counter(row["case"] for row in rows) != Counter(selected):
        problems.append("the cases that ran differ from the selected cases")
    if any(row.get("ok") is not True for row in rows):
        problems.append("a case failed")
    manifest = {
        "suite": suite,
        "shard": shard,
        "context": ci_context(),
        "inventory_sha256": inventory_sha256(inventory),
        "selected_cases": selected,
        "shared": shared or {},
        "cases": rows,
        "problems": problems,
        "status": "fail" if problems else "pass",
    }
    replace_manifest(directory, manifest)
    return manifest


def shard_problems(manifest: Any, suite: str, shard: str, inventory: list[str], expected: list[str]) -> list[str]:
    """What is wrong with one shard's manifest, judged against the inventory and the shard's expected cases."""
    if not isinstance(manifest, dict):
        return [f"invalid shard {shard}: the manifest is not an object"]
    problems = []
    if manifest.get("suite") != suite or manifest.get("shard") != shard:
        problems.append(f"shard {shard}: another suite or shard")
    provenance = other_run(manifest.get("context"))
    if provenance:
        problems.append(f"shard {shard} {provenance}")
    if manifest.get("status") != "pass" or manifest.get("problems"):
        problems.append(f"shard {shard}: did not pass")
    if manifest.get("inventory_sha256") != inventory_sha256(inventory):
        problems.append(f"shard {shard}: another case inventory")
    rows = manifest.get("cases")
    if not isinstance(rows, list) or any(not isinstance(row, dict) or not isinstance(row.get("case"), str) or row.get("ok") is not True for row in rows):
        return [*problems, f"shard {shard}: a case failed or the manifest is invalid"]
    if Counter(row["case"] for row in rows) != Counter(expected) or manifest.get("selected_cases") != expected:
        problems.append(f"shard {shard}: missing, repeated or unexpected cases")
    return problems


def write_combined(directory: Path, result: dict[str, Any]) -> None:
    replace_text(directory / "combined.json", json.dumps(result, indent=2) + "\n")


def write_unfinished(directory: Path, identity: dict[str, Any]) -> None:
    """Write the failed result that stands until a combine attempt has its own, so an attempt that raises never leaves an earlier pass in the folder."""
    write_combined(directory, {**identity, "status": "fail", "problems": ["this combine attempt did not reach a result, so it proves nothing"]})


def collect(suite: str, inventory: list[str], count: int, directory: Path, costs: dict[str, float]) -> dict[str, Any]:
    """Require a passing manifest from every shard with exactly its expected cases, and every case of the inventory once in all.

    The combined rows are the rows of the shards in inventory order, each with every field of its shard row and the ``shard`` that ran it. Every shard must
    hold the same ``shared`` baseline.
    """
    check_inventory(inventory)
    check_count(inventory, count)
    rows: list[dict[str, Any]] = []
    problems: list[str] = []
    shared: dict[str, Any] | None = None
    for index in range(1, count + 1):
        shard = f"{index}/{count}"
        try:
            manifest = json.loads((directory / f"shard_{index}" / "manifest.json").read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            problems.append(f"missing or invalid shard {shard}: {error}")
            continue
        problems.extend(shard_problems(manifest, suite, shard, inventory, select(inventory, shard, costs)))
        if isinstance(manifest, dict):
            held = manifest.get("shared") if isinstance(manifest.get("shared"), dict) else {}
            if shared is None:
                shared = held
            elif held != shared:
                problems.append(f"shard {shard}: its baseline differs from the baseline of the first shard that was read")
            if isinstance(manifest.get("cases"), list):
                rows.extend({**row, "shard": shard} for row in manifest["cases"] if isinstance(row, dict))
    if not all(isinstance(row.get("case"), str) for row in rows) or Counter(row["case"] for row in rows) != Counter(inventory):
        problems.append("the combined cases do not cover every case of the inventory exactly once")
    else:
        position = {name: number for number, name in enumerate(inventory)}
        rows.sort(key=lambda row: position[row["case"]])
    result = {
        "suite": suite,
        "shards": count,
        "inventory_sha256": inventory_sha256(inventory),
        "shared": shared or {},
        "cases": rows,
        "problems": problems,
        "status": "fail" if problems else "pass",
    }
    return result


def combine(suite: str, inventory: list[str], count: int, directory: Path, costs: dict[str, float]) -> dict[str, Any]:
    write_unfinished(directory, {"suite": suite, "shards": count})
    result = collect(suite, inventory, count, directory, costs)
    write_combined(directory, result)
    return result


def valid_seconds(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool) and value >= 0 and math.isfinite(value)


def read_inventory(path: Path) -> list[str]:
    names = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(names, list) or not all(isinstance(name, str) for name in names):
        raise ValueError(f"{path} must hold a JSON list of case names")
    return names


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None, epilog=RUN_HELP)
    parser.add_argument("command", choices=("plan", "select", "combine"))
    parser.add_argument("--suite", action=Once, required=True)
    parser.add_argument("--inventory", type=Path, required=True, help="JSON list of the case names of the suite, in inventory order")
    parser.add_argument("--costs", type=Path, default=COSTS)
    parser.add_argument("--count", type=int, help="the number of shards (plan and combine)")
    parser.add_argument("--shard", action=Once, help="one-based K/N (select)")
    parser.add_argument("--directory", type=Path, help="the folder of the shard_<K> folders (combine)")
    read = known_arguments(None, ("--suite", "--inventory", "--costs", "--count", "--shard", "--directory"))
    if read is not None and read[0].directory is not None and next((word for word in read[1] if word in ("plan", "select", "combine")), None) == "combine":
        write_unfinished(Path(read[0].directory), {"suite": read[0].suite, "shards": read[0].count})
    args = parser.parse_args()
    try:
        names = read_inventory(args.inventory)
        check_inventory(names)
        costs = saved_costs(args.suite, args.costs)
        if args.command == "select":
            if args.shard is None:
                parser.error("select requires --shard")
            result: dict[str, Any] = {"suite": args.suite, "shard": args.shard, "cases": select(names, args.shard, costs)}
        else:
            if args.count is None:
                parser.error(f"{args.command} requires --count")
            check_count(names, args.count)
            if args.command == "plan":
                shards = weighted_shards(names, costs, args.count)
                result = {
                    "suite": args.suite,
                    "inventory_sha256": inventory_sha256(names),
                    "shards": {f"{index}/{args.count}": cases for index, cases in enumerate(shards, 1)},
                }
            else:
                if args.directory is None:
                    parser.error("combine requires --directory")
                result = combine(args.suite, names, args.count, args.directory, costs)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    sys.stdout.write(json.dumps(result, indent=2) + "\n")
    return int(result.get("status") == "fail")


if __name__ == "__main__":
    raise SystemExit(main())
