"""Run the role boundary check and its planted defects as independent items, here in a bounded pool or as CI shards, and combine the shards.

Two suites split like ``policy_script_defects``. ``role_boundary_checks`` has the items ``graph``, ``names`` and one ``case:<name>`` for each declared
activation case. ``role_boundary_defects`` has the item ``baseline`` and one item for each planted defect. Each item runs in its own child process, on its
own copy of the initialized workspace, in a session of its own, with its own deadline: an item that runs past it is stopped with every process it started and
fails visibly. An item passes only when its process exits 0 and leaves a complete result file. ``--shard K/N`` runs the items that
``scripts/quality/case_shards.py`` packs into shard K by their saved costs (suite names in ``config/quality/shard_costs.json``) and writes the manifest that
``combine`` reads, with the whole result of each item. ``combine`` writes the rows of the shards in inventory order, each with the shard that ran it, and for
the checks the problems and the ``activation_cases`` report of the serial check. Run from the repository root:

    .venv/bin/python -m scripts.infrastructure.role_boundary_shards run --suite role_boundary_checks --shard 1/8 --directory <folder> --workers 2
    .venv/bin/python -m scripts.infrastructure.role_boundary_shards combine --suite role_boundary_checks --count 8 --directory <folder>

Terraform is initialized offline: ``TF_CLI_ARGS_init=-plugin-dir=<providers folder>`` (a hosted run sets ``TF_PLUGIN_CACHE_DIR``).
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from scripts.command_flags import Once
from scripts.infrastructure import role_boundary_checks as checks
from scripts.infrastructure import role_boundary_matrix as matrix
from scripts.infrastructure import terraform_eval as terraform
from scripts.infrastructure.phase_timer import PhaseTimer, cpu_seconds
from scripts.infrastructure.policy_workspace import require_confirmed_stop, stop_record, temporary_workspace, until_unconfirmed
from scripts.process import LaunchesNotStopped, LaunchPool, ProcessGroupSurvived, TimeoutExpired, run_command
from scripts.quality import case_shards

REPO_ROOT = Path(__file__).resolve().parents[2]
CHECKS, DEFECTS = "role_boundary_checks", "role_boundary_defects"
SUITES = (CHECKS, DEFECTS)
# The shard jobs of .github/workflows/ci.yml (policy_role_boundaries) and the counts of their combine step.
SHARDS = {CHECKS: 8, DEFECTS: 17}
GRAPH, NAMES, BASELINE, CASE = "graph", "names", "baseline", "case:"
# One item plans two environments of one case, or one defect's steps, on a runner with two cores; a hung Terraform is stopped here and its item fails. The
# longest item (755 CPU s, 216 s wall on the Mac with two workers, Dec 11 2026) is bound by the two hosted cores at about 2.0 times the Mac CPU time: about 12.6
# minutes hosted. The deadline is 2 times that, under the timeout of the job that runs it alone.
ITEM_SECONDS = 1500.0
BUILD_SECONDS = 900.0
MODULE = "scripts.infrastructure.role_boundary_shards"
RESULT_FILE = "result.json"
PROBLEM_LINES = 12


def default_workers() -> int:
    """Half the processors, at least one: each item runs Terraform, which is itself parallel."""
    return max(1, (os.cpu_count() or 2) // 2)


def inventory(suite: str, repository: Path = REPO_ROOT) -> list[str]:
    """The items of the suite in a fixed order: the checks (``graph``, ``names``, the declared cases in registry order) or the baseline and the defects."""
    if suite == CHECKS:
        return [GRAPH, NAMES, *(f"{CASE}{case.name}" for case in matrix.expand_cases(matrix.load_registry(repository)))]
    if suite == DEFECTS:
        return [BASELINE, *checks.defects()]
    raise ValueError(f"unknown suite {suite!r}; the suites are {', '.join(SUITES)}")


# The work of one item, in the child process. Each returns a JSON object that the parent keeps and that the merge steps read.


def plan_case(workspace: checks.Workspace, case: str) -> dict[str, Any]:
    """Plan one declared case in each environment and judge it: the same calls as ``check_plan``, for one case, one plan at a time."""
    try:
        registry = matrix.load_registry(workspace.root)
        variables = terraform.variable_values(workspace.iam, checks.STACK_VARIABLES)
        environments = terraform.console_json(workspace.iam, "local.supported_environments", checks.STACK_VARIABLES)
        problems = matrix.registry_problems(registry, variables, environments)
        if problems:
            return {"fatal": problems}
        outcome = matrix.plan_cases(workspace.iam, registry, variables, environments, checks.JUDGE, [case], workers=1)
    except (terraform.TerraformError, OSError, ValueError, KeyError) as error:
        return {"fatal": [str(error)]}
    planned = [
        {
            "environment": item.environment,
            "planned": item.planned,
            "refused": item.refused,
            "refusal_declared": item.refusal_declared,
            "problems": item.problems,
            "instances": sorted(item.instances),
        }
        for item in outcome.planned
    ]
    created = sorted({checks.instance_base(address) for item in outcome.planned for address in item.instances})
    return {"planned": planned, "problems": outcome.problems, "created": created}


def run_item(suite: str, workspace: checks.Workspace, name: str) -> dict[str, Any]:
    """The result of one item on its own workspace."""
    if suite == CHECKS:
        if name == GRAPH:
            problems, decided = checks.check_graphs(workspace)
            return {"problems": problems, "decided": sorted(decided)}
        if name == NAMES:
            return {"problems": checks.check_names(workspace)}
        return plan_case(workspace, name.removeprefix(CASE))
    if name == BASELINE:
        return checks.baseline_row(workspace)
    return checks.defect_row(workspace, name, checks.defects()[name])


def strings(value: object) -> bool:
    return isinstance(value, list) and all(isinstance(item, str) and item.strip() for item in value)


def plan_ok(name: str, result: dict[str, Any], environments: Sequence[str], root: Path) -> bool:
    """Require one successful plan or declared refusal per environment and derive coverage from the actual instances."""
    plans = result.get("planned")
    if not isinstance(plans, list) or not environments or not strings(environments) or len(set(environments)) != len(environments):
        return False
    remaining = set(environments)
    created: set[str] = set()
    declaration = matrix.load_registry(root)["refused"].get(name.removeprefix(CASE))
    for plan in plans:
        if not isinstance(plan, dict) or plan.get("problems") != [] or not strings(plan.get("instances")):
            return False
        environment = plan.get("environment")
        if not isinstance(environment, str) or environment not in remaining:
            return False
        remaining.remove(environment)
        if declaration is not None and environment in declaration.get("environments", [environment]):
            text = plan.get("refused")
            if plan.get("planned") is not False or plan.get("refusal_declared") is not True or plan["instances"]:
                return False
            if not isinstance(text, str) or not text.startswith(matrix.REFUSED) or declaration["precondition"] not in text:
                return False
        elif plan.get("planned") is not True or plan.get("refusal_declared") is not False or "refused" not in plan or plan["refused"] is not None:
            return False
        else:
            # A plan of the stack creates roles, so one that lists none holds no evidence of what it created.
            if not any(checks.split_address(checks.instance_base(address))[2] == checks.ROLE for address in plan["instances"]):
                return False
        created.update(checks.instance_base(address) for address in plan["instances"])
    return not remaining and result.get("created") == sorted(created)


def item_ok(suite: str, name: str, result: dict[str, Any], environments: Sequence[str], root: Path) -> bool:
    """Use the same evidence for an item process and its saved shard row."""
    if suite == DEFECTS:
        return result.get("caught") is True and checks.defect_evidence(name, result)
    if "fatal" in result or result.get("problems") != []:
        return False
    if name == GRAPH:
        return strings(result.get("decided"))
    return name == NAMES or (name.startswith(CASE) and plan_ok(name, result, environments, root))


# The parent: a pool of child processes, one for each item.


def stack_environments(repository: Path) -> list[str]:
    """The environments that Terraform evaluates for the IAM stack of ``repository``, whatever a shard recorded."""
    return terraform.console_json(terraform.initialized_iam_stack(repository), "local.supported_environments", checks.STACK_VARIABLES)


def failed_item(suite: str, name: str, problem: str) -> dict[str, Any]:
    """The result of an item that did not finish: it names the problem and never counts as passed."""
    if suite == DEFECTS:
        return {"defect": name, "caught": False, "found": [problem]}
    return {"problems": [f"{name}: {problem}"]}


def child_problem(code: int, output: str) -> str:
    lines = [line for line in output.strip().splitlines() if line.strip()]
    return f"the item process exited with {code}, so the item did not pass: {' | '.join(lines[-PROBLEM_LINES:])}"


def read_result(path: Path) -> tuple[dict[str, Any] | None, str]:
    """The payload of a complete result file (an object with the item's ``result`` object and its ``cpu_seconds``), or None and the reason it is not one."""
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        return None, f"the result file is missing or not valid JSON ({type(error).__name__}: {error})"
    if not isinstance(payload, dict) or not isinstance(payload.get("result"), dict):
        return None, "the result file is incomplete: it holds no result object"
    seconds = payload.get("cpu_seconds")
    if not case_shards.valid_seconds(seconds):
        return None, "the result file is incomplete: it holds no CPU seconds"
    return payload, ""


def execute(suite: str, base: checks.Workspace, scratch: Path, number: int, name: str, deadline: float, environments: Sequence[str] = ()) -> dict[str, Any]:
    """Copy the workspace, run the item in a child process within ``deadline`` seconds and return its row.

    An item passes only when its process exits 0 within the deadline and leaves a complete result file; any other exit, a missing or partial file or a
    deadline is a failed item. The child leads a session of its own, also inside a launch, so at the deadline the whole tree (Terraform included) is stopped
    and its absence confirmed before this returns.
    """
    started = time.perf_counter()
    workspace = checks.copy_workspace(base, scratch / f"item_{number:03d}")
    row: dict[str, Any] = {"item": name}
    payload: dict[str, Any] | None = None
    retain = False
    what = f"the item process of {name}"
    try:
        with stop_record(workspace.root) as record:
            try:
                outcome = run_command(
                    sys.executable,
                    ["-m", MODULE, "item", "--suite", suite, "--name", name, "--workspace", str(workspace.root), "--roots", "|".join(base.roots)],
                    cwd=REPO_ROOT,
                    env={**os.environ, **record.environment},
                    timeout=deadline,
                    errors="replace",
                    own_session=True,
                    pass_fds=record.pass_fds,
                )
            except ProcessGroupSurvived:
                raise
            except TimeoutExpired:
                require_confirmed_stop(None, record.path, what)
                raise
            require_confirmed_stop(outcome.returncode, record.path, what)
        payload, reason = read_result(workspace.root / RESULT_FILE) if outcome.returncode == 0 else (None, "")
        if payload is not None:
            row.update(result=payload["result"], cpu_seconds=payload["cpu_seconds"])
        elif outcome.returncode == 0:
            row["result"] = failed_item(suite, name, f"the item process exited with 0, but {reason}")
        else:
            row["result"] = failed_item(suite, name, child_problem(outcome.returncode, outcome.stdout + outcome.stderr))
    except (LaunchesNotStopped, ProcessGroupSurvived) as error:
        retain = True
        error.add_note(f"Stop unconfirmed. Retained item workspace at {workspace.root}")
        raise
    except TimeoutExpired:
        row["result"] = failed_item(suite, name, f"ran past its deadline of {deadline:g} s and was stopped")
    finally:
        if not retain:
            shutil.rmtree(workspace.root, ignore_errors=True)
    row.setdefault("cpu_seconds", None)
    row["seconds"] = round(time.perf_counter() - started, 2)
    result = row["result"]
    row["ok"] = payload is not None and item_ok(suite, name, result, environments, base.root)
    if payload is not None and not row["ok"] and not (result.get("fatal") or result.get("problems") or result.get("caught") is False):
        row["result"] = failed_item(suite, name, "the result file contains incomplete or inconsistent evidence")
    return row


@contextmanager
def prepared(repository: Path, timer: PhaseTimer) -> Iterator[tuple[checks.Workspace, Path]]:
    """An initialized workspace of ``repository`` in a scratch folder that ends with the block."""
    with temporary_workspace("role_boundary_items_") as base:
        with timer.phase("build_workspace"):
            workspace = checks.build_workspace(repository, base / "baseline")
        yield workspace, base


def run_items(
    suite: str,
    names: Sequence[str],
    workspace: checks.Workspace,
    scratch: Path,
    workers: int,
    deadline: float,
    timer: PhaseTimer,
    environments: Sequence[str] = (),
) -> list[dict[str, Any]]:
    """Run the items, ``workers`` at a time; the rows come back in the order of ``names`` whatever order the items end in."""
    case_shards.check_deadline(deadline)

    def one(number: int) -> dict[str, Any]:
        return execute(suite, workspace, scratch, number, names[number], deadline, environments)

    with timer.phase("items"), LaunchPool(max_workers=max(1, workers)) as pool:
        return list(pool.map(until_unconfirmed(one), range(len(names))))


# The merge: the problems and the report that the serial check gives, from the results of the items.


def merge_checks(
    results: dict[str, dict[str, Any]],
    cases: Sequence[matrix.Case],
    complete: bool,
    registry: dict[str, Any],
    environments: Sequence[str],
    seconds: float,
    decided: Sequence[str] | None = None,
) -> tuple[list[str], dict[str, Any] | None]:
    """The problems of ``check_role_boundaries`` in its order (graph, matrix, names) and the ``activation_cases`` report, from the item results.

    ``complete`` is true when every declared case is among the items: only then does a decided resource that no case creates count as a problem.
    When ``decided`` is given, coverage compares against that expected inventory rather than the graph item row.
    """
    problems: list[str] = list(results.get(GRAPH, {}).get("problems", []))
    rows = [(case, results[f"{CASE}{case.name}"]) for case in cases if f"{CASE}{case.name}" in results]
    report: dict[str, Any] | None = None
    fatal = next((result["fatal"] for _, result in rows if result.get("fatal")), None)
    if fatal:
        problems += fatal
    elif rows:
        by_name = {case.name: case for case in cases}
        planned = [
            matrix.Planned(
                by_name[case.name],
                item["environment"],
                item["planned"],
                item["refused"],
                item["refusal_declared"],
                list(item["problems"]),
                set(item["instances"]),
            )
            for case, result in rows
            for item in result.get("planned", [])
        ]
        grouped = matrix.group_problems(planned)
        failed = [problem for _, result in rows for problem in result.get("problems", []) if not result.get("planned")]
        created = {instance for _, result in rows for instance in result.get("created", [])}
        expected_decided = set(results.get(GRAPH, {}).get("decided", [])) if decided is None else set(decided)
        missing = sorted(expected_decided - created) if complete and (decided is not None or GRAPH in results) else []
        problems += grouped + [item for item in failed if item not in grouped] + [checks.uncovered_problem(address) for address in missing]
        problems += [checks.retired_created_problem(address) for address in sorted(checks.RETIRED_RESOURCES & created)]
        report = matrix.summary(registry, [case for case, _ in rows], environments, planned, grouped, seconds)
    problems += results.get(NAMES, {}).get("problems", [])
    return problems, report


# The local entry points of the policy E2E: the same problems and the same report as the serial check, in the same order.


def check_role_boundaries_pool(
    repository: Path = REPO_ROOT,
    workers: int = 1,
    deadline: float = ITEM_SECONDS,
    report: dict[str, Any] | None = None,
    only: Sequence[str] | None = None,
    timer: PhaseTimer | None = None,
) -> list[str]:
    """``check_role_boundaries`` with its items in a pool. ``only`` names the cases to plan (the run is then not complete, as with ``matrix:<case>``)."""
    timer = timer or PhaseTimer()
    started = time.perf_counter()
    try:
        with prepared(repository, timer) as (workspace, scratch):
            registry = matrix.load_registry(workspace.root)
            cases = matrix.expand_cases(registry)
            chosen = [case for case in cases if only is None or case.name in only]
            names = [GRAPH, *(f"{CASE}{case.name}" for case in chosen), NAMES]
            environments = terraform.console_json(workspace.iam, "local.supported_environments", checks.STACK_VARIABLES)
            rows = run_items(CHECKS, names, workspace, scratch, workers, deadline, timer, environments)
    except terraform.TerraformError as error:
        return [str(error)]
    results = {row["item"]: row["result"] for row in rows}
    problems, activation = merge_checks(results, chosen, only is None, registry, environments, time.perf_counter() - started)
    if report is not None and activation is not None:
        report["activation_cases"] = activation
    return problems


def role_boundary_defects_pool(
    repository: Path = REPO_ROOT, workers: int = 1, deadline: float = ITEM_SECONDS, only: Sequence[str] | None = None, timer: PhaseTimer | None = None
) -> list[dict[str, Any]]:
    """``role_boundary_defects`` with its items in a pool; ``only`` names the defects to plant, and then the baseline is not run."""
    timer = timer or PhaseTimer()
    try:
        with prepared(repository, timer) as (workspace, scratch):
            names = [BASELINE, *checks.defects()] if only is None else [name for name in checks.defects() if name in only]
            rows = run_items(DEFECTS, names, workspace, scratch, workers, deadline, timer)
    except terraform.TerraformError as error:
        return [{"defect": "baseline", "caught": False, "found": [str(error)]}]
    return [row["result"] for row in rows]


# One shard, and the combine step.


def shard_rows(suite: str, rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """The manifest rows of the items that ran: the case name, whether it passed, its seconds and CPU seconds and its whole result, so the combine step can
    give the report of the serial run."""
    shown = []
    for row in rows:
        entry: dict[str, Any] = {"case": row["item"], "ok": row["ok"], "seconds": row["seconds"], "cpu_seconds": row["cpu_seconds"], "result": row["result"]}
        if suite == CHECKS and row["item"] == GRAPH:
            entry["decided"] = row["result"].get("decided", [])
        if suite == CHECKS and row["item"].startswith(CASE):
            entry["created"] = row["result"].get("created", [])
        shown.append(entry)
    return shown


def run_shard(
    suite: str, directory: Path, shard: str | None, workers: int, deadline: float, repository: Path = REPO_ROOT, names: Sequence[str] | None = None
) -> dict[str, Any]:
    """Run every item (or ``names``), or the items of one-based ``shard`` K/N, and write the report, and for a shard its manifest, under ``directory``.

    The manifest of a check shard holds the environments of the stacks, which the combine step needs to give the serial report.
    """
    target = directory / f"shard_{case_shards.parse_shard(shard)[0]}" if shard else directory
    if shard:
        case_shards.write_started(target, suite, shard)
    available = inventory(suite, repository) if names is None else list(names)
    selected = case_shards.select(available, shard, case_shards.saved_costs(suite)) if shard else available
    timer = PhaseTimer()
    with prepared(repository, timer) as (workspace, scratch):
        shared = {"environments": terraform.console_json(workspace.iam, "local.supported_environments", checks.STACK_VARIABLES)} if suite == CHECKS else {}
        rows = run_items(suite, selected, workspace, scratch, workers, deadline, timer, shared.get("environments", []))
    report: dict[str, Any] = {"suite": suite, "shard": shard or "all", "workers": workers, "deadline_seconds": deadline, "items": shard_rows(suite, rows)}
    report.update(timer.report())
    target.mkdir(parents=True, exist_ok=True)
    if shard:
        report["manifest"] = case_shards.write_manifest(target, suite, shard, available, selected, report["items"], shared)
    report["problems"] = {row["item"]: row["result"] for row in rows if not row["ok"]}
    (target / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def decided_problem(source: str, recorded: object, expected: Sequence[str]) -> str:
    """Describe why a graph ``decided`` list differs from the expected inventory, naming missing and extra addresses."""
    if not isinstance(recorded, list) or not all(isinstance(item, str) and item.strip() for item in recorded):
        return f"{GRAPH} ({source}): decided {recorded!r} is not a list of resource addresses"
    missing = sorted(set(expected) - set(recorded))
    extra = sorted(set(recorded) - set(expected))
    parts = []
    if missing:
        parts.append(f"missing {missing}")
    if extra:
        parts.append(f"extra {extra}")
    detail = "; ".join(parts) or f"order or duplicates differ ({recorded} != {list(expected)})"
    return f"{GRAPH} ({source}): decided disagrees with the IAM stack ({detail})"


def combine(suite: str, count: int, directory: Path, repository: Path = REPO_ROOT, names: Sequence[str] | None = None) -> dict[str, Any]:
    """Require a passing manifest from every shard with exactly its items, every item once in all, and for the checks every decided resource created.

    The combined rows are the shard rows in inventory order with every field and the shard. For the checks ``report`` holds the problems and the
    ``activation_cases`` report that the serial check gives, merged from the item results. Until the attempt has its result, ``combined.json`` says fail.
    """
    case_shards.write_unfinished(directory, {"suite": suite, "shards": count})
    available = inventory(suite, repository) if names is None else list(names)
    result = case_shards.collect(suite, available, count, directory, case_shards.saved_costs(suite))
    rows = result["cases"]
    environments: list[str] = []
    expected_decided: list[str] = []
    if suite == CHECKS:
        environments = stack_environments(repository)
        recorded = result["shared"].get("environments")
        if recorded != environments:
            result["problems"].append(f"the shards planned the environments {recorded}, not {environments} of the IAM stack")
        with prepared(repository, PhaseTimer()) as (workspace, _):
            graph_problems, decided_set = checks.check_graphs(workspace)
        expected_decided = sorted(decided_set)
        result["problems"].extend(graph_problems)
        if not expected_decided:
            result["problems"].append("the IAM stack decides no resource")
    if not result["problems"]:
        for row in rows:
            name, detail = row["case"], row.get("result")
            if not all(case_shards.valid_seconds(row.get(key)) for key in ("seconds", "cpu_seconds")):
                result["problems"].append(f"{name}: missing or invalid wall or CPU seconds")
            elif not isinstance(detail, dict) or not item_ok(suite, name, detail, environments, repository):
                result["problems"].append(f"{name}: incomplete or inconsistent item result")
            elif suite == CHECKS and (name == GRAPH or name.startswith(CASE)):
                key = "decided" if name == GRAPH else "created"
                if row.get(key) != detail[key]:
                    result["problems"].append(f"{name}: {key} disagrees with the item result")
                if name == GRAPH:
                    if detail["decided"] != expected_decided:
                        result["problems"].append(decided_problem("result", detail["decided"], expected_decided))
                    if row.get("decided") != expected_decided and row.get("decided") != detail["decided"]:
                        result["problems"].append(decided_problem("row", row.get("decided"), expected_decided))
                else:
                    # The graph inventory holds the granting types only: an instance profile or a provider of identities is created but never in it.
                    result["problems"].extend(
                        f"{name}: creates {address}, which is not in the decided inventory of the IAM stack"
                        for address in detail["created"]
                        if address not in expected_decided and not checks.ungranting_at_root(address)
                    )
    if suite == CHECKS and not result["problems"]:
        registry = matrix.load_registry(repository)
        cases = matrix.expand_cases(registry)
        present = {row["case"] for row in rows}
        complete = all(f"{CASE}{case.name}" in present for case in cases)
        problems, activation = merge_checks(
            {row["case"]: row["result"] for row in rows},
            cases,
            complete,
            registry,
            environments,
            sum(row["seconds"] for row in rows),
            expected_decided,
        )
        result["report"] = {"problems": problems, "activation_cases": activation}
        result["problems"].extend(problems)
    result["status"] = "fail" if result["problems"] else "pass"
    case_shards.write_combined(directory, result)
    return result


def child_main(arguments: argparse.Namespace) -> int:
    """Run one item in this process and write its result and its CPU seconds beside the workspace."""
    workspace = checks.Workspace(Path(arguments.workspace), tuple(arguments.roots.split("|")))
    started = cpu_seconds()
    result = run_item(arguments.suite, workspace, arguments.name)
    target = workspace.root / RESULT_FILE
    partial = target.with_name(f"{RESULT_FILE}.partial")
    partial.write_text(json.dumps({"result": result, "cpu_seconds": round(cpu_seconds() - started, 2)}), encoding="utf-8")
    partial.replace(target)
    return 0


def fail_early(argv: Sequence[str] | None) -> None:
    """Write the failed result of the run or the combine step that a command line names, before anything can refuse the line."""
    options = ("--suite", "--directory", "--shard", "--count", "--workers", "--deadline", "--name", "--workspace", "--roots")
    read = case_shards.known_arguments(argv, options)
    if read is None or read[0].directory is None:
        return
    known, rest = read
    command = next((word for word in rest if word in ("run", "combine", "inventory", "item")), None)
    if command == "combine":
        case_shards.write_unfinished(Path(known.directory), {"suite": known.suite, "shards": known.count})
    elif command == "run":
        case_shards.write_started_at(Path(known.directory), known.suite, known.shard)


def main(argv: Sequence[str] | None = None) -> int:
    """Run the items of a suite (all, or one CI shard), combine the shard manifests or list the items."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None, epilog=case_shards.RUN_HELP)
    parser.add_argument("command", choices=("run", "combine", "inventory", "item"))
    parser.add_argument("--suite", action=Once, choices=SUITES, required=True)
    parser.add_argument("--directory", type=Path, help="the folder of the report (run) or of the shard_<K> folders (combine)")
    parser.add_argument("--shard", action=Once, help="one-based K/N: run only the items of this shard (run)")
    parser.add_argument("--count", type=int, help="the number of shards (combine)")
    parser.add_argument("--workers", type=int, default=default_workers(), help="items run at once (run; default half the processors)")
    parser.add_argument("--deadline", type=float, default=ITEM_SECONDS, help="seconds each item may run (run)")
    parser.add_argument("--name", action=Once, help="the item (item)")
    parser.add_argument("--workspace", help="the workspace of the item (item)")
    parser.add_argument("--roots", action=Once, help="the roots of the workspace, joined by | (item)")
    fail_early(argv)
    args = parser.parse_args(argv)
    if args.command == "inventory":
        sys.stdout.write(json.dumps(inventory(args.suite), indent=2) + "\n")
        return 0
    if args.command == "item":
        return child_main(args)
    if args.directory is None:
        parser.error(f"{args.command} requires --directory")
    try:
        if args.command == "combine":
            if args.count is None:
                parser.error("combine requires --count")
            result = combine(args.suite, args.count, args.directory)
            sys.stdout.write(json.dumps({key: result[key] for key in ("suite", "shards", "status", "problems")}, indent=2) + "\n")
            return int(result["status"] != "pass")
        if args.workers < 1:
            parser.error("--workers must be at least 1")
        case_shards.check_deadline(args.deadline)
        report = run_shard(args.suite, args.directory, args.shard, args.workers, args.deadline)
    except (OSError, ValueError, terraform.TerraformError) as error:
        parser.error(str(error))
    failed = [row["case"] for row in report["items"] if not row["ok"]]
    sys.stdout.write(f"{args.suite} {report['shard']}: {len(report['items']) - len(failed)}/{len(report['items'])} items passed\n")
    for name in failed:
        sys.stderr.write(f"item failed: {name} {json.dumps(report['problems'].get(name))[:600]}\n")
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
