"""The role boundary check and its planted defects as items: the pool equals the serial run, a late item fails visibly, and the combine step.

The pool and deadline cases run real Terraform on the checked-in stacks. The combine cases run the real ``combine`` command on shard manifests.
"""

from __future__ import annotations

import json
import math
import os
import sys
import tempfile
import time
from collections.abc import Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from scripts.infrastructure import role_boundary_checks as checks
from scripts.infrastructure import role_boundary_matrix as matrix
from scripts.infrastructure import role_boundary_shards as shards
from scripts.infrastructure.phase_timer import PhaseTimer
from scripts.process import LaunchesNotStopped, run_command, take_unconfirmed
from scripts.quality import case_shards
from scripts.quality.repo_checks import load_yaml
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
# The shards that a test writes and the step that combines them are one run.
case_shards.name_local_run()
PYTHON = sys.executable
DECIDED = "aws_iam_role.example_decided"
POLICY = "aws_iam_role_policy.example_policy"
ENVIRONMENTS = ("dev", "prod")
NO_ROOT = matrix.UnknownRoot(ROOT, "", [], {})
CHEAP_DEFECTS = (
    "a boundary writes a mirror workgroup literally",
    "an IAM resource of another type attaches policies",
    "a plan test filter matches no test file",
)


def without_seconds(report: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in report.items() if key != "seconds"}


def test_the_inventories_name_every_declared_case_and_every_defect_once() -> None:
    cases = [f"{shards.CASE}{case.name}" for case in matrix.expand_cases(matrix.load_registry(ROOT))]
    names = shards.inventory(shards.CHECKS)
    check(names == [shards.GRAPH, shards.NAMES, *cases] and len(set(names)) == len(names), f"the check items: {names[:4]}")
    items = shards.inventory(shards.DEFECTS)
    check(items == [shards.BASELINE, *checks.defects()] and len(set(items)) == len(items), "the defect items are the baseline and every defect once")


def test_the_pool_report_equals_the_serial_report_for_the_checks_in_order_and_content() -> None:
    registry = matrix.load_registry(ROOT)
    # One declared refusal and one case that plans, so both kinds of result are rebuilt from the items.
    chosen = [*(case.name for case in matrix.expand_cases(registry) if case.name in registry["refused"])][:1] + ["defaults"]
    with tempfile.TemporaryDirectory(prefix="serial_") as scratch:
        workspace = checks.build_workspace(ROOT, Path(scratch).resolve())
        serial_report: dict[str, Any] = {}
        serial = checks.evaluate(workspace, (checks.STEPS[0], f"matrix:{checks.CASE_SEPARATOR.join(chosen)}", "names"), serial_report)
    pooled_report: dict[str, Any] = {}
    pooled = shards.check_role_boundaries_pool(ROOT, workers=3, report=pooled_report, only=chosen)
    check(pooled == serial, f"the problems differ: pool {pooled} != serial {serial}")
    check(
        without_seconds(pooled_report["activation_cases"]) == without_seconds(serial_report["activation_cases"]),
        f"the report differs: pool {pooled_report} != serial {serial_report}",
    )
    check(pooled_report["activation_cases"]["cases"] == len(chosen), f"only the chosen cases were planned: {pooled_report}")


def test_the_pool_report_equals_the_serial_report_for_the_defects_in_order_and_content() -> None:
    chosen = [name for name in checks.defects() if name in CHEAP_DEFECTS]
    with tempfile.TemporaryDirectory(prefix="serial_") as scratch:
        base = Path(scratch).resolve()
        workspace = checks.build_workspace(ROOT, base / "baseline")
        serial = [
            checks.defect_row(checks.copy_workspace(workspace, base / f"defect_{number}"), name, checks.defects()[name]) for number, name in enumerate(chosen)
        ]
    pooled = shards.role_boundary_defects_pool(ROOT, workers=3, only=chosen)
    check([row["defect"] for row in pooled] == chosen, f"the pool lists the defects in their order: {[row['defect'] for row in pooled]}")
    check(pooled == serial, f"the rows differ: pool {pooled} != serial {serial}")
    check(all(row["caught"] for row in pooled), f"every cheap defect is caught: {pooled}")


def test_an_item_past_its_deadline_fails_visibly_and_is_not_caught() -> None:
    rows = shards.role_boundary_defects_pool(ROOT, workers=2, only=[CHEAP_DEFECTS[0]], deadline=0.05)
    check(rows[0]["caught"] is False and "deadline of 0.05 s" in rows[0]["found"][0], f"the late item names its deadline: {rows}")
    problems = shards.check_role_boundaries_pool(ROOT, workers=2, only=[], deadline=0.05)
    check(any("graph: ran past its deadline" in problem for problem in problems), f"a late check item is a problem: {problems}")


def defect_result(name: str) -> dict[str, Any]:
    """The row of a caught defect (or of the passing baseline) as its child process writes it."""
    if name == shards.BASELINE:
        return {"defect": name, "caught": True, "found": [], "control_passed": None}
    defect = checks.defects()[name]
    return {"defect": name, "caught": True, "found": [f"a problem: {defect.expected}"], "control_passed": True if defect.control else None}


def item_result(suite: str, name: str, decided: list[str], created: list[str], environments: tuple[str, ...]) -> dict[str, Any]:
    """The result of one item as the child process writes it: the detail that the serial report holds."""
    if suite == shards.DEFECTS:
        return defect_result(name)
    if name == shards.GRAPH:
        return {"problems": [], "decided": decided}
    if name == shards.NAMES:
        return {"problems": []}
    refusal = matrix.load_registry(ROOT)["refused"].get(name.removeprefix(shards.CASE))
    plans = []
    for environment in environments:
        planned: dict[str, Any] = {"environment": environment, "planned": True, "refused": None, "refusal_declared": False, "problems": []}
        planned["instances"] = created
        if refusal and environment in refusal.get("environments", [environment]):
            planned.update(planned=False, refused=f"Invalid value for variable: {refusal['precondition']}", refusal_declared=True, instances=[])
        plans.append(planned)
    held = sorted(created) if any(plan["instances"] for plan in plans) else []
    return {"planned": plans, "problems": [], "created": held}


def manifests(
    suite: str,
    directory: Path,
    count: int,
    decided: list[str] | None = None,
    created: list[str] | None = None,
    environments: tuple[str, ...] = ENVIRONMENTS,
) -> list[list[str]]:
    """Passing manifests of every shard, as the shard jobs write them: each row holds the result of its item, and the checks record their environments."""
    names = shards.inventory(suite)
    costs = case_shards.saved_costs(suite)
    selected_all = []
    for index in range(1, count + 1):
        selected = case_shards.select(names, f"{index}/{count}", costs)
        rows: list[dict[str, Any]] = []
        for name in selected:
            result = item_result(suite, name, [DECIDED] if decided is None else decided, [DECIDED] if created is None else created, environments)
            row: dict[str, Any] = {"case": name, "ok": True, "seconds": 1.0, "cpu_seconds": 1.0, "result": result}
            if suite == shards.CHECKS and name == shards.GRAPH:
                row["decided"] = result["decided"]
            if suite == shards.CHECKS and name.startswith(shards.CASE):
                row["created"] = result["created"]
            rows.append(row)
        shared = {"environments": list(environments)} if suite == shards.CHECKS else {}
        case_shards.write_manifest(directory / f"shard_{index}", suite, f"{index}/{count}", names, selected, rows, shared)
        selected_all.append(selected)
    return selected_all


def rewrite(path: Path, change: Any) -> None:
    manifest = json.loads(path.read_text(encoding="utf-8"))
    change(manifest)
    path.write_text(json.dumps(manifest), encoding="utf-8")


def stub_stack(
    monkeypatch: pytest.MonkeyPatch,
    environments: Sequence[str] = ENVIRONMENTS,
    decided: Sequence[str] = (DECIDED,),
    graph_problems: Sequence[str] = (),
) -> None:
    """Substitute both Terraform stack lookups of ``combine`` together in tests over synthetic manifests."""

    @contextmanager
    def fake_prepared(repository: Path, timer: PhaseTimer) -> Any:
        yield checks.Workspace(repository, ("iam",)), repository

    monkeypatch.setattr(shards, "stack_environments", lambda repository: list(environments))
    monkeypatch.setattr(shards, "prepared", fake_prepared)
    monkeypatch.setattr(checks, "check_graphs", lambda workspace, selected=None: (list(graph_problems), set(decided)))


def combine(suite: str, directory: Path, count: int) -> tuple[int, str]:
    result = run_command(
        sys.executable,
        ["-m", "scripts.infrastructure.role_boundary_shards", "combine", "--suite", suite, "--count", str(count), "--directory", str(directory)],
        cwd=ROOT,
        timeout=180,
    )
    return result.returncode, result.stdout + result.stderr


def combine_in_process(suite: str, directory: Path, count: int) -> tuple[int, str]:
    result = shards.combine(suite, count, directory, ROOT)
    return int(result["status"] != "pass"), json.dumps(result)


@pytest.mark.parametrize(
    "fault",
    ["seconds", "cpu_seconds", "empty", "problem", "wrong_environment", "duplicate", "no_plan", "created", "decided", "wrong_defect", "uncaught", "baseline"],
)
def test_combine_refuses_inconsistent_item_evidence(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str) -> None:
    suite = shards.DEFECTS if fault in {"wrong_defect", "uncaught", "baseline"} else shards.CHECKS
    stub_stack(monkeypatch)
    manifests(suite, tmp_path, 2)
    target = {"decided": shards.GRAPH, "baseline": shards.BASELINE, "wrong_defect": CHEAP_DEFECTS[0], "uncaught": CHEAP_DEFECTS[0]}.get(fault, "case:defaults")
    for path in tmp_path.glob("shard_*/manifest.json"):
        manifest = json.loads(path.read_text(encoding="utf-8"))
        row = next((item for item in manifest["cases"] if item["case"] == target), None)
        if row is None:
            continue
        result = row["result"]
        if fault in {"seconds", "cpu_seconds"}:
            row.pop(fault)
        elif fault == "empty":
            result.clear()
        elif fault == "problem":
            result["planned"][0]["problems"] = ["plan failed"]
        elif fault == "wrong_environment":
            result["planned"][0]["environment"] = "another"
        elif fault == "duplicate":
            result["planned"].append(result["planned"][0])
        elif fault == "no_plan":
            result["planned"][0]["planned"] = False
        elif fault in {"created", "decided"}:
            row[fault] = []
        elif fault == "wrong_defect":
            result["defect"] = "another"
        elif fault == "baseline":
            result["found"] = ["unexpected failure"]
        else:
            result["caught"] = False
        path.write_text(json.dumps(manifest), encoding="utf-8")
        break
    else:
        pytest.fail(f"missing fixture {target}")
    code, output = combine_in_process(suite, tmp_path, 2)
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(code == 1 and combined["status"] == "fail" and bool(combined["problems"]), f"invalid {fault} must fail: {output[-500:]}")


def drop_shard(directory: Path, selected: list[list[str]]) -> str:
    (directory / "shard_2" / "manifest.json").unlink()
    return "missing or invalid shard 2/"


def run_twice(directory: Path, selected: list[list[str]]) -> str:
    rewrite(directory / "shard_1" / "manifest.json", lambda manifest: manifest["cases"].append({"case": selected[0][0], "ok": True, "seconds": 1.0}))
    return "missing, repeated or unexpected cases"


def run_in_two_shards(directory: Path, selected: list[list[str]]) -> str:
    def add(manifest: dict[str, Any]) -> None:
        manifest["cases"].append({"case": selected[1][0], "ok": True, "seconds": 1.0})
        manifest["selected_cases"].append(selected[1][0])

    rewrite(directory / "shard_1" / "manifest.json", add)
    return "exactly once"


def failed_item(directory: Path, selected: list[list[str]]) -> str:
    rewrite(directory / "shard_2" / "manifest.json", lambda manifest: manifest["cases"][0].update(ok=False))
    return "shard 2/"


@pytest.mark.parametrize("suite", shards.SUITES)
@pytest.mark.parametrize("plant", [drop_shard, run_twice, run_in_two_shards, failed_item], ids=lambda plant: plant.__name__)
def test_the_combine_step_refuses_a_missing_shard_a_repeated_item_and_a_failed_item(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str, plant: Any
) -> None:
    stub_stack(monkeypatch)
    count = 3
    selected = manifests(suite, tmp_path, count)
    expected = plant(tmp_path, selected)
    code, output = combine_in_process(suite, tmp_path, count)
    check(code == 1, f"the combine step must fail: exit {code}")
    check(expected in output, f"the failure names {expected!r}: {output[-800:]}")


@pytest.mark.parametrize("suite", shards.SUITES)
def test_the_combine_step_passes_every_shard_with_every_item_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str) -> None:
    stub_stack(monkeypatch)
    manifests(suite, tmp_path, 3)
    code, output = combine_in_process(suite, tmp_path, 3)
    check(code == 0, f"complete shards must combine: {output[-800:]}")
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(sorted(row["case"] for row in combined["cases"]) == sorted(shards.inventory(suite)), "every item once")


def test_the_combine_step_of_the_checks_refuses_a_decided_resource_that_no_case_creates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stub_stack(monkeypatch, decided=[DECIDED, "aws_iam_role.never_created"])
    manifests(shards.CHECKS, tmp_path, 3, decided=[DECIDED, "aws_iam_role.never_created"])
    code, output = combine_in_process(shards.CHECKS, tmp_path, 3)
    check(code == 1 and "aws_iam_role.never_created is not created by any declared case" in output, f"the uncovered resource is named: {code} {output[-800:]}")


def single_item_shard(suite: str, item: str) -> tuple[str, int]:
    """The shard K/N of the inventory split into one item for each shard that holds ``item``, and its K."""
    names = shards.inventory(suite)
    count = len(names)
    costs = case_shards.saved_costs(suite)
    index = next(number for number in range(1, count + 1) if case_shards.select(names, f"{number}/{count}", costs) == [item])
    return f"{index}/{count}", index


def run_shard(suite: str, item: str, directory: Path, deadline: float) -> tuple[int, str, dict[str, Any]]:
    shard, index = single_item_shard(suite, item)
    result = run_command(
        sys.executable,
        [
            "-m",
            "scripts.infrastructure.role_boundary_shards",
            "run",
            "--suite",
            suite,
            "--shard",
            shard,
            "--directory",
            str(directory),
            "--workers",
            "2",
            "--deadline",
            str(deadline),
        ],
        cwd=ROOT,
        timeout=900,
    )
    manifest = json.loads((directory / f"shard_{index}" / "manifest.json").read_text(encoding="utf-8"))
    return result.returncode, result.stdout + result.stderr, manifest


@pytest.mark.parametrize(("suite", "item"), [(shards.DEFECTS, CHEAP_DEFECTS[2]), (shards.CHECKS, shards.NAMES)])
def test_one_shard_runs_its_selected_item_once_and_writes_a_passing_manifest(tmp_path: Path, suite: str, item: str) -> None:
    code, output, manifest = run_shard(suite, item, tmp_path, shards.ITEM_SECONDS)
    check(code == 0, f"the shard passes: {output[-800:]}")
    check(manifest["status"] == "pass" and [row["case"] for row in manifest["cases"]] == [item], f"the manifest holds the selected item once: {manifest}")
    check(manifest["cases"][0]["cpu_seconds"] is not None and manifest["cases"][0]["seconds"] > 0, f"the item records its seconds and CPU seconds: {manifest}")


@pytest.mark.parametrize(("suite", "item"), [(shards.DEFECTS, CHEAP_DEFECTS[2]), (shards.CHECKS, shards.NAMES)])
def test_a_shard_whose_item_runs_past_its_deadline_fails_and_its_manifest_says_so(tmp_path: Path, suite: str, item: str) -> None:
    code, output, manifest = run_shard(suite, item, tmp_path, 0.05)
    check(code == 1, f"the shard must fail: exit {code} {output[-800:]}")
    check(manifest["status"] == "fail" and manifest["cases"][0]["ok"] is False, f"the manifest records the late item as failed: {manifest}")
    check("deadline of 0.05 s" in output, f"the failure names the deadline: {output[-800:]}")


def test_the_workflow_runs_every_shard_of_each_suite_and_combines_the_same_count() -> None:
    document = load_yaml((ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8"))
    jobs: dict[str, Any] = document["jobs"] if isinstance(document, dict) else {}
    check("policy_role_boundaries" in jobs and "policy_role_boundaries_combine" in jobs, "the workflow has the shard job and its combine job")
    legs = jobs["policy_role_boundaries"]["strategy"]["matrix"]["include"]
    runs = [str(step.get("run", "")) for step in jobs["policy_role_boundaries"]["steps"]]
    for suite, count in shards.SHARDS.items():
        wanted = [{"suite": suite, "shard": index, "count": count} for index in range(1, count + 1)]
        check([{key: leg[key] for key in ("suite", "shard", "count")} for leg in legs if leg["suite"] == suite] == wanted, f"{suite}: legs 1 to {count}")
    check(len(legs) == sum(shards.SHARDS.values()), "no other leg")
    check(any("--shard '${{ matrix.shard }}/${{ matrix.count }}'" in run for run in runs), "each leg runs its shard K/N")
    combine_runs = " ".join(str(step.get("run", "")) for step in jobs["policy_role_boundaries_combine"]["steps"])
    for suite, count in shards.SHARDS.items():
        check(f"--suite {suite} --count {count}" in combine_runs, f"the combine step counts {count} shards of {suite}")
    combine_job = jobs["policy_role_boundaries_combine"]
    check(combine_job["needs"] == "policy_role_boundaries" and combine_job["if"] == "${{ !cancelled() }}", "the combine step waits for every shard")


# The pools judge an item by its process as well as by its file, stop the whole tree of an item at its deadline and refuse deadlines that never end.

FORKING_TERRAFORM = """#!{python}
import json, os, time
from pathlib import Path

grandchild = os.fork()
if grandchild == 0:
    time.sleep(120)
    os._exit(0)
Path({marker!r}).write_text(json.dumps([os.getpid(), grandchild]))
time.sleep(120)
"""
PASSING = {
    shards.CHECKS: (shards.NAMES, {"result": {"problems": []}, "cpu_seconds": 0.1}),
    shards.DEFECTS: (CHEAP_DEFECTS[2], {"result": defect_result(CHEAP_DEFECTS[2]), "cpu_seconds": 0.1}),
}


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def wait_gone(pids: list[int], seconds: float = 5.0) -> list[int]:
    """The pids that are still alive after up to ``seconds``."""
    end = time.monotonic() + seconds
    left = [pid for pid in pids if alive(pid)]
    while left and time.monotonic() < end:
        time.sleep(0.05)
        left = [pid for pid in left if alive(pid)]
    return left


def empty_workspace(tmp_path: Path) -> tuple[checks.Workspace, Path]:
    base = tmp_path / "baseline"
    (base / "infra/iam").mkdir(parents=True)
    work = tmp_path / "work"
    work.mkdir()
    return checks.Workspace(base, ("iam",)), work


def item_program(tmp_path: Path, text: str, code: int) -> Path:
    """A program that stands in for the item child process: it writes ``text`` as the result file of its workspace and exits with ``code``."""
    program = tmp_path / "item_program"
    program.write_text(
        f"#!{PYTHON}\nimport sys\nfrom pathlib import Path\n"
        "workspace = Path(sys.argv[sys.argv.index('--workspace') + 1])\n"
        f"workspace.joinpath('result.json').write_text({text!r})\nsys.exit({code})\n"
    )
    program.chmod(0o700)
    return program


@pytest.mark.parametrize("suite", shards.SUITES)
def test_an_item_that_wrote_a_passing_result_and_then_exited_nonzero_is_a_failed_item(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str) -> None:
    name, payload = PASSING[suite]
    workspace, work = empty_workspace(tmp_path)
    monkeypatch.setattr(sys, "executable", str(item_program(tmp_path, json.dumps(payload), 1)))
    row = shards.execute(suite, workspace, work, 0, name, 30)
    check(row["ok"] is False, f"a child that exited 1 after it wrote a passing file is not ok: {row}")
    check("exited with 1" in json.dumps(row["result"]), f"the failure names the exit status: {row}")
    monkeypatch.setattr(sys, "executable", str(item_program(tmp_path, json.dumps(payload), 0)))
    control = shards.execute(suite, workspace, work, 1, name, 30)
    check(control["ok"] is True, f"the same file with exit 0 passes: {control}")


# The last line that the launcher of a child writes to standard error when it ends the child for a stop on record.
NOTICE = "process launcher: exiting with status 70: 1 stop(s) were not confirmed\n"
# Standard error goes nowhere from the end of the interpreter on: the exit handler registered last runs first, before the launcher's.
SILENCE = "import atexit, os\natexit.register(lambda: os.dup2(os.open(os.devnull, os.O_WRONLY), 2))\n"


def stopping_item_program(tmp_path: Path, text: str, silent: bool = False) -> Path:
    """A stand-in for the item child that records a real unconfirmed stop with the launcher, so the interpreter ends with 70; ``silent`` loses its notice."""
    program = tmp_path / "stopping_item"
    program.write_text(
        f"#!{PYTHON}\nimport sys\nfrom pathlib import Path\nsys.path.insert(0, {str(ROOT)!r})\nfrom scripts.process import note_unconfirmed\n"
        "workspace = Path(sys.argv[sys.argv.index('--workspace') + 1])\n"
        f"workspace.joinpath('result.json').write_text({text!r})\n"
        "note_unconfirmed('fixture: a stop that is not confirmed')\n" + (SILENCE if silent else "")
    )
    program.chmod(0o700)
    return program


@pytest.mark.parametrize("suite", shards.SUITES)
def test_an_item_that_exits_70_without_a_stop_record_is_an_ordinary_failed_item(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str) -> None:
    name, payload = PASSING[suite]
    workspace, work = empty_workspace(tmp_path)
    monkeypatch.setattr(sys, "executable", str(item_program(tmp_path, json.dumps(payload), 70)))
    rows = shards.run_items(suite, [name, name], workspace, work, 1, 30, PhaseTimer())
    check(len(rows) == 2 and all(row["ok"] is False for row in rows), f"a plain exit 70 fails its item and the pool goes on to the next: {rows}")
    check(all("exited with 70" in json.dumps(row["result"]) for row in rows), f"the failure names the exit status: {rows}")
    check(list(work.iterdir()) == [], f"the workspace of a failed item is removed as for any failure: {list(work.iterdir())}")


@pytest.mark.parametrize("suite", shards.SUITES)
def test_an_item_that_quotes_the_launcher_notice_and_exits_70_is_an_ordinary_failed_item(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str) -> None:
    name, payload = PASSING[suite]
    workspace, work = empty_workspace(tmp_path)
    program = item_program(tmp_path, json.dumps(payload), 70)
    program.write_text(program.read_text().replace("import sys\n", f"import sys\nsys.stderr.write({NOTICE!r})\n", 1))
    monkeypatch.setattr(sys, "executable", str(program))
    try:
        rows = shards.run_items(suite, [name, name], workspace, work, 1, 30, PhaseTimer())
    finally:
        recorded = take_unconfirmed()
    check(len(rows) == 2 and all("exited with 70" in json.dumps(row["result"]) for row in rows), f"a quoted notice is not a stop record: {rows}")
    check(not recorded and list(work.iterdir()) == [], f"nothing is recorded or kept: {recorded}")


@pytest.mark.parametrize("silent", [False, True], ids=["stderr_kept", "stderr_redirected"])
@pytest.mark.parametrize("suite", shards.SUITES)
def test_an_item_whose_process_reports_an_unconfirmed_stop_ends_the_pool_and_keeps_its_workspace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str, silent: bool
) -> None:
    name, payload = PASSING[suite]
    workspace, work = empty_workspace(tmp_path)
    monkeypatch.setattr(sys, "executable", str(stopping_item_program(tmp_path, json.dumps(payload), silent)))
    try:
        with pytest.raises(LaunchesNotStopped) as caught:
            shards.run_items(suite, [name, name, name], workspace, work, 1, 30, PhaseTimer())
    finally:
        recorded = take_unconfirmed()
    kept = work / "item_000"
    check(kept.is_dir() and str(kept) in str(getattr(caught.value, "__notes__", [])), f"the workspace is kept and named: {caught.value}")
    check(not (work / "item_001").exists(), "no item starts after the stop that is not confirmed")
    check(any("70" in text for text in recorded), f"this process records the stop, so it also exits 70: {recorded}")


@pytest.mark.parametrize("note", [True, False], ids=["stop_recorded", "plain_deadline"])
@pytest.mark.parametrize("suite", shards.SUITES)
def test_an_item_stopped_at_its_deadline_still_has_its_stop_record_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str, note: bool) -> None:
    name, payload = PASSING[suite]
    workspace, work = empty_workspace(tmp_path)
    program = stopping_item_program(tmp_path, json.dumps(payload))
    text = program.read_text() + "import time\ntime.sleep(60)\n"
    program.write_text(text if note else text.replace("note_unconfirmed('fixture: a stop that is not confirmed')\n", ""))
    monkeypatch.setattr(sys, "executable", str(program))
    try:
        if note:
            with pytest.raises(LaunchesNotStopped) as caught:
                shards.execute(suite, workspace, work, 0, name, 5)
            kept = work / "item_000"
            check(kept.is_dir() and str(kept) in str(getattr(caught.value, "__notes__", [])), f"the workspace is kept and named: {caught.value}")
        else:
            row = shards.execute(suite, workspace, work, 0, name, 5)
            check(row["ok"] is False and "deadline" in json.dumps(row["result"]), f"a plain deadline is an ordinary failed item: {row}")
            check(list(work.iterdir()) == [], f"its workspace is removed: {list(work.iterdir())}")
    finally:
        recorded = take_unconfirmed()
    check(bool(recorded) is note, f"only a recorded stop is escalated: {recorded}")


@pytest.mark.parametrize("suite", shards.SUITES)
@pytest.mark.parametrize(
    "text", ['{"result": {}, "cpu_seconds": 1}', '{"result": {"problems": [', "{}", '{"result": 5, "cpu_seconds": 1}', '{"result": {"problems": []}}', "[]"]
)
def test_an_item_whose_result_file_is_partial_or_incomplete_is_a_failed_item(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str, text: str) -> None:
    workspace, work = empty_workspace(tmp_path)
    monkeypatch.setattr(sys, "executable", str(item_program(tmp_path, text, 0)))
    row = shards.execute(suite, workspace, work, 0, PASSING[suite][0], 30)
    check(row["ok"] is False, f"a partial or incomplete result file never passes: {row}")
    check("result" in row["result"].get("problems", row["result"].get("found", [""]))[0], f"the failure names the result file: {row['result']}")


def test_an_item_deadline_stops_the_terraform_it_started_and_what_that_started(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    marker = tmp_path / "pids.json"
    (tmp_path / "bin").mkdir()
    terraform = tmp_path / "bin" / "terraform"
    terraform.write_text(FORKING_TERRAFORM.format(python=PYTHON, marker=str(marker)))
    terraform.chmod(0o700)
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}:{os.environ['PATH']}")
    monkeypatch.setenv("PROCESS_LAUNCH_SESSION", "1")
    workspace, work = empty_workspace(tmp_path)
    pids: list[int] = []
    try:
        rows = shards.run_items(shards.CHECKS, [shards.GRAPH], workspace, work, 1, 8.0, PhaseTimer())
        check(marker.is_file(), f"the Terraform stand-in started before the deadline: {rows}")
        pids = json.loads(marker.read_text(encoding="utf-8"))
        check("was stopped" in rows[0]["result"]["problems"][0], f"the item fails at its deadline: {rows}")
        left = wait_gone(pids)
        check(left == [], f"no process of the item is left after the deadline: {left} of {pids}")
    finally:
        for pid in pids:
            if alive(pid):
                os.kill(pid, 9)


def test_the_combined_rows_follow_the_inventory_and_keep_every_detail_field_of_the_shard_rows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stub_stack(monkeypatch)
    for suite in shards.SUITES:
        directory = tmp_path / suite
        manifests(suite, directory, 3)
        code, output = combine_in_process(suite, directory, 3)
        check(code == 0, f"{suite}: complete shards combine: {output[-500:]}")
        combined = json.loads((directory / "combined.json").read_text(encoding="utf-8"))
        check([row["case"] for row in combined["cases"]] == shards.inventory(suite), f"{suite}: the rows follow the inventory order")
        names, costs = shards.inventory(suite), case_shards.saved_costs(suite)
        for index in range(1, 4):
            manifest = json.loads((directory / f"shard_{index}" / "manifest.json").read_text(encoding="utf-8"))
            for kept in manifest["cases"]:
                row = next(row for row in combined["cases"] if row["case"] == kept["case"])
                check({**row, "shard": None} == {**kept, "shard": None}, f"{suite}: the combined row keeps every field of {kept['case']}: {row}")
                check(
                    row["shard"] == f"{index}/3" and kept["case"] in case_shards.select(names, f"{index}/3", costs), f"{suite}: the row names its shard: {row}"
                )


def test_the_combine_step_of_the_checks_gives_the_serial_problems_and_report_from_the_item_results(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stub_stack(monkeypatch)
    manifests(shards.CHECKS, tmp_path, 3)
    code, output = combine_in_process(shards.CHECKS, tmp_path, 3)
    check(code == 0, f"complete shards combine: {output[-500:]}")
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    report = combined.get("report", {})
    check(report.get("problems") == [], f"the combined report holds the problems of the serial check: {combined.keys()}")
    activation = report.get("activation_cases", {})
    cases = [name for name in shards.inventory(shards.CHECKS) if name.startswith(shards.CASE)]
    check(
        activation.get("cases") == len(cases) and activation.get("environments") == list(ENVIRONMENTS), f"the activation report counts every case: {activation}"
    )


@pytest.mark.parametrize("reverse", [False, True])
def test_independent_faults_stay_with_their_cases_in_both_orders(monkeypatch: pytest.MonkeyPatch, reverse: bool) -> None:
    cases = matrix.expand_cases(matrix.load_registry(ROOT))[:2]
    triggers = {cases[0].name: "first_trigger", cases[1].name: "second_trigger"}

    def clean(self: matrix.Culprits, case: matrix.Case, environment: str, known_instances: set[str], unknown: Any) -> tuple[bool, list[str]]:
        return triggers[case.name] not in unknown, []

    monkeypatch.setattr(matrix.Culprits, "clean", clean)
    shared = matrix.Culprits(NO_ROOT, list(triggers.values()))
    for case in reversed(cases) if reverse else cases:
        serial = shared.explain(case, "dev", set())
        isolated = matrix.Culprits(NO_ROOT, list(triggers.values())).explain(case, "dev", set())
        check(serial == isolated == [matrix.culprit_problem([triggers[case.name]])], f"{case.name} has its own fault: {serial} vs {isolated}")


def test_the_same_undeclared_input_in_two_cases_is_one_diagnostic_in_the_serial_run_and_in_the_merge(monkeypatch: pytest.MonkeyPatch) -> None:
    registry = matrix.load_registry(ROOT)
    cases = matrix.expand_cases(registry)[:2]

    def clean(self: matrix.Culprits, case: matrix.Case, environment: str, known_instances: set[str], unknown: Any) -> tuple[bool, list[str]]:
        return "undeclared_trigger" not in unknown, []

    monkeypatch.setattr(matrix.Culprits, "clean", clean)

    def planned(store: matrix.Culprits, case: matrix.Case) -> matrix.Planned:
        return matrix.Planned(case, "dev", planned=True, problems=store.explain(case, "dev", set()))

    shared = matrix.Culprits(NO_ROOT, ["undeclared_trigger"])
    serial = matrix.group_problems([planned(shared, case) for case in cases])
    results = {
        f"{shards.CASE}{case.name}": {
            "planned": [
                {
                    "environment": "dev",
                    "planned": True,
                    "refused": False,
                    "refusal_declared": False,
                    "problems": planned(matrix.Culprits(NO_ROOT, ["undeclared_trigger"]), case).problems,
                    "instances": [],
                }
            ],
            "problems": [],
            "created": [],
        }
        for case in cases
    }
    merged, _ = shards.merge_checks(results, cases, False, registry, ["dev"], 1.0)
    check(len(serial) == 1, f"the serial run names the input once: {serial}")
    check(merged == serial, f"the merge names it once too, for both cases: {merged} != {serial}")


def test_the_combined_report_equals_the_serial_report_row_for_row_for_the_defects(tmp_path: Path) -> None:
    chosen = [name for name in checks.defects() if name in CHEAP_DEFECTS]
    serial = shards.role_boundary_defects_pool(ROOT, workers=2, only=chosen)
    count = len(chosen)
    for index in range(1, count + 1):
        report = shards.run_shard(shards.DEFECTS, tmp_path, f"{index}/{count}", 1, shards.ITEM_SECONDS, ROOT, names=chosen)
        check(all(row["ok"] for row in report["items"]), f"shard {index} passes: {report['problems']}")
    result = shards.combine(shards.DEFECTS, count, tmp_path, ROOT, names=chosen)
    check(result["status"] == "pass", f"the shards combine: {result['problems']}")
    check([row["case"] for row in result["cases"]] == chosen, "the rows follow the inventory order")
    check([row["result"] for row in result["cases"]] == serial, f"every row is the serial row: {[row['result'] for row in result['cases']]} != {serial}")


def test_the_combined_report_equals_the_serial_report_for_the_checks(tmp_path: Path) -> None:
    registry = matrix.load_registry(ROOT)
    chosen = [*(case.name for case in matrix.expand_cases(registry) if case.name in registry["refused"])][:1] + ["defaults"]
    with tempfile.TemporaryDirectory(prefix="serial_") as scratch:
        workspace = checks.build_workspace(ROOT, Path(scratch).resolve())
        serial_report: dict[str, Any] = {}
        serial = checks.evaluate(workspace, (checks.STEPS[0], f"matrix:{checks.CASE_SEPARATOR.join(chosen)}", "names"), serial_report)
    names = [shards.GRAPH, *(f"{shards.CASE}{name}" for name in chosen), shards.NAMES]
    for index in range(1, len(names) + 1):
        report = shards.run_shard(shards.CHECKS, tmp_path, f"{index}/{len(names)}", 1, shards.ITEM_SECONDS, ROOT, names=names)
        check(report["shard"] == f"{index}/{len(names)}", "one item for each shard")
    result = shards.combine(shards.CHECKS, len(names), tmp_path, ROOT, names=names)
    combined = result["report"]
    check(combined["problems"] == serial, f"the combined problems are the serial problems: {combined['problems']} != {serial}")
    check(
        without_seconds(combined["activation_cases"]) == without_seconds(serial_report["activation_cases"]),
        f"the combined activation report is the serial one: {combined['activation_cases']} != {serial_report['activation_cases']}",
    )


@pytest.mark.parametrize("value", ["nan", "inf", "-inf", "0", "-5", "1e9"])
@pytest.mark.parametrize("suite", shards.SUITES)
def test_a_deadline_that_is_not_finite_positive_and_bounded_is_refused_before_any_item_starts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, suite: str, value: str
) -> None:
    started: list[str] = []

    def run_shard_stub(*arguments: Any, **keywords: Any) -> dict[str, Any]:
        started.append("started")
        return {"shard": "all", "items": []}

    monkeypatch.setattr(shards, "run_shard", run_shard_stub)
    with pytest.raises(SystemExit) as refused:
        shards.main(["run", "--suite", suite, "--directory", str(tmp_path), "--deadline", value])
    check(refused.value.code == 2 and not started, f"--deadline {value} is refused before a run starts: {refused.value.code} {started}")


def test_a_pool_refuses_a_deadline_that_never_ends(tmp_path: Path) -> None:
    workspace, work = empty_workspace(tmp_path)
    for value in (math.nan, math.inf):
        with pytest.raises(ValueError, match="deadline"):
            shards.run_items(shards.CHECKS, [], workspace, work, 1, value, PhaseTimer())


@pytest.mark.parametrize("environments", [("dev",), ("prod",), ("dev", "prod", "another")], ids=",".join)
def test_combine_binds_the_environments_to_the_stack_and_not_to_the_manifests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, environments: tuple[str, ...]
) -> None:
    stub_stack(monkeypatch)
    count = shards.SHARDS[shards.CHECKS]
    manifests(shards.CHECKS, tmp_path, count, environments=environments)
    code, output = combine_in_process(shards.CHECKS, tmp_path, count)
    check(code == 1 and "of the IAM stack" in output, f"shards that agree on {environments} must not combine: {code} {output[-800:]}")


@pytest.mark.parametrize("found", [["unrelated"], [], ["{expected}", "after the control: still refused"]], ids=["unrelated", "nothing", "control"])
def test_combine_requires_the_expected_diagnostic_of_each_defect(tmp_path: Path, found: list[str]) -> None:
    count = shards.SHARDS[shards.DEFECTS]
    manifests(shards.DEFECTS, tmp_path, count)
    name, defect = next((name, defect) for name, defect in checks.defects().items() if defect.control is not None)

    def damage(manifest: dict[str, Any]) -> None:
        for row in manifest["cases"]:
            if row["case"] == name:
                row["result"]["found"] = [text.format(expected=defect.expected) if "{expected}" in text else text for text in found]

    for path in tmp_path.glob("shard_*/manifest.json"):
        rewrite(path, damage)
    code, output = combine(shards.DEFECTS, tmp_path, count)
    check(code == 1 and name in output, f"a row without the evidence of its defect must not combine: {code} {output[-800:]}")


@pytest.mark.parametrize("control", [True, False])
def test_a_defect_is_judged_on_its_expected_text_even_past_the_problems_a_row_shows(monkeypatch: pytest.MonkeyPatch, control: bool) -> None:
    defect = checks.Defect(lambda directory: None, "the expected refusal", ("graph",), (lambda directory: None) if control else None)
    monkeypatch.setattr(checks, "defects", lambda: {"fixture": defect})
    runs = iter([["first", "second", "third", "fourth", "found the expected refusal"], []])
    monkeypatch.setattr(checks, "evaluate", lambda workspace, steps, report=None: next(runs))
    row = checks.defect_row(checks.Workspace(ROOT, ()), "fixture", defect)
    check(row["caught"] is True and "found the expected refusal" in row["found"], f"the row keeps the matching evidence: {row}")
    check(shards.item_ok(shards.DEFECTS, "fixture", row, (), ROOT), f"the shard contract accepts the serial verdict: {row}")
    check(row["control_passed"] is (True if control else None), f"the row records its control: {row}")
    without = {**row, "control_passed": None if control else True}
    check(not shards.item_ok(shards.DEFECTS, "fixture", without, (), ROOT), f"a control that did not run as declared is refused: {without}")


def prod_instances(instances: Sequence[str]) -> Any:
    """A manifest change as the reviewer made it: the planned prod rows list ``instances``, and ``created`` is computed again from them."""

    def change(manifest: dict[str, Any]) -> None:
        for row in manifest["cases"]:
            if not row["case"].startswith(shards.CASE):
                continue
            result = row["result"]
            for plan in result["planned"]:
                if plan["environment"] == "prod" and plan["planned"]:
                    plan["instances"] = list(instances)
            held = sorted({checks.instance_base(address) for plan in result["planned"] for address in plan["instances"]})
            result["created"] = held
            row["created"] = held

    return change


@pytest.mark.parametrize(
    ("instances", "passes"), [([], False), ([POLICY], False), ([DECIDED], True), ([DECIDED, POLICY], True)], ids=["none", "no_role", "role", "role_and_policy"]
)
def test_combine_requires_an_iam_role_in_every_planned_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, instances: list[str], passes: bool) -> None:
    stub_stack(monkeypatch, decided=[DECIDED, POLICY])
    count = shards.SHARDS[shards.CHECKS]
    manifests(shards.CHECKS, tmp_path, count, decided=[DECIDED, POLICY], created=[DECIDED, POLICY])
    for path in tmp_path.glob("shard_*/manifest.json"):
        rewrite(path, prod_instances(instances))
    code, output = combine_in_process(shards.CHECKS, tmp_path, count)
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check((code == 0 and combined["status"] == "pass") is passes, f"prod instances {instances} must {'pass' if passes else 'fail'}: {output[-500:]}")


@pytest.mark.parametrize(
    ("extra", "passes"),
    [
        ("aws_iam_role.rogue", False),
        ("aws_iam_role_policy.rogue", False),
        ("aws_iam_instance_profile.ecs_host", True),
        ("aws_iam_openid_connect_provider.github", True),
        ("data.aws_iam_instance_profile.read", False),
        ("module.other.aws_iam_openid_connect_provider.github", False),
    ],
    ids=["role", "policy", "ungranting_type", "ungranting_provider", "data_source", "module_scoped"],
)
def test_combine_requires_every_created_address_to_be_in_the_graph_inventory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, extra: str, passes: bool) -> None:
    stub_stack(monkeypatch)
    count = shards.SHARDS[shards.CHECKS]
    manifests(shards.CHECKS, tmp_path, count, created=[DECIDED, extra])
    code, output = combine_in_process(shards.CHECKS, tmp_path, count)
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check((code == 0 and combined["status"] == "pass") is passes, f"a created {extra} must {'pass' if passes else 'fail'}: {output[-500:]}")
    check(passes or extra in json.dumps(combined["problems"]), f"the failure names {extra}: {combined['problems']}")


def test_the_serial_judge_refuses_a_plan_that_creates_no_role() -> None:
    empty, created = checks.hold({"resource_changes": []}, "prod")
    check("plans the environment None, not prod" in empty and not created, f"a plan without a role is refused: {empty} {created}")
    role = {
        "address": DECIDED,
        "mode": "managed",
        "type": checks.ROLE,
        "change": {"actions": ["create"], "after": {"name": "n", "tags": {"Environment": "prod"}}, "after_unknown": {}},
    }
    control, created = checks.hold({"resource_changes": [role]}, "prod")
    check(
        not any("plans the environment" in problem for problem in control) and created == {DECIDED}, f"a plan with a role passes this rule: {control} {created}"
    )


@pytest.mark.parametrize("suite", shards.SUITES)
def test_a_failed_combine_attempt_leaves_a_failed_result_over_an_earlier_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str) -> None:
    stub_stack(monkeypatch)
    count = 3
    manifests(suite, tmp_path, count)
    code, output = combine_in_process(suite, tmp_path, count)
    check(code == 0 and json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))["status"] == "pass", f"the first attempt passes: {output[-300:]}")

    def broken(*arguments: Any, **keywords: Any) -> Any:
        raise RuntimeError("the retry stops in the middle")

    monkeypatch.setattr(case_shards, "collect", broken)
    with pytest.raises(RuntimeError, match="the retry stops"):
        shards.combine(suite, count, tmp_path, ROOT)
    left = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(left["status"] == "fail" and bool(left["problems"]), f"an attempt that raises never leaves the earlier pass: {left}")


@pytest.mark.parametrize(
    ("target", "change", "passes"),
    [
        ("baseline", "delete", False),
        ("baseline", True, False),
        ("baseline", False, False),
        ("baseline", None, True),
        ("without_control", "delete", False),
        ("without_control", True, False),
        ("without_control", False, False),
        ("without_control", None, True),
        ("with_control", "delete", False),
        ("with_control", None, False),
        ("with_control", False, False),
        ("with_control", 1, False),
        ("with_control", True, True),
    ],
)
def test_combine_requires_the_control_evidence_of_every_defect_row(tmp_path: Path, target: str, change: object, passes: bool) -> None:
    count = shards.SHARDS[shards.DEFECTS]
    manifests(shards.DEFECTS, tmp_path, count)
    name = {
        "baseline": shards.BASELINE,
        "without_control": next(name for name, defect in checks.defects().items() if defect.control is None),
        "with_control": next(name for name, defect in checks.defects().items() if defect.control is not None),
    }[target]

    def damage(manifest: dict[str, Any]) -> None:
        for row in manifest["cases"]:
            if row["case"] == name:
                if change == "delete":
                    row["result"].pop("control_passed")
                else:
                    row["result"]["control_passed"] = change

    for path in tmp_path.glob("shard_*/manifest.json"):
        rewrite(path, damage)
    code, output = combine_in_process(shards.DEFECTS, tmp_path, count)
    check((code == 0) is passes, f"{target} with control_passed {change!r} must {'pass' if passes else 'fail'}: {output[-400:]}")


def test_combine_checks_binds_decided_inventory_to_the_real_stack_graph(tmp_path: Path) -> None:
    count = shards.SHARDS[shards.CHECKS]
    with shards.prepared(ROOT, PhaseTimer()) as (workspace, _):
        graph_problems, expected_set = checks.check_graphs(workspace)
    check(not graph_problems and bool(expected_set), f"the real IAM stack decides resources: {graph_problems}")
    expected = sorted(expected_set)

    empty_dir = tmp_path / "empty"
    manifests(shards.CHECKS, empty_dir, count, decided=[], created=[])
    code, output = combine(shards.CHECKS, empty_dir, count)
    combined_empty = json.loads((empty_dir / "combined.json").read_text(encoding="utf-8"))
    check(code == 1 and combined_empty["status"] == "fail", f"eight shards with empty decided and created must fail: {code} {output[-800:]}")
    check(any(address in json.dumps(combined_empty["problems"]) for address in expected), f"the failure names missing decided resources: {combined_empty}")

    clean_dir = tmp_path / "clean"
    manifests(shards.CHECKS, clean_dir, count, decided=expected, created=expected)
    code, output = combine(shards.CHECKS, clean_dir, count)
    combined_clean = json.loads((clean_dir / "combined.json").read_text(encoding="utf-8"))
    check(code == 0 and combined_clean["status"] == "pass" and combined_clean["problems"] == [], f"clean eight shards must pass: {code} {output[-800:]}")


@pytest.mark.parametrize("target", ["both", "row", "result"])
@pytest.mark.parametrize("fault", ["missing", "extra"])
def test_combine_refuses_graph_decided_missing_or_extra_address(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str, target: str) -> None:
    expected = [DECIDED, "aws_iam_role.second"] if fault == "missing" else [DECIDED]
    bad = [DECIDED] if fault == "missing" else [DECIDED, "aws_iam_role.extra"]
    named = "aws_iam_role.second" if fault == "missing" else "aws_iam_role.extra"
    stub_stack(monkeypatch, decided=expected)
    manifests(shards.CHECKS, tmp_path, shards.SHARDS[shards.CHECKS], decided=expected, created=bad if fault == "extra" else expected)

    def mutate(manifest: dict[str, Any]) -> None:
        for row in manifest["cases"]:
            if row["case"] != shards.GRAPH:
                continue
            if target in ("both", "row"):
                row["decided"] = bad
            if target in ("both", "result"):
                row["result"]["decided"] = bad

    for path in tmp_path.glob("shard_*/manifest.json"):
        rewrite(path, mutate)
    code, output = combine_in_process(shards.CHECKS, tmp_path, shards.SHARDS[shards.CHECKS])
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(code == 1 and combined["status"] == "fail", f"{fault} ({target}) must fail: {output[-500:]}")
    check(named in json.dumps(combined["problems"]), f"the failure must name {named}: {combined['problems']}")


def test_combine_refuses_empty_expected_decided_inventory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stub_stack(monkeypatch, decided=[])
    manifests(shards.CHECKS, tmp_path, shards.SHARDS[shards.CHECKS], decided=[], created=[])
    code, output = combine_in_process(shards.CHECKS, tmp_path, shards.SHARDS[shards.CHECKS])
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(code == 1 and "the IAM stack decides no resource" in json.dumps(combined["problems"]), f"empty inventory must fail: {output[-500:]}")


def test_combine_refuses_graph_problem_from_stack(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stub_stack(monkeypatch, decided=[DECIDED], graph_problems=["iam: aws_iam_role.rogue is outside infra/iam"])
    manifests(shards.CHECKS, tmp_path, shards.SHARDS[shards.CHECKS], decided=[DECIDED], created=[DECIDED])
    code, output = combine_in_process(shards.CHECKS, tmp_path, shards.SHARDS[shards.CHECKS])
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(code == 1 and "aws_iam_role.rogue is outside infra/iam" in json.dumps(combined["problems"]), f"graph problem must fail: {output[-500:]}")


def test_merge_checks_uses_expected_decided_not_the_graph_row() -> None:
    registry = matrix.load_registry(ROOT)
    cases = matrix.expand_cases(registry)
    results: dict[str, dict[str, Any]] = {
        shards.GRAPH: {"problems": [], "decided": []},
        shards.NAMES: {"problems": []},
        **{f"{shards.CASE}{case.name}": item_result(shards.CHECKS, f"{shards.CASE}{case.name}", [], [], ENVIRONMENTS) for case in cases},
    }
    problems, _ = shards.merge_checks(results, cases, True, registry, list(ENVIRONMENTS), 1.0, decided=[DECIDED])
    check(checks.uncovered_problem(DECIDED) in problems, f"merge_checks must check expected decided inventory: {problems}")


@pytest.mark.parametrize("suite", shards.SUITES)
def test_a_shard_retry_that_raises_leaves_a_failed_manifest_over_an_earlier_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str) -> None:
    stub_stack(monkeypatch)
    count = shards.SHARDS[suite]
    manifests(suite, tmp_path, count)
    path = tmp_path / "shard_1" / "manifest.json"
    check(json.loads(path.read_text(encoding="utf-8"))["status"] == "pass", "the first attempt passed")

    def broken(*arguments: Any, **keywords: Any) -> Any:
        raise RuntimeError("the retry stops before its first item")

    with monkeypatch.context() as patch:
        patch.setattr(case_shards, "saved_costs", broken)
        with pytest.raises(RuntimeError, match="the retry stops"):
            shards.run_shard(suite, tmp_path, f"1/{count}", 1, 30)
    left = json.loads(path.read_text(encoding="utf-8"))
    check(left["status"] == "fail" and "in progress" in str(left["problems"]), f"the earlier pass does not stand: {left}")
    code, output = combine_in_process(suite, tmp_path, count)
    check(code == 1 and "shard 1/" in output, f"a combine over it fails: {code} {output[-500:]}")
