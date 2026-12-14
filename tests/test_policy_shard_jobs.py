"""The hosted jobs of the policy shards: artifacts that survive a partial rerun, timeouts with a measured basis, and a dominating item in a shard of its own.

The cases read the real workflow and the real configuration files.
"""

from __future__ import annotations

import json
import re
import sys
import tempfile
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

import pytest

from scripts.infrastructure import policy_script_defects, role_boundary_matrix, role_boundary_shards, terraform_eval
from scripts.process import LaunchesNotStopped, ProcessGroupSurvived, TimeoutExpired, take_unconfirmed
from scripts.quality import case_shards
from scripts.quality.repo_checks import load_yaml
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
RUN_ID, MATRIX = "123456", {"matrix.shard": "3", "matrix.suite": "role_boundary_checks", "matrix.count": "8"}
# (shard job, combine job) of each policy shard family, and the job titles their durations are recorded under.
FAMILIES = (("policy_script_defects", "policy_script_defects_combine"), ("policy_role_boundaries", "policy_role_boundaries_combine"))
TITLES = ("Policy Script Defects", "Policy Role Boundary Checks", "Policy Role Boundary Defects", "Policy Role Boundaries")
# A shard whose item holds more than this share of its cost is bound by that one item's wall time (the register case: 900 of 923 s at 1.25 cores).
# At 0.75 the packer keeps the five items above 500 s apart; a shard that pairs one with small items stays CPU-bound (3.5 effective cores measured).
DOMINATING_SHARE = 0.75


def workflow_jobs() -> dict[str, Any]:
    document = load_yaml((ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8"))
    jobs: dict[str, Any] = document["jobs"] if isinstance(document, dict) else {}
    check(jobs, "the workflow has jobs")
    return jobs


def step_with(job: dict[str, Any], action: str) -> dict[str, Any]:
    return next(step for step in job["steps"] if str(step.get("uses", "")).startswith(f"actions/{action}-artifact@"))


def render(template: str, attempt: int, matrix: dict[str, str] | None = None) -> str:
    values = {"github.run_id": RUN_ID, "github.run_attempt": str(attempt), **(matrix or MATRIX)}
    for key, value in values.items():
        template = template.replace("${{ " + key + " }}", value)
    check("${{" not in template, f"every expression of {template!r} is rendered")
    return template


@pytest.mark.parametrize(("shard_job", "combine_job"), FAMILIES)
def test_a_rerun_of_one_shard_leaves_the_manifests_of_the_other_shards_readable_by_the_combine_job(shard_job: str, combine_job: str) -> None:
    jobs = workflow_jobs()
    upload = step_with(jobs[shard_job], "upload")["with"]
    pattern = step_with(jobs[combine_job], "download")["with"]["pattern"]
    first = render(upload["name"], 1)
    second = render(upload["name"], 2)
    check(first == second, f"a shard artifact keeps its name in every attempt: {first!r} then {second!r}")
    check(upload.get("overwrite") is True, f"the rerun of a shard replaces its own artifact: {upload}")
    check("run_attempt" not in pattern, f"the combine job reads the artifacts of every attempt: {pattern}")
    for attempt in (1, 2):
        check(
            fnmatchcase(first, render(pattern, attempt)),
            f"the combine job of attempt {attempt} reads a shard artifact that attempt 1 uploaded: {pattern} against {first}",
        )


@pytest.mark.parametrize(("shard_job", "combine_job"), FAMILIES)
def test_the_combined_evidence_is_named_by_attempt_so_a_second_combine_never_collides(shard_job: str, combine_job: str) -> None:
    name = step_with(workflow_jobs()[combine_job], "upload")["with"]["name"]
    check(render(name, 1) != render(name, 2), f"the combined artifact of each attempt has its own name: {name}")


def test_every_policy_shard_and_combine_timeout_is_two_to_two_point_six_times_a_measured_duration() -> None:
    entries = json.loads((ROOT / "config/quality/job_durations.json").read_text(encoding="utf-8"))["jobs"]
    legs = {leg["title"]: leg for leg in workflow_jobs()["policy_role_boundaries"]["strategy"]["matrix"]["include"]}
    policy = [entry for entry in entries if entry["job"].startswith(TITLES)]
    expected = len(legs) + len(workflow_jobs()["policy_script_defects"]["strategy"]["matrix"]["shard"]) + len(FAMILIES)
    check(len(policy) == expected, f"every policy shard and combine job is recorded: {len(policy)} of {expected}")
    for entry in policy:
        measured, timeout = float(entry["measured_minutes"]), int(entry["timeout_minutes"])
        check(2.0 * measured <= timeout <= 2.6 * measured, f"{entry['job']}: the timeout of {timeout} is not 2 to 2.6 times {measured}")
        check("measured" in entry["basis"] and "floor" not in entry["basis"], f"{entry['job']}: the basis names a measurement, not a floor: {entry['basis']}")
        if entry["job"] in legs:
            check(legs[entry["job"]]["timeout"] == timeout, f"{entry['job']}: the workflow timeout is the recorded one")


def test_the_combine_jobs_have_a_timeout_from_their_own_measured_time_and_not_a_floor() -> None:
    entries = {entry["job"]: entry for entry in json.loads((ROOT / "config/quality/job_durations.json").read_text(encoding="utf-8"))["jobs"]}
    jobs = workflow_jobs()
    for _, combine_job in FAMILIES:
        title = jobs[combine_job]["name"]
        entry = entries[title]
        check(jobs[combine_job]["timeout-minutes"] == entry["timeout_minutes"], f"{title}: the workflow timeout is the recorded one")
        check("floor" not in entry["basis"] and "measured" in entry["basis"], f"{title}: the basis is a measurement: {entry['basis']}")
        check(
            float(entry["measured_minutes"]) * 2.0 <= entry["timeout_minutes"] <= float(entry["measured_minutes"]) * 2.6,
            f"{title}: the timeout is 2 to 2.6 times it",
        )


@pytest.mark.parametrize("suite", role_boundary_shards.SUITES)
def test_an_item_that_holds_most_of_a_shard_has_a_shard_of_its_own(suite: str) -> None:
    names, costs = role_boundary_shards.inventory(suite), case_shards.saved_costs(suite)
    plan = case_shards.weighted_shards(names, costs, role_boundary_shards.SHARDS[suite])
    for index, shard in enumerate(plan, 1):
        heaviest = max(costs[name] for name in shard)
        total = sum(costs[name] for name in shard)
        check(
            len(shard) == 1 or heaviest <= DOMINATING_SHARE * total,
            f"{suite} shard {index} holds {len(shard)} items and {heaviest:.0f} of its {total:.0f} s in one: {shard}",
        )


def test_the_shard_counts_of_the_workflow_are_the_shard_counts_of_the_code() -> None:
    legs = workflow_jobs()["policy_role_boundaries"]["strategy"]["matrix"]["include"]
    for suite, count in role_boundary_shards.SHARDS.items():
        check(sorted(leg["shard"] for leg in legs if leg["suite"] == suite) == list(range(1, count + 1)), f"{suite}: legs 1 to {count}")
        check({leg["count"] for leg in legs if leg["suite"] == suite} == {count}, f"{suite}: every leg splits into {count}")
    combine = " ".join(str(step.get("run", "")) for step in workflow_jobs()["policy_role_boundaries_combine"]["steps"])
    for suite, count in role_boundary_shards.SHARDS.items():
        check(re.search(rf"--suite {suite} --count {count} ", combine) is not None, f"the combine step counts {count} shards of {suite}")
    script = workflow_jobs()["policy_script_defects"]["strategy"]["matrix"]["shard"]
    check(script == list(range(1, policy_script_defects.SHARDS + 1)), "the script defect legs match the code")


@pytest.mark.parametrize("suite", ["roles", "scripts"])
@pytest.mark.parametrize("failure", ["group", "launch", "ordinary"])
def test_only_unconfirmed_stops_retain_the_item_and_enclosing_workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str, failure: str) -> None:
    """Inject a stop failure without leaving a live process and check both workspace levels."""
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    paths: list[Path] = []
    error = {"group": ProcessGroupSurvived("fixture", 1, 123), "launch": LaunchesNotStopped("fixture"), "ordinary": ValueError("fixture")}[failure]

    def stop(*args: Any, **kwargs: Any) -> None:
        if suite == "roles":
            command = args[1]
            item = Path(command[command.index("--workspace") + 1])
            paths.extend([item.parent, item])
        else:
            paths.append(Path(args[0]))
        raise error

    def baseline(repository: Path, scratch: Path) -> role_boundary_shards.checks.Workspace:
        (scratch / "infra/iam").mkdir(parents=True)
        return role_boundary_shards.checks.Workspace(scratch, ("iam",))

    monkeypatch.setattr(role_boundary_shards.checks, "build_workspace", baseline)
    monkeypatch.setattr(role_boundary_shards, "run_command", stop)
    monkeypatch.setattr(policy_script_defects, "run_script_defects", stop)
    with pytest.raises(type(error)) as caught:
        if suite == "roles":
            role_boundary_shards.role_boundary_defects_pool(only=[next(iter(role_boundary_shards.checks.defects()))])
        else:
            policy_script_defects.run_shard(tmp_path / "output", None, 1, 30)
    check(bool(paths), "the injected stop ran")
    for path in paths:
        if failure == "ordinary":
            check(not path.exists(), f"ordinary failure must clean {path}")
        else:
            check(path.is_dir(), f"unconfirmed stop must retain {path}")
            check(str(path) in str(getattr(caught.value, "__notes__", [])), f"the error must identify {path}")


NOTING_ITEM = """#!{python}
import json, sys, time
from pathlib import Path

sys.path.insert(0, {root!r})
from scripts.process import note_unconfirmed

workspace = Path(sys.argv[sys.argv.index("--workspace") + 1])
name = sys.argv[sys.argv.index("--name") + 1]
with open({started!r}, "a") as started:
    started.write(name + "\\t" + str(workspace) + "\\n")
if name == {slow!r}:
    time.sleep(3)
workspace.joinpath("result.json").write_text(json.dumps({{"result": {{"defect": name, "caught": False, "found": ["x"]}}, "cpu_seconds": 0}}))
if {note} and name == {noting!r}:
    note_unconfirmed("fixture: a stop that is not confirmed")
sys.exit({status})
"""


@pytest.mark.parametrize(("note", "status"), [(True, 0), (False, 0), (False, 1)], ids=["unconfirmed", "healthy", "ordinary"])
def test_an_item_that_reports_an_unconfirmed_stop_starts_no_further_item_and_keeps_both_workspaces(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, note: bool, status: int
) -> None:
    """The first item runs long, so the second worker is free to take the third item as soon as the second ends."""
    started = tmp_path / "started"
    names = list(role_boundary_shards.checks.defects())[:3]
    program = tmp_path / "item_program"
    text = NOTING_ITEM.format(python=sys.executable, root=str(ROOT), started=str(started), slow=names[0], noting=names[1], note=note, status=status)
    program.write_text(text)
    program.chmod(0o700)
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))

    def baseline(repository: Path, scratch: Path) -> role_boundary_shards.checks.Workspace:
        (scratch / "infra/iam").mkdir(parents=True)
        return role_boundary_shards.checks.Workspace(scratch, ("iam",))

    def items() -> dict[str, Path]:
        return {line.split("\t")[0]: Path(line.split("\t")[1]) for line in started.read_text().splitlines()}

    monkeypatch.setattr(role_boundary_shards.checks, "build_workspace", baseline)
    monkeypatch.setattr(sys, "executable", str(program))
    if not note:
        rows = role_boundary_shards.role_boundary_defects_pool(workers=2, only=names)
        paths = list(items().values())
        check(len(rows) == len(paths) == 3 and not any(path.exists() or path.parent.exists() for path in paths), f"every item runs and is removed: {rows}")
        return
    try:
        with pytest.raises(LaunchesNotStopped) as caught:
            role_boundary_shards.role_boundary_defects_pool(workers=2, only=names)
    finally:
        recorded = take_unconfirmed()
    ran = items()
    check(sorted(ran) == sorted(names[:2]), f"no item starts after the unconfirmed stop: {sorted(ran)}")
    notes = str(getattr(caught.value, "__notes__", []))
    for path in (ran[names[1]], ran[names[1]].parent):
        check(path.is_dir() and str(path) in notes, f"the workspace is kept and named: {path} {notes}")
    check(any("70" in text for text in recorded), f"this process records the stop, so it also exits 70: {recorded}")


def not_confirmed(*args: Any, **kwargs: Any) -> None:
    raise ProcessGroupSurvived("fixture", 1, 123)


def ran_late(*args: Any, **kwargs: Any) -> None:
    raise TimeoutExpired("fixture", 1)


def test_a_terraform_stop_that_is_not_confirmed_is_never_an_ordinary_terraform_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(terraform_eval, "run_command", not_confirmed)
    with pytest.raises(ProcessGroupSurvived):
        terraform_eval.plan_graph(tmp_path)
    monkeypatch.setattr(terraform_eval, "run_command", ran_late)
    with pytest.raises(terraform_eval.TerraformError):
        terraform_eval.plan_graph(tmp_path)


@pytest.mark.parametrize("stop", [not_confirmed, ran_late], ids=["unconfirmed", "ordinary"])
@pytest.mark.parametrize("path", ["console", "refusal"])
def test_the_scratch_folders_of_terraform_calls_stay_only_after_an_unconfirmed_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: str, stop: Any
) -> None:
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.setattr(terraform_eval, "run_command", stop)
    with pytest.raises((ProcessGroupSurvived, terraform_eval.TerraformError)) as caught:
        if path == "console":
            terraform_eval.console_json(tmp_path, "1")
        else:
            terraform_eval.refusal(tmp_path, tmp_path / "inputs.tfvars.json", {})
    left = [folder for folder in tmp_path.glob("**/*") if folder.name.startswith(("terraform_console_", "refusal_"))]
    if stop is ran_late:
        check(not left, f"an ordinary failure removes its scratch folder: {left}")
    else:
        check(len(left) == 1 and str(left[0].resolve()) in str(getattr(caught.value, "__notes__", [])), f"the folder is kept and named: {left}")


@pytest.mark.parametrize("unconfirmed", [True, False])
def test_the_matrix_keeps_its_case_files_and_wrapper_only_after_an_unconfirmed_stop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, unconfirmed: bool) -> None:
    iam = tmp_path / "infra/iam"
    (iam / "tests").mkdir(parents=True)
    (iam / role_boundary_matrix.FIXTURE).write_text("", encoding="utf-8")
    (iam / "main.tf").write_text('provider "aws" {\n}\n', encoding="utf-8")
    error = ProcessGroupSurvived("fixture", 1, 123) if unconfirmed else role_boundary_matrix.terraform.TerraformError("fixture")

    def initialize(directory: Path) -> None:
        if directory.name == role_boundary_matrix.UNKNOWN_ROOT:
            raise error

    monkeypatch.setattr(terraform_eval, "initialize", initialize)
    registry = role_boundary_matrix.load_registry(ROOT)
    judge = role_boundary_shards.checks.JUDGE
    with pytest.raises(type(error)):
        role_boundary_matrix.plan_cases(iam, registry, {}, ["dev"], judge, ["defaults"])
    case_files = list((iam / "tests").glob(f"{role_boundary_matrix.CASE_PREFIX}_*"))
    wrapper = iam.parent / role_boundary_matrix.UNKNOWN_ROOT
    check(bool(case_files) is unconfirmed and wrapper.exists() is unconfirmed, f"files after {type(error).__name__}: {case_files} {wrapper.exists()}")


def test_the_role_boundary_combine_job_has_the_terraform_tools_that_it_runs() -> None:
    steps = workflow_jobs()["policy_role_boundaries_combine"]["steps"]
    uses = [str(step.get("uses", "")) for step in steps]
    check(any(value.startswith("hashicorp/setup-terraform@") for value in uses), f"the combine job installs Terraform: {uses}")
    check(any(step.get("with", {}).get("path") == "~/.terraform.d/plugin-cache" for step in steps), "the combine job restores the providers")
    check(any("TF_PLUGIN_CACHE_DIR" in str(step.get("run", "")) for step in steps), "the combine job points Terraform at the provider cache")
