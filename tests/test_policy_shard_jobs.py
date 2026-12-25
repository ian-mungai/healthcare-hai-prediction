"""The hosted jobs of the case shards: artifacts of every shard family that survive a partial rerun, timeouts of the policy shards with a measured basis, a
dominating item in a shard of its own, and each scenario and root case of the secret metadata E2E in exactly one shard that the combining job requires.

The cases read the real workflow and the real configuration files. The secret metadata cases start the real runner: one shard runs a real case that needs no
Terraform, and the others replace the scenarios and root cases with stand-ins that only record their names.
"""

from __future__ import annotations

import json
import re
import sys
import tempfile
from collections.abc import Callable
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

import pytest

from scripts.infrastructure import (
    policy_script_defects,
    role_boundary_matrix,
    role_boundary_shards,
    run_secret_metadata_e2e,
    secret_metadata_root_cases,
    terraform_eval,
)
from scripts.process import LaunchesNotStopped, ProcessGroupSurvived, TimeoutExpired, run_command, take_unconfirmed
from scripts.quality import case_shards
from scripts.quality.repo_checks import load_yaml
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
# The shards that a test writes and the step that combines them are one run.
case_shards.name_local_run()
RUN_ID, MATRIX = "123456", {"matrix.shard": "3", "matrix.suite": "role_boundary_checks", "matrix.count": "8"}
# (shard job, combine job) of each policy shard family, and the job titles their durations are recorded under.
FAMILIES = (("policy_script_defects", "policy_script_defects_combine"), ("policy_role_boundaries", "policy_role_boundaries_combine"))
SECRET_METADATA = ("secret_metadata", "secret_metadata_combine")
HOOK_SAMPLES = ("hook_samples", "hook_samples_combine")
ACQUISITION = ("acquisition_shard", "acquisition")
FEATURES = (("feature_sources", "feature_evidence"), ("feature_columns", "feature_evidence"))
SECRET_SHARDS = 4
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


@pytest.mark.parametrize(("shard_job", "combine_job"), (*FAMILIES, SECRET_METADATA, HOOK_SAMPLES, ACQUISITION))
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


@pytest.mark.parametrize(("shard_job", "combine_job"), (*FAMILIES, SECRET_METADATA, HOOK_SAMPLES, ACQUISITION, *FEATURES))
def test_a_shard_that_uploads_nothing_fails_so_its_earlier_artifact_never_stands_in(shard_job: str, combine_job: str) -> None:
    jobs = workflow_jobs()
    upload = step_with(jobs[shard_job], "upload")
    check(shard_job in jobs[combine_job]["needs"], f"{combine_job} waits for {shard_job}")
    check(upload["with"]["if-no-files-found"] == "error", f"{shard_job} fails when it has no file to upload: {upload['with']}")
    check(upload["if"] == "${{ always() }}", f"{shard_job} uploads the evidence of a failed shard too: {upload['if']}")


@pytest.mark.parametrize(("shard_job", "combine_job"), (*FAMILIES, SECRET_METADATA, HOOK_SAMPLES))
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
        check(
            max(2.0 * measured, 5) <= timeout <= max(2.6 * measured, 5),
            f"{entry['job']}: the timeout of {timeout} is not 2 to 2.6 times {measured} or 5 minutes",
        )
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
            max(2.0 * float(entry["measured_minutes"]), 5) <= entry["timeout_minutes"] <= max(2.6 * float(entry["measured_minutes"]), 5),
            f"{title}: the timeout is 2 to 2.6 times it and never under 5 minutes",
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


def secret_names() -> list[str]:
    """Every name of the secret metadata E2E, read from its scenarios and root cases and not from its shard code."""
    return [scenario.name for scenario in run_secret_metadata_e2e.SCENARIOS] + list(secret_metadata_root_cases.CASES)


def selected_names(index: int, count: int = SECRET_SHARDS) -> list[str]:
    return case_shards.select(secret_names(), f"{index}/{count}", case_shards.saved_costs("secret_metadata"))


def secret_runner(capsys: pytest.CaptureFixture[str], *arguments: str) -> tuple[int, str]:
    """The exit code and the printed text of the secret metadata runner; a refused command line is exit 2."""
    try:
        code = run_secret_metadata_e2e.main(list(arguments))
    except SystemExit as error:
        code = int(error.code or 0)
    printed = capsys.readouterr()
    return code, printed.out + printed.err


@pytest.fixture
def stand_ins(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Record the names that ran, in order, in place of the scenarios and root cases. ``results`` replaces the result of a name; an exception is raised."""
    record: dict[str, Any] = {"ran": [], "results": {}}

    def result_of(name: str, passing: dict[str, Any]) -> dict[str, Any]:
        record["ran"].append(name)
        result = record["results"].get(name, passing)
        if isinstance(result, BaseException):
            raise result
        return dict(result)

    def scenario(item: Any, out: Path) -> dict[str, Any]:
        # A replaced result states no match, and the real scenario always says whether it matched.
        return {"scenario": item.name, "matches_expectation": False, **result_of(item.name, {"matches_expectation": True})}

    def stand_in(name: str) -> Callable[[Path], dict[str, bool]]:
        return lambda work: result_of(name, {"a check": True})

    monkeypatch.setattr(run_secret_metadata_e2e, "run_scenario", scenario)
    for name in list(secret_metadata_root_cases.CASES):
        monkeypatch.setitem(secret_metadata_root_cases.CASES, name, stand_in(name))
    return record


def rewrite_manifest(folder: Path, change: Callable[[dict[str, Any]], object]) -> None:
    path = folder / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    change(manifest)
    path.write_text(json.dumps(manifest), encoding="utf-8")


def test_a_secret_metadata_shard_runs_exactly_its_selected_names_and_writes_a_manifest(
    tmp_path: Path, stand_ins: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    code, printed = secret_runner(capsys, "--out", str(tmp_path / "run"), "--shard", "1/4")
    check(code == 0, f"the shard passes: exit {code}: {printed[-600:]}")
    check(stand_ins["ran"] == selected_names(1), f"the shard runs its selected names, each once: {stand_ins['ran']}")
    manifest = json.loads((tmp_path / "run" / "shard_1" / "manifest.json").read_text(encoding="utf-8"))
    check(manifest["status"] == "pass" and manifest["shard"] == "1/4" and manifest["suite"] == "secret_metadata", f"the manifest passes: {manifest}")
    check([row["case"] for row in manifest["cases"]] == selected_names(1), "the manifest holds a row for each selected name")
    check(all(case_shards.valid_seconds(row["seconds"]) for row in manifest["cases"]), "each row holds its seconds")


def test_a_secret_metadata_shard_runs_a_real_case_from_its_command_line(tmp_path: Path) -> None:
    names = secret_names()
    index = next(number for number in range(1, len(names) + 1) if selected_names(number, len(names)) == ["an_unknown_selection_is_refused"])
    result = run_command(
        sys.executable,
        ["-m", "scripts.infrastructure.run_secret_metadata_e2e", "--out", str(tmp_path / "run"), "--shard", f"{index}/{len(names)}"],
        cwd=ROOT,
        timeout=120,
    )
    check(result.returncode == 0, f"the shard passes: {(result.stdout + result.stderr)[-600:]}")
    (row,) = json.loads((tmp_path / "run" / f"shard_{index}" / "manifest.json").read_text(encoding="utf-8"))["cases"]
    check(row["case"] == "an_unknown_selection_is_refused" and len(row["result"]) > 20 and all(row["result"].values()), f"the real checks are recorded: {row}")


def test_the_four_secret_metadata_shards_hold_every_name_once(tmp_path: Path, stand_ins: dict[str, Any], capsys: pytest.CaptureFixture[str]) -> None:
    for index in range(1, SECRET_SHARDS + 1):
        code, printed = secret_runner(capsys, "--out", str(tmp_path / "run"), "--shard", f"{index}/{SECRET_SHARDS}")
        check(code == 0, f"shard {index} passes: exit {code}: {printed[-600:]}")
    check(sorted(stand_ins["ran"]) == sorted(secret_names()), "the four shards run every scenario and root case, each once")
    check(set(case_shards.saved_costs("secret_metadata")) == set(secret_names()), "every name has a saved cost, and no saved cost names a removed one")


@pytest.mark.parametrize(
    "result",
    [{"a check": True, "another check": False}, {}, RuntimeError("fixture"), SystemExit(0)],
    ids=["a failed check", "no check", "an error", "an exit"],
)
@pytest.mark.parametrize("name", ["naive_saved_plan", "refusals"])
def test_a_secret_metadata_shard_fails_with_a_name_that_did_not_pass(
    tmp_path: Path, stand_ins: dict[str, Any], capsys: pytest.CaptureFixture[str], name: str, result: Any
) -> None:
    index = next(number for number in range(1, SECRET_SHARDS + 1) if name in selected_names(number))
    stand_ins["results"][name] = result
    code, printed = secret_runner(capsys, "--out", str(tmp_path / "run"), "--shard", f"{index}/{SECRET_SHARDS}")
    check(code == 1, f"the shard fails: exit {code}: {printed[-600:]}")
    manifest = json.loads((tmp_path / "run" / f"shard_{index}" / "manifest.json").read_text(encoding="utf-8"))
    check(manifest["status"] == "fail" and [row["case"] for row in manifest["cases"] if not row["ok"]] == [name], "the manifest names the failed case alone")
    check(re.search(rf"^FAIL {name}\b", printed, re.MULTILINE) is not None, f"the output names it: {printed[-600:]}")
    check(stand_ins["ran"] == selected_names(index), "the names after the failed one still run")


def test_a_secret_metadata_shard_refuses_a_used_folder_an_invalid_shard_and_a_second_selection(
    tmp_path: Path, stand_ins: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    out = str(tmp_path / "run")
    code, printed = secret_runner(capsys, "--out", out, "--shard", "1/4")
    check(code == 0, f"the first run passes: exit {code}: {printed[-600:]}")
    for reason, arguments in (
        ("give a new folder", ("--shard", "1/4")),
        ("1 <= K <= N", ("--shard", "5/4")),
        ("not allowed with", ("--shard", "2/4", "--only", "refusals")),
        ("not allowed with", ("--shard", "2/4", "--combine", "4")),
        ("shard count", ("--combine", "0")),
    ):
        stand_ins["ran"].clear()
        code, printed = secret_runner(capsys, "--out", out, *arguments)
        check(code == 2 and reason in printed and not stand_ins["ran"], f"{arguments} is refused with {reason!r}: exit {code}: {printed[-300:]}")


def lose_a_manifest(run: Path) -> str:
    (run / "shard_2" / "manifest.json").unlink()
    return "missing or invalid shard 2/4"


def lose_a_name(run: Path) -> str:
    rewrite_manifest(run / "shard_2", lambda manifest: manifest["cases"].pop())
    return "shard 2/4: missing, repeated or unexpected cases"


def repeat_a_name(run: Path) -> str:
    rewrite_manifest(run / "shard_2", lambda manifest: manifest["cases"].append(manifest["cases"][0]))
    return "shard 2/4: missing, repeated or unexpected cases"


def fail_a_name(run: Path) -> str:
    rewrite_manifest(run / "shard_2", lambda manifest: manifest["cases"][0].update(ok=False))
    return "shard 2/4: a case failed"


def report_a_failed_case_as_passed(run: Path) -> str:
    def plant(manifest: dict[str, Any]) -> None:
        row = next(row for row in manifest["cases"] if row["case"] in secret_metadata_root_cases.CASES)
        row["result"] = {"a check": False}

    rewrite_manifest(run / "shard_2", plant)
    return "do not show that it passed"


def report_a_failed_scenario_as_passed(run: Path) -> str:
    index = next(number for number in range(1, SECRET_SHARDS + 1) if "naive_saved_plan" in selected_names(number))

    def plant(manifest: dict[str, Any]) -> None:
        next(row for row in manifest["cases"] if row["case"] == "naive_saved_plan")["result"]["matches_expectation"] = False

    rewrite_manifest(run / f"shard_{index}", plant)
    return "naive_saved_plan: its recorded checks do not show that it passed"


@pytest.mark.parametrize(
    "plant",
    [None, lose_a_manifest, lose_a_name, repeat_a_name, fail_a_name, report_a_failed_case_as_passed, report_a_failed_scenario_as_passed],
    ids=lambda plant: plant.__name__ if plant else "every_shard_passed",
)
def test_the_secret_metadata_combine_requires_every_name_in_one_passing_shard(
    tmp_path: Path, stand_ins: dict[str, Any], capsys: pytest.CaptureFixture[str], plant: Callable[[Path], str] | None
) -> None:
    run = tmp_path / "run"
    for index in range(1, SECRET_SHARDS + 1):
        code, printed = secret_runner(capsys, "--out", str(run), "--shard", f"{index}/{SECRET_SHARDS}")
        check(code == 0, f"shard {index} passes: exit {code}: {printed[-600:]}")
    reason = plant(run) if plant else ""
    code, printed = secret_runner(capsys, "--out", str(run), "--combine", str(SECRET_SHARDS))
    combined = json.loads((run / "combined.json").read_text(encoding="utf-8"))
    if plant is None:
        check(code == 0 and combined["status"] == "pass", f"complete shards combine: exit {code}: {printed[-600:]}")
        check([row["case"] for row in combined["cases"]] == secret_names(), "the combined evidence holds every name once")
        code, _ = secret_runner(capsys, "--out", str(run), "--combine", "3")
        combined = json.loads((run / "combined.json").read_text(encoding="utf-8"))
        check(code == 1 and combined["status"] == "fail", f"another shard count than the shards ran with fails: exit {code}")
        return
    check(code == 1 and combined["status"] == "fail", f"the combine step must fail: exit {code}")
    check(reason in printed, f"the failure names {reason!r}: {printed[-600:]}")


def test_the_secret_metadata_suite_runs_hosted_in_its_four_shards_and_nowhere_else() -> None:
    jobs = workflow_jobs()
    check(set(SECRET_METADATA) <= set(jobs), f"the workflow has the shard job and the combining job: {sorted(jobs)}")
    shard, combine = (jobs[name] for name in SECRET_METADATA)
    check(shard["strategy"]["matrix"]["shard"] == list(range(1, SECRET_SHARDS + 1)), f"the matrix runs shards 1 to {SECRET_SHARDS}")
    check(shard["strategy"]["fail-fast"] is False, "a failed shard does not stop the others")
    shard_run = " ".join(str(step.get("run", "")) for step in shard["steps"])
    check(f"run_secret_metadata_e2e --out data/e2e/secret_metadata --shard '${{{{ matrix.shard }}}}/{SECRET_SHARDS}'" in shard_run, "each job runs its shard")
    combine_run = " ".join(str(step.get("run", "")) for step in combine["steps"])
    check(f"run_secret_metadata_e2e --out data/e2e/secret_metadata --combine {SECRET_SHARDS}" in combine_run, "the combining job counts the shards")
    check(combine["needs"] == "secret_metadata" and combine["if"] == "${{ !cancelled() }}", "the combining job waits for every shard")
    check(set(SECRET_METADATA) <= set(jobs["ci_gate"]["needs"]), "the required check needs the shards and the combining job")
    registry = json.loads((ROOT / "config/quality/ci_jobs.json").read_text(encoding="utf-8"))
    titles = [f"Secret Metadata E2E (Shard {index} of {SECRET_SHARDS})" for index in range(1, SECRET_SHARDS + 1)] + ["Secret Metadata E2E"]
    check([title for title in titles if registry.count(title) != 1] == [], "the required check lists each shard and the combining job by name")
    switches = [step["env"]["SECRET_METADATA"] for step in jobs["core"]["steps"] if "SECRET_METADATA" in step.get("env", {})]
    check(switches == ["sharded"], f"the Core job leaves the suite to the shard jobs: {switches}")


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
