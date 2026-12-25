"""The script-defect runner of the policy E2E: its worker pool, its per-defect deadline, its CI shards and the step that combines them.

Each case runs the real runner on planted copies of the IAM policy scripts, or the real ``combine`` command on shard manifests.
"""

from __future__ import annotations

import fcntl
import functools
import json
import os
import re
import shutil
import sys
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from scripts.infrastructure import policy_script_defects, policy_workspace, role_boundary_shards
from scripts.infrastructure.policy_script_defects import (
    CONFIRMATION_CHECK,
    DEFECTS,
    MANAGE,
    REFUSE_UNCONFIRMED,
    TESTS,
    ScriptDefect,
    run_script_defects,
    run_tests,
)
from scripts.lakehouse import feature_shards, run_feature_columns_e2e, run_feature_sources_e2e
from scripts.process import LaunchesNotStopped, run_command, take_unconfirmed
from scripts.quality import case_shards, ci_hooks
from scripts.quality.repo_checks import load_yaml
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
# The shards that a test writes and the step that combines them are one run.
case_shards.name_local_run()


def delayed(seconds: int) -> ScriptDefect:
    """A change that only delays the confirmation check, so its named test still passes: never caught, and slower than every other defect."""
    return ScriptDefect(
        f"the confirmation check waits {seconds} s",
        MANAGE,
        CONFIRMATION_CHECK,
        CONFIRMATION_CHECK.replace("if arguments.action", f'if __import__("time").sleep({seconds}) or arguments.action'),
        REFUSE_UNCONFIRMED,
    )


ABSENT = ScriptDefect("the planted text is not in the script", MANAGE, "text that the script does not hold", "", REFUSE_UNCONFIRMED)


def without_seconds(report: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in report.items() if key != "defect_seconds"}


def test_the_parallel_report_equals_the_serial_report_in_order_and_content(tmp_path: Path) -> None:
    # The slow defect comes first, so the pool finishes it last: a report in completion order differs from the serial one.
    defects = (delayed(4), DEFECTS[0], DEFECTS[1], DEFECTS[2], ABSENT)
    named = sorted({defect.test for defect in defects})
    serial = run_script_defects(tmp_path / "serial", defects=defects, workers=1, baseline_tests=named)
    parallel = run_script_defects(tmp_path / "parallel", defects=defects, workers=4, baseline_tests=named)
    check(serial["baseline_passed"], f"the baseline of the named tests must pass: {serial['baseline_summary']}")
    check([row["defect"] for row in serial["defects"]] == [defect.name for defect in defects], "the serial report lists the defects in their order")
    check([row["caught"] for row in serial["defects"]] == [False, True, True, True, False], f"caught: {[row['caught'] for row in serial['defects']]}")
    check("problem" in serial["defects"][-1], "a planted text that is not in the script is named as a problem")
    check(without_seconds(parallel) == without_seconds(serial), f"parallel {without_seconds(parallel)} != serial {without_seconds(serial)}")
    check(len(parallel["defect_seconds"]) == len(defects), "one time for each defect")


def test_a_defect_past_its_deadline_fails_visibly_within_the_deadline(tmp_path: Path) -> None:
    started = time.monotonic()
    report = run_script_defects(tmp_path, defects=(delayed(60), DEFECTS[0]), workers=2, deadline=5, baseline_tests=[REFUSE_UNCONFIRMED])
    elapsed = time.monotonic() - started
    late, other = report["defects"]
    check(elapsed < 40, f"the run must end soon after the 5 s deadline, not after the 60 s wait: {elapsed:.1f} s")
    check(late["caught"] is False and "deadline" in late.get("problem", ""), f"the late defect fails and names its deadline: {late}")
    check(other["caught"] is True, f"the other defect still runs and is caught: {other}")


@functools.cache
def collected() -> tuple[str, ...]:
    """The test IDs that pytest collects from the script test file of the repository, asked of pytest itself and not of the runner under test."""
    result = run_command(sys.executable, ["-m", "pytest", TESTS, "--collect-only", "-q", "-p", "no:cacheprovider"], cwd=ROOT, timeout=300)
    check(result.returncode == 0, f"the script test file must collect: {(result.stdout + result.stderr)[-500:]}")
    return tuple(sorted(line for line in result.stdout.splitlines() if line.startswith(f"{TESTS}::")))


def baseline() -> dict[str, Any]:
    """The baseline record of a shard that ran the whole script test file and passed."""
    return {"baseline_passed": True, "baseline_summary": f"{len(collected())} passed", "baseline_executed": list(collected())}


def manifests(directory: Path, count: int) -> list[list[str]]:
    """Passing manifests of every shard, as the shard jobs write them: each row holds the defect row, and every shard records its baseline."""
    inventory = policy_script_defects.inventory()
    expected = {defect.name: defect.test for defect in DEFECTS}
    costs = case_shards.saved_costs(policy_script_defects.SUITE)
    shards = []
    for index in range(1, count + 1):
        selected = case_shards.select(inventory, f"{index}/{count}", costs)
        rows = [
            {
                "case": name,
                "ok": True,
                "seconds": 1.0,
                "result": {"defect": name, "expected_test": expected[name], "failed_tests": [expected[name]], "caught": True},
            }
            for name in selected
        ]
        case_shards.write_manifest(directory / f"shard_{index}", policy_script_defects.SUITE, f"{index}/{count}", inventory, selected, rows)
        rewrite(directory / f"shard_{index}" / "manifest.json", lambda manifest: manifest.update(shared=baseline()))
        shards.append(selected)
    return shards


def rewrite(path: Path, change: Any) -> None:
    manifest = json.loads(path.read_text(encoding="utf-8"))
    change(manifest)
    path.write_text(json.dumps(manifest), encoding="utf-8")


def combine(directory: Path, count: int) -> tuple[int, str]:
    result = run_command(
        sys.executable,
        ["-m", "scripts.infrastructure.policy_script_defects", "combine", "--count", str(count), "--directory", str(directory)],
        cwd=ROOT,
        timeout=120,
    )
    return result.returncode, result.stdout + result.stderr


def test_the_combine_step_passes_every_shard_with_every_defect_once(tmp_path: Path) -> None:
    manifests(tmp_path, policy_script_defects.SHARDS)
    code, output = combine(tmp_path, policy_script_defects.SHARDS)
    check(code == 0, f"complete shards must combine: {output[-800:]}")
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(sorted(row["case"] for row in combined["cases"]) == sorted(policy_script_defects.inventory()), "every defect once")


@pytest.mark.parametrize("change", [None, {"defect": "other"}, {"caught": False}, {"expected_test": "other"}, {"failed_tests": []}, {"problem": "timeout"}])
def test_combine_refuses_invalid_script_evidence_even_with_a_passing_flag(tmp_path: Path, change: dict[str, Any] | None) -> None:
    manifests(tmp_path, 2)

    def damage(manifest: dict[str, Any]) -> None:
        result = manifest["cases"][0]["result"]
        if change is None:
            result.clear()
        else:
            result.update(change)

    rewrite(tmp_path / "shard_1" / "manifest.json", damage)
    code, output = combine(tmp_path, 2)
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(code == 1 and combined["status"] == "fail" and bool(combined["problems"]), f"invalid script evidence must fail: {output[-500:]}")


def test_script_combine_rejects_missing_duration(tmp_path: Path) -> None:
    manifests(tmp_path, 2)
    rewrite(tmp_path / "shard_1" / "manifest.json", lambda manifest: manifest["cases"][0].pop("seconds"))
    code, output = combine(tmp_path, 2)
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(code == 1 and combined["status"] == "fail" and "seconds" in str(combined["problems"]), f"missing time must produce a failed report: {output[-500:]}")


def drop_shard(directory: Path, shards: list[list[str]]) -> str:
    manifest = directory / "shard_2" / "manifest.json"
    manifest.unlink()
    return "missing or invalid shard 2/"


def run_twice(directory: Path, shards: list[list[str]]) -> str:
    rewrite(directory / "shard_1" / "manifest.json", lambda manifest: manifest["cases"].append({"case": shards[0][0], "ok": True, "seconds": 1.0}))
    return "missing, repeated or unexpected cases"


def run_in_two_shards(directory: Path, shards: list[list[str]]) -> str:
    def add(manifest: dict[str, Any]) -> None:
        manifest["cases"].append({"case": shards[1][0], "ok": True, "seconds": 1.0})
        manifest["selected_cases"].append(shards[1][0])

    rewrite(directory / "shard_1" / "manifest.json", add)
    return "exactly once"


def uncaught(directory: Path, shards: list[list[str]]) -> str:
    rewrite(directory / "shard_2" / "manifest.json", lambda manifest: manifest["cases"][0].update(ok=False))
    return "shard 2/"


@pytest.mark.parametrize("plant", [drop_shard, run_twice, run_in_two_shards, uncaught], ids=lambda plant: plant.__name__)
def test_the_combine_step_refuses_a_missing_shard_a_repeated_defect_and_an_uncaught_defect(tmp_path: Path, plant: Any) -> None:
    shards = manifests(tmp_path, policy_script_defects.SHARDS)
    expected = plant(tmp_path, shards)
    code, output = combine(tmp_path, policy_script_defects.SHARDS)
    check(code == 1, f"the combine step must fail: exit {code}")
    check(expected in output, f"the failure names {expected!r}: {output[-800:]}")


def test_one_shard_runs_its_selected_defects_and_writes_a_passing_manifest(tmp_path: Path) -> None:
    count = len(DEFECTS)
    shard = f"{count}/{count}"
    result = run_command(
        sys.executable,
        ["-m", "scripts.infrastructure.policy_script_defects", "run", "--shard", shard, "--directory", str(tmp_path), "--workers", "1"],
        cwd=ROOT,
        timeout=900,
    )
    manifest = json.loads((tmp_path / f"shard_{count}" / "manifest.json").read_text(encoding="utf-8"))
    selected = case_shards.select(policy_script_defects.inventory(), shard, case_shards.saved_costs(policy_script_defects.SUITE))
    check(result.returncode == 0, f"the shard passes: {(result.stdout + result.stderr)[-800:]}")
    check(manifest["status"] == "pass" and [row["case"] for row in manifest["cases"]] == selected, f"the manifest holds the selected defects: {manifest}")


def test_the_workflow_runs_every_shard_and_combines_the_same_count() -> None:
    document = load_yaml((ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8"))
    jobs: dict[str, Any] = document["jobs"] if isinstance(document, dict) else {}
    check("policy_script_defects" in jobs and "policy_script_defects_combine" in jobs, "the workflow has the shard jobs and their combine job")
    count = policy_script_defects.SHARDS
    shard_job, combine_job = jobs["policy_script_defects"], jobs["policy_script_defects_combine"]
    runs = [str(step.get("run", "")) for step in shard_job["steps"]]
    check(shard_job["strategy"]["matrix"]["shard"] == list(range(1, count + 1)), f"the matrix runs shards 1 to {count}")
    check(any(f"--shard '${{{{ matrix.shard }}}}/{count}'" in run for run in runs), f"each shard job runs its shard K/{count}")
    check(any(re.search(rf"combine --count {count} ", str(step.get("run", ""))) for step in combine_job["steps"]), f"the combine step counts {count}")
    check(combine_job["needs"] == "policy_script_defects" and combine_job["if"] == "${{ !cancelled() }}", "the combine step waits for every shard")


# The item is judged by its exit status and its result as well as by the failed test names; the tree of a test run stops at the deadline; the shards
# keep the baseline and the detail of the serial report; deadlines are finite.

MINI_TEST = """from pathlib import Path


def test_value():
    assert "VALUE = 1" in (Path(__file__).parents[1] / "scripts" / "target.py").read_text()
"""
HANGING_TEST = """import json
import os
import time
from pathlib import Path


def test_hang():
    grandchild = os.fork()
    if grandchild == 0:
        os.setpgid(0, 0)
        time.sleep(120)
        os._exit(0)
    Path({marker!r}).write_text(json.dumps([os.getpid(), grandchild]))
    time.sleep(120)
"""
PLANT = ScriptDefect("the value changes", "scripts/target.py", "VALUE = 1", "VALUE = 2", "test_value")


def mini_baseline(root: Path, test_file: str = MINI_TEST, conftest: str | None = None) -> Path:
    baseline = root / "baseline"
    (baseline / "scripts").mkdir(parents=True)
    (baseline / "tests").mkdir()
    (baseline / "scripts" / "target.py").write_text("VALUE = 1\n", encoding="utf-8")
    (baseline / TESTS).write_text(test_file, encoding="utf-8")
    if conftest is not None:
        (baseline / "conftest.py").write_text(conftest, encoding="utf-8")
    return baseline


def test_a_planted_test_failure_counts_as_caught_only_when_the_test_run_ends_with_the_failure_status(tmp_path: Path) -> None:
    row = policy_script_defects.run_defect(mini_baseline(tmp_path / "plain"), tmp_path / "plain_work", PLANT, 60)
    check(row["caught"] is True, f"a failing named test with the failure exit status is caught: {row}")
    for status in (0, 2):
        override = f"def pytest_sessionfinish(session, exitstatus):\n    session.exitstatus = {status}\n"
        baseline = mini_baseline(tmp_path / f"override_{status}", conftest=override)
        row = policy_script_defects.run_defect(baseline, tmp_path / f"work_{status}", PLANT, 60)
        check(PLANT.test in row["failed_tests"], f"pytest must report the planted failure: {row}")
        check(row["caught"] is False, f"a named failure with exit {status} is not caught: {row}")
        check(f"exited with {status}," in row.get("problem", ""), f"the row names the exit status: {row}")


def test_a_test_run_deadline_stops_the_process_group_a_test_started_in_the_same_session(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    marker = tmp_path / "pids.json"
    baseline = mini_baseline(tmp_path, HANGING_TEST.format(marker=str(marker)))
    monkeypatch.setenv("PROCESS_LAUNCH_SESSION", "1")
    pids: list[int] = []
    try:
        code, output = run_tests(baseline, "test_hang", 8)
        check(code == 124 and "deadline" in output, f"the run fails at its deadline: {code} {output[-300:]}")
        check(marker.is_file(), "the test started its child before the deadline")
        pids = json.loads(marker.read_text(encoding="utf-8"))
        end = time.monotonic() + 5
        while any(alive(pid) for pid in pids) and time.monotonic() < end:
            time.sleep(0.05)
        left = [pid for pid in pids if alive(pid)]
        check(left == [], f"no process of the test run is left after the deadline: {left} of {pids}")
    finally:
        for pid in pids:
            if alive(pid):
                os.kill(pid, 9)


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_the_combined_rows_follow_the_inventory_and_keep_every_detail_field_of_the_shard_rows(tmp_path: Path) -> None:
    manifests(tmp_path, 3)
    code, output = combine(tmp_path, 3)
    check(code == 0, f"complete shards combine: {output[-500:]}")
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    inventory = policy_script_defects.inventory()
    check([row["case"] for row in combined["cases"]] == inventory, "the rows follow the inventory order")
    costs = case_shards.saved_costs(policy_script_defects.SUITE)
    for index in range(1, 4):
        manifest = json.loads((tmp_path / f"shard_{index}" / "manifest.json").read_text(encoding="utf-8"))
        selected = case_shards.select(inventory, f"{index}/3", costs)
        for kept in manifest["cases"]:
            row = next(row for row in combined["cases"] if row["case"] == kept["case"])
            check({**row, "shard": None} == {**kept, "shard": None}, f"the combined row keeps every field of {kept['case']}: {row}")
            check(row["shard"] == f"{index}/3" and kept["case"] in selected, f"the row names its shard: {row}")
    report = combined.get("report", {})
    check([row["defect"] for row in report.get("defects", [])] == inventory, f"the combined report lists the serial defect rows in order: {combined.keys()}")
    check(report.get("baseline_passed") is True and report.get("baseline_summary") == baseline()["baseline_summary"], f"it holds the baseline: {report.keys()}")


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        (lambda manifest: manifest["shared"].update(baseline_summary="160 passed"), "baseline"),
        (lambda manifest: manifest["shared"].update(baseline_passed=False), "baseline"),
        (lambda manifest: manifest.pop("shared"), "baseline"),
    ],
    ids=["differs", "failed", "missing"],
)
def test_the_combine_step_refuses_shards_whose_baselines_differ_fail_or_are_missing(tmp_path: Path, change: Any, expected: str) -> None:
    manifests(tmp_path, 3)
    rewrite(tmp_path / "shard_2" / "manifest.json", change)
    code, output = combine(tmp_path, 3)
    check(code == 1 and expected in output, f"the combine step names the baseline: {code} {output[-600:]}")


def test_the_combined_report_equals_the_serial_report_row_for_row(tmp_path: Path) -> None:
    defects = (DEFECTS[0], DEFECTS[1], DEFECTS[2], DEFECTS[3])
    named = sorted({defect.test for defect in defects})
    serial = run_script_defects(tmp_path / "serial", defects=defects, workers=2, baseline_tests=named)
    count = 2
    for index in range(1, count + 1):
        report = policy_script_defects.run_shard(tmp_path / "shards", f"{index}/{count}", 2, 180, defects=defects, baseline_tests=named)
        check(report["baseline_passed"], f"the baseline of shard {index} passes: {report['baseline_summary']}")
    result = policy_script_defects.combine(count, tmp_path / "shards", defects=defects, baseline_tests=named)
    check(result["status"] == "pass", f"the combine step passes complete shards: {result['problems']}")
    combined = result["report"]
    check([row["defect"] for row in combined["defects"]] == [defect.name for defect in defects], "the rows follow the inventory order")
    check(combined["defects"] == serial["defects"], f"every defect row is the serial row: {combined['defects']} != {serial['defects']}")
    check(
        combined["baseline_passed"] == serial["baseline_passed"] and combined["baseline_summary"] == serial["baseline_summary"],
        "the baseline is the serial baseline",
    )
    check(combined["baseline_executed"] == serial["baseline_executed"], f"both ran the same tests: {combined['baseline_executed']}")


def test_a_shard_runs_the_whole_script_test_file_as_its_baseline(tmp_path: Path) -> None:
    count = len(DEFECTS)
    shard = f"{count}/{count}"
    result = run_command(
        sys.executable,
        ["-m", "scripts.infrastructure.policy_script_defects", "run", "--shard", shard, "--directory", str(tmp_path), "--workers", "1"],
        cwd=ROOT,
        timeout=1500,
    )
    manifest = json.loads((tmp_path / f"shard_{count}" / "manifest.json").read_text(encoding="utf-8"))
    total = len(collected())
    summary = str(manifest.get("shared", {}).get("baseline_summary", ""))
    counted = sum(int(number) for number in re.findall(r"(\d+) (?:passed|skipped|xfailed|xpassed)", summary))
    check(result.returncode == 0, f"the shard passes: {(result.stdout + result.stderr)[-500:]}")
    check(manifest.get("shared", {}).get("baseline_passed") is True, f"the manifest records the passing baseline: {manifest.get('shared')}")
    check(total > 100 and counted == total, f"the baseline ran all {total} tests of the file: {summary!r}")
    check(manifest.get("shared", {}).get("baseline_executed") == list(collected()), "the manifest records the ID of every test that the baseline ran")


@pytest.mark.parametrize("value", ["nan", "inf", "-inf", "0", "-5", "1e9"])
def test_a_deadline_that_is_not_finite_positive_and_bounded_is_refused_before_any_defect_starts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, value: str
) -> None:
    started: list[str] = []

    def run_shard_stub(*arguments: Any, **keywords: Any) -> dict[str, Any]:
        started.append("started")
        return {"shard": "all", "baseline_passed": True, "defects": []}

    monkeypatch.setattr(policy_script_defects, "run_shard", run_shard_stub)
    monkeypatch.setattr(sys, "argv", ["policy_script_defects", "run", "--directory", str(tmp_path), "--deadline", value])
    with pytest.raises(SystemExit) as refused:
        policy_script_defects.main()
    check(refused.value.code == 2 and not started, f"--deadline {value} is refused before a run starts: {refused.value.code} {started}")


@pytest.mark.parametrize("summary", ["459 failed", "1 failed, 458 passed", "458 passed, 1 error", "no tests ran", "", "0 passed"])
def test_combine_refuses_a_passing_baseline_flag_that_its_summary_contradicts(tmp_path: Path, summary: str) -> None:
    manifests(tmp_path, 2)
    for path in tmp_path.glob("shard_*/manifest.json"):
        rewrite(path, lambda manifest: manifest.update(shared={**baseline(), "baseline_summary": summary}))
    code, output = combine(tmp_path, 2)
    check(code == 1 and "baseline" in output, f"a baseline with the summary {summary!r} did not pass: {code} {output[-500:]}")


def partial(ran: int, summary: str) -> dict[str, Any]:
    """A baseline record that claims a pass after it ran the first ``ran`` tests of the file only, with ``summary``."""
    return {"baseline_passed": True, "baseline_summary": summary, "baseline_executed": list(collected()[:ran])}


@pytest.mark.parametrize(
    "shared",
    [
        lambda total: partial(1, f"1 passed, {total - 1} deselected"),
        lambda total: partial(total, f"{total} passed, 1 deselected"),
        lambda total: partial(total - 1, f"{total - 1} passed, 1 skipped"),
        lambda total: partial(total, f"{total} passed, 1 skipped"),
        lambda total: partial(1, "1 passed"),
        lambda total: {**baseline(), "baseline_summary": "1 passed"},
        lambda total: partial(total - 1, f"{total - 1} passed"),
        lambda total: partial(total - 1, f"{total} passed"),
        lambda total: {**baseline(), "baseline_executed": [*collected()[1:], f"{TESTS}::test_not_in_the_file"]},
        lambda total: {**baseline(), "baseline_executed": [*collected()[1:], collected()[1]]},
        lambda total: {key: value for key, value in baseline().items() if key != "baseline_executed"},
    ],
    ids=[
        "one_of_all",
        "deselected",
        "skipped_one",
        "skipped_extra",
        "one_test",
        "one_pass_all_ids",
        "one_missing",
        "count_too_high",
        "other_test",
        "repeated",
        "no_ids",
    ],
)
def test_combine_refuses_a_baseline_that_did_not_run_the_whole_script_test_file(tmp_path: Path, shared: Any) -> None:
    manifests(tmp_path, 2)
    record = shared(len(collected()))
    for path in tmp_path.glob("shard_*/manifest.json"):
        rewrite(path, lambda manifest: manifest.update(shared=record))
    code, output = combine(tmp_path, 2)
    combined = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(code == 1 and combined["status"] == "fail" and "baseline" in output, f"a partial baseline must fail: {code} {output[-600:]}")


def test_combine_refuses_shards_when_the_tests_of_the_baseline_cannot_be_collected(tmp_path: Path) -> None:
    manifests(tmp_path, 2)
    result = policy_script_defects.combine(2, tmp_path, baseline_tests=["test_that_the_file_does_not_hold"])
    check(result["status"] == "fail" and "not known" in str(result["problems"]), f"an unknown selection proves nothing: {result['problems']}")


def test_a_failed_script_combine_attempt_leaves_a_failed_result_over_an_earlier_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    manifests(tmp_path, 2)
    check(policy_script_defects.combine(2, tmp_path)["status"] == "pass", "the first attempt passes")

    def broken(*arguments: Any, **keywords: Any) -> Any:
        raise RuntimeError("the retry stops in the middle")

    monkeypatch.setattr(case_shards, "collect", broken)
    with pytest.raises(RuntimeError, match="the retry stops"):
        policy_script_defects.combine(2, tmp_path)
    left = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(left["status"] == "fail" and bool(left["problems"]), f"an attempt that raises never leaves the earlier pass: {left}")


@pytest.mark.parametrize(
    "attempt",
    [
        lambda directory: case_shards.combine("example", ["a"], 0, directory, {}),
        lambda directory: ci_hooks.combine("no_such_group", 1, directory),
        lambda directory: feature_shards.combine("store", 0, directory),
    ],
    ids=["case_shards", "hook_group", "feature_shards"],
)
def test_a_shared_combine_step_that_raises_leaves_a_failed_result_over_an_earlier_pass(tmp_path: Path, attempt: Any) -> None:
    case_shards.write_combined(tmp_path, {"status": "pass", "problems": []})
    with pytest.raises((ValueError, KeyError)):
        attempt(tmp_path)
    left = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(left["status"] == "fail" and bool(left["problems"]), f"an attempt that raises never leaves the earlier pass: {left}")


@pytest.mark.parametrize("extra", [True, False])
def test_the_serial_run_and_the_shards_give_one_verdict_for_the_same_test_output(tmp_path: Path, extra: bool) -> None:
    line = f'    print("FAILED {TESTS}::test_other - planted")\n' if extra else ""
    baseline = mini_baseline(tmp_path, MINI_TEST.replace("def test_value():\n", "def test_value():\n" + line))
    row = policy_script_defects.run_defect(baseline, tmp_path / "work", PLANT, 60)
    report = {"baseline_passed": True, "baseline_summary": "1 passed", "baseline_executed": [f"{TESTS}::test_value"], "defects": [row]}
    shard = policy_script_defects.caught_defect(PLANT, row)
    check(policy_script_defects.passed(report) is shard, f"the serial and shard verdicts differ: {row}")
    check(row["caught"] is shard is (not extra), f"only the named test may fail: {row}")


NOTING_TEST = """import atexit
import os
import time
from pathlib import Path

from scripts.process import note_unconfirmed


def test_value():
    value = (Path(__file__).parents[1] / "scripts" / "target.py").read_text()
    if "VALUE = 1" not in value:
        with open({started!r}, "a") as started:
            started.write(value)
        if "VALUE = 4" in value:
            time.sleep(8)
        if {note} and "VALUE = 2" in value:
            note_unconfirmed("fixture: a stop that is not confirmed")
        if {plain} and "VALUE = 2" in value:
            os._exit(70)
        if {quoted} and "VALUE = 2" in value:
            atexit.register(lambda: (os.write(2, b"process launcher: exiting with status 70: 1 stop(s) were not confirmed\\n"), os._exit(70)))
        if {silent} and "VALUE = 2" in value:
            atexit.register(lambda: os.dup2(os.open(os.devnull, os.O_WRONLY), 2))
    assert "VALUE = 1" in value
"""


@pytest.mark.parametrize("stop", ["reported", "redirected", "none", "plain_70", "quoted_70"])
def test_only_a_reported_unconfirmed_stop_starts_no_further_defect_and_keeps_the_workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stop: str) -> None:
    started = tmp_path / "started"
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    kept: list[Path] = []

    def build(baseline: Path) -> None:
        kept.append(baseline.parent)
        mini_baseline(
            baseline.parent,
            NOTING_TEST.format(
                started=str(started), note=stop in ("reported", "redirected"), plain=stop == "plain_70", quoted=stop == "quoted_70", silent=stop == "redirected"
            ),
        )
        shutil.copy2(ROOT / "scripts/process.py", baseline / "scripts/process.py")

    monkeypatch.setattr(policy_script_defects, "build_baseline", build)
    slow = ScriptDefect("a slow run", "scripts/target.py", "VALUE = 1", "VALUE = 4", "test_value")
    third = ScriptDefect("the value changes again", "scripts/target.py", "VALUE = 1", "VALUE = 3", "test_value")
    arguments: tuple[Any, ...] = (tmp_path / "output", None, 2, 60, [slow, PLANT, third], ["test_value"])
    if stop in ("plain_70", "quoted_70"):
        try:
            report = policy_script_defects.run_shard(*arguments)
        finally:
            recorded = take_unconfirmed()
        rows = report["defects"]
        check([row["caught"] for row in rows] == [True, False, True], f"a plain exit 70 is one failed defect and the others still run: {rows}")
        check("exited with 70" in rows[1].get("problem", ""), f"the failed row names the exit status: {rows[1]}")
        check(not kept[0].exists(), f"the workspace of an ordinary failure is removed: {kept}")
        check(not recorded, "this process records no unconfirmed stop")
        return
    if stop == "none":
        report = policy_script_defects.run_shard(*arguments)
        check(policy_script_defects.passed(report) and len(report["defects"]) == 3, f"every healthy defect is caught: {report}")
        check(not kept[0].exists(), f"a healthy run removes its workspace: {kept}")
        return
    try:
        with pytest.raises(LaunchesNotStopped) as caught:
            policy_script_defects.run_shard(*arguments)
    finally:
        recorded = take_unconfirmed()
    ran = sorted(started.read_text().splitlines())
    check(ran == ["VALUE = 2", "VALUE = 4"], f"no defect starts after the unconfirmed stop: {ran}")
    check(not (kept[0] / f"defect_{len(DEFECTS) + 2:03d}").exists(), "the third workspace is never made")
    check(kept[0].is_dir() and str(kept[0]) in str(getattr(caught.value, "__notes__", [])), f"the workspace is kept and named: {caught.value}")
    check(any("70" in text for text in recorded), f"this process records the stop, so it also exits 70: {recorded}")


def test_a_collection_that_reports_an_unconfirmed_stop_raises(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repository = tmp_path / "repository"
    (repository / "scripts").mkdir(parents=True)
    (repository / "tests").mkdir()
    shutil.copy2(ROOT / "scripts/process.py", repository / "scripts/process.py")
    note = 'from scripts.process import note_unconfirmed\n\nnote_unconfirmed("fixture: a stop that is not confirmed")\n\n\ndef test_value():\n    pass\n'
    (repository / TESTS).write_text(note, encoding="utf-8")
    monkeypatch.setattr(policy_script_defects, "REPO_ROOT", repository)
    try:
        with pytest.raises(LaunchesNotStopped):
            policy_script_defects.collected_tests(None, tmp_path)
    finally:
        take_unconfirmed()


def test_a_script_shard_retry_that_raises_leaves_a_failed_manifest_over_an_earlier_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    manifests(tmp_path, 2)
    path = tmp_path / "shard_1" / "manifest.json"

    def broken(*arguments: Any, **keywords: Any) -> Any:
        raise RuntimeError("the retry stops before its first defect")

    monkeypatch.setattr(case_shards, "saved_costs", broken)
    with pytest.raises(RuntimeError, match="the retry stops"):
        policy_script_defects.run_shard(tmp_path, "1/2", 1, 60)
    left = json.loads(path.read_text(encoding="utf-8"))
    check(left["status"] == "fail" and "in progress" in str(left["problems"]), f"the earlier pass does not stand: {left}")


def test_a_hook_shard_retry_that_raises_leaves_no_earlier_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "manifest.json").write_text('{"status": "pass"}', encoding="utf-8")
    skipped = {"status": "pass", "hooks": [{"hook": "a", "exit": 0, "skipped": True}]}
    (tmp_path / "report.json").write_text(json.dumps(skipped), encoding="utf-8")

    def broken(*arguments: Any, **keywords: Any) -> Any:
        raise RuntimeError("the retry stops before its hook")

    monkeypatch.setattr(ci_hooks, "usable", broken)
    with pytest.raises(RuntimeError, match="the retry stops"):
        ci_hooks.run(ROOT, "checks", ["a"], tmp_path, "", "", "1/2")
    report = json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))
    check(not (tmp_path / "manifest.json").exists() and report["status"] == "fail", f"the earlier pass does not stand: {report}")
    check(not ci_hooks.shard_skipped(tmp_path), "an unfinished attempt is not a skipped one")


@pytest.mark.parametrize("runner", [run_feature_columns_e2e, run_feature_sources_e2e], ids=["columns", "sources"])
def test_a_feature_shard_retry_that_raises_leaves_a_failed_report_over_an_earlier_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, runner: Any) -> None:
    (tmp_path / "report.json").write_text('{"status": "pass", "problems": []}', encoding="utf-8")

    def broken(*arguments: Any, **keywords: Any) -> Any:
        raise RuntimeError("the retry stops before its first case")

    monkeypatch.setattr(runner, "case_names", broken)
    with pytest.raises(RuntimeError, match="the retry stops"):
        runner.run(tmp_path, None, "1/2")
    left = json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))
    check(left["status"] == "fail" and bool(left["problems"]), f"the earlier pass does not stand: {left}")


HOOK_GROUP = next(iter(json.loads((ROOT / "config/quality/ci_groups.json").read_text(encoding="utf-8"))["hook_shards"]))
REFUSED_COMBINES = [
    (case_shards, ["combine", "--suite", "example", "--inventory", "no_such_file", "--count", "1", "--directory"]),
    (case_shards, ["combine", "--suite", "example", "--inventory", "no_such_file", "--directory"]),
    (feature_shards, ["combine", "--directory"]),
    (feature_shards, ["combine", "--suite", "sources", "--count", "0", "--directory"]),
    (ci_hooks, ["--group", "no_such_group", "--combine", "--count", "1", "--output-directory"]),
    (ci_hooks, ["--group", HOOK_GROUP, "--combine", "--count", "99", "--output-directory"]),
    (ci_hooks, ["--group", HOOK_GROUP, "--combine", "--output-directory"]),
    (role_boundary_shards, ["combine", "--suite", role_boundary_shards.CHECKS, "--directory"]),
    (policy_script_defects, ["combine", "--directory"]),
]


@pytest.mark.parametrize(
    ("module", "arguments"),
    REFUSED_COMBINES,
    ids=["cases_inventory", "cases_no_count", "feature_no_suite", "feature_count", "hook_group", "hook_count", "hook_no_count", "roles", "scripts"],
)
def test_a_refused_combine_command_leaves_a_failed_result_over_an_earlier_pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, module: Any, arguments: list[str]
) -> None:
    case_shards.write_combined(tmp_path, {"status": "pass", "problems": []})
    monkeypatch.setattr(sys, "argv", ["combine", *arguments, str(tmp_path)])
    with pytest.raises(SystemExit) as refused:
        module.main()
    left = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(refused.value.code != 0 and left["status"] == "fail" and bool(left["problems"]), f"the earlier pass does not stand: {left}")


def test_a_command_that_is_not_a_combine_leaves_the_combined_result(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case_shards.write_combined(tmp_path, {"status": "pass", "problems": []})
    monkeypatch.setattr(sys, "argv", ["shards", "plan", "--suite", "sources", "--count", "0", "--directory", str(tmp_path)])
    with pytest.raises(SystemExit):
        feature_shards.main()
    check(json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))["status"] == "pass", "only a combine replaces the result")


def test_an_empty_stop_record_is_not_a_reported_stop(tmp_path: Path) -> None:
    with policy_workspace.stop_record(tmp_path) as record:
        policy_workspace.require_confirmed_stop(70, record.path, "a child that wrote nothing")
        policy_workspace.require_confirmed_stop(None, record.path, "a child stopped at its deadline that wrote nothing")
        check(not take_unconfirmed(), "an empty record reports no stop")
        record.path.write_text("a stop\n", encoding="utf-8")
        policy_workspace.require_confirmed_stop(1, record.path, "a child with another status")
        for status in (70, None):
            try:
                with pytest.raises(LaunchesNotStopped):
                    policy_workspace.require_confirmed_stop(status, record.path, "a child that wrote a stop")
            finally:
                take_unconfirmed()
    check(record.path.is_file(), "a record that holds a stop is kept as evidence")
    with policy_workspace.stop_record(tmp_path) as unused:
        pass
    check(not unused.path.exists(), "an unused record is removed")


@pytest.mark.parametrize("planted", ["symlink", "fifo"])
def test_a_stop_record_is_never_created_over_something_at_its_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, planted: str) -> None:
    monkeypatch.setattr(policy_workspace.uuid, "uuid4", lambda: uuid.UUID(int=1))
    path, target = tmp_path / f"stop_record_{uuid.UUID(int=1).hex}", tmp_path / "target"
    target.write_text("unchanged", encoding="utf-8")
    if planted == "symlink":
        path.symlink_to(target)
    else:
        os.mkfifo(path)
    with pytest.raises(FileExistsError), policy_workspace.stop_record(tmp_path):
        pass
    check(target.read_text(encoding="utf-8") == "unchanged" and path.exists(), "what was at the path is left as it was")


# A child of the launcher that records one stop and says whether the record variable still stands for programs it starts itself.
NOTING_CHILD = """import os
from scripts.process import note_unconfirmed

note_unconfirmed("fixture: a stop that is not confirmed")
print("inherited", sorted(name for name in os.environ if name.startswith("PROCESS_STOP_RECORD")))
"""


@pytest.mark.parametrize("planted", ["symlink", "fifo"])
def test_the_launcher_writes_no_record_to_a_path_that_the_environment_names(tmp_path: Path, planted: str) -> None:
    """A parent passes an open descriptor: a path in the environment is not opened, so a symlink is not followed and a FIFO cannot block the launcher."""
    path, target = tmp_path / "record", tmp_path / "target"
    target.write_text("unchanged", encoding="utf-8")
    if planted == "symlink":
        path.symlink_to(target)
    else:
        os.mkfifo(path)
    environment = {**os.environ, "PROCESS_STOP_RECORD_FILE": str(path)}
    result = run_command(sys.executable, ["-c", NOTING_CHILD], cwd=ROOT, env=environment, timeout=30, own_session=True)
    check(result.returncode == 70 and "fixture: a stop" in result.stderr, f"the stop is still reported: {result.returncode} {result.stderr}")
    check(target.read_text(encoding="utf-8") == "unchanged", "nothing is written through the path")


@pytest.mark.parametrize("kind", ["regular", "pipe", "closed", "text"])
def test_the_launcher_writes_its_record_only_to_an_open_regular_file(tmp_path: Path, kind: str) -> None:
    record = tmp_path / "record"
    reader = writer = -1
    if kind == "regular":
        writer = os.open(record, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    elif kind == "pipe":
        reader, writer = os.pipe()
        os.set_blocking(reader, False)
    value = {"regular": str(writer), "pipe": str(writer), "closed": "999", "text": "not a number"}[kind]
    environment = {**os.environ, "PROCESS_STOP_RECORD_FD": value}
    try:
        passed = (writer,) if writer >= 0 else ()
        result = run_command(sys.executable, ["-c", NOTING_CHILD], cwd=ROOT, env=environment, timeout=30, own_session=True, pass_fds=passed)
        check(result.returncode == 70 and "fixture: a stop" in result.stderr, f"the stop is still reported: {result.returncode} {result.stderr}")
        check("inherited []" in result.stdout, f"a program that the child starts gets no record variable: {result.stdout}")
        if kind == "regular":
            check("fixture: a stop" in record.read_text(encoding="utf-8"), "the control: the open regular file receives the stop")
        elif kind == "pipe":
            with pytest.raises(BlockingIOError):
                os.read(reader, 1)
    finally:
        for descriptor in (reader, writer):
            if descriptor >= 0:
                os.close(descriptor)


# The script test records a stop, or not, and then hangs past the deadline of its run.
DEADLINE_TEST = """import time

from scripts.process import note_unconfirmed


def test_value():
    if {note}:
        note_unconfirmed("fixture: a stop that is not confirmed")
    time.sleep(60)


if {collecting}:
    test_value()
"""


@pytest.mark.parametrize("note", [True, False], ids=["stop_recorded", "plain_deadline"])
@pytest.mark.parametrize("caller", ["run", "collection"])
def test_a_child_stopped_at_its_deadline_still_has_its_stop_record_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caller: str, note: bool) -> None:
    repository = mini_baseline(tmp_path, DEADLINE_TEST.format(note=note, collecting=caller == "collection"))
    shutil.copy2(ROOT / "scripts/process.py", repository / "scripts/process.py")
    monkeypatch.setattr(policy_script_defects, "REPO_ROOT", repository)
    monkeypatch.setattr(policy_script_defects, "COLLECT_SECONDS", 8)

    def call() -> object:
        if caller == "collection":
            return policy_script_defects.collected_tests(None, tmp_path)
        return run_tests(repository, None, 8)

    try:
        if note:
            with pytest.raises(LaunchesNotStopped):
                call()
        else:
            check("deadline" in str(call()), "a deadline without a record stays an ordinary failure")
    finally:
        recorded = take_unconfirmed()
    check(bool(recorded) is note, f"only a recorded stop is escalated: {recorded}")


# Invalid command lines of a shard run, each refused at another stage.
REFUSED_RUNS = {
    "workers": ["--workers", "0"],
    "deadline": ["--deadline", "nan"],
    "workers_type": ["--workers", "many"],
    "unknown_option": ["--no-such-option"],
}


@pytest.mark.parametrize("refusal", list(REFUSED_RUNS))
@pytest.mark.parametrize("suite", ["scripts", "roles"])
def test_a_refused_shard_run_leaves_a_failed_manifest_over_an_earlier_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suite: str, refusal: str) -> None:
    module: Any = policy_script_defects if suite == "scripts" else role_boundary_shards
    chosen = [] if suite == "scripts" else ["--suite", role_boundary_shards.CHECKS]
    manifest = tmp_path / "shard_1" / "manifest.json"
    case_shards.replace_manifest(manifest.parent, {"status": "pass", "problems": []})
    monkeypatch.setattr(sys, "argv", ["shards", "run", *chosen, "--shard", "1/2", "--directory", str(tmp_path), *REFUSED_RUNS[refusal]])
    with pytest.raises(SystemExit) as refused:
        module.main()
    left = json.loads(manifest.read_text(encoding="utf-8"))
    check(refused.value.code != 0 and left["status"] == "fail", f"the earlier pass does not stand: {left}")


@pytest.mark.parametrize("arguments", [["--shard", "9/1"], ["--only", "no such case"], ["--no-such-option"]], ids=["shard", "only", "unknown_option"])
@pytest.mark.parametrize("runner", [run_feature_columns_e2e, run_feature_sources_e2e], ids=["columns", "sources"])
def test_a_refused_feature_run_leaves_a_failed_report_over_an_earlier_pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, runner: Any, arguments: list[str]
) -> None:
    report = tmp_path / "report.json"
    report.write_text('{"status": "pass", "problems": []}', encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["runner", "--output-directory", str(tmp_path), *arguments])
    with pytest.raises(SystemExit) as refused:
        runner.main()
    left = json.loads(report.read_text(encoding="utf-8"))
    check(refused.value.code != 0 and left["status"] == "fail", f"the earlier pass does not stand: {left}")


HOOK_SHARDS = json.loads((ROOT / "config/quality/ci_groups.json").read_text(encoding="utf-8"))["hook_shards"][HOOK_GROUP]


@pytest.mark.parametrize(
    "arguments",
    [
        ["--group", "no_such_group", "--shard", "1/2"],
        ["--group", HOOK_GROUP, "--shard", f"1/{HOOK_SHARDS + 1}"],
        ["--group", HOOK_GROUP, "--shard", f"1/{HOOK_SHARDS}", "--count", "many"],
    ],
    ids=["group", "shard_count", "argument_type"],
)
def test_a_refused_hook_shard_leaves_no_earlier_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, arguments: list[str]) -> None:
    folder = tmp_path / "shard_1"
    folder.mkdir()
    (folder / "manifest.json").write_text('{"status": "pass"}', encoding="utf-8")
    (folder / "report.json").write_text('{"status": "pass"}', encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["ci_hooks", *arguments, "--output-directory", str(tmp_path)])
    with pytest.raises(SystemExit) as refused:
        ci_hooks.main()
    report = json.loads((folder / "report.json").read_text(encoding="utf-8"))
    check(refused.value.code != 0 and report["status"] == "fail" and not (folder / "manifest.json").exists(), f"the earlier pass does not stand: {report}")


# Combine command lines that the parser itself refuses.
UNPARSED_COMBINES: list[tuple[Any, list[str]]] = [
    (case_shards, ["combine", "--suite", "example", "--inventory", "no_such_file", "--count", "many", "--directory"]),
    (feature_shards, ["combine", "--suite", "sources", "--count", "many", "--directory"]),
    (ci_hooks, ["--group", HOOK_GROUP, "--combine", "--count", "many", "--output-directory"]),
    (role_boundary_shards, ["combine", "--suite", role_boundary_shards.CHECKS, "--count", "many", "--directory"]),
    (policy_script_defects, ["combine", "--no-such-option", "--directory"]),
]


@pytest.mark.parametrize(("module", "arguments"), UNPARSED_COMBINES, ids=["cases", "feature", "hook", "roles", "scripts"])
def test_a_combine_command_that_the_parser_refuses_leaves_a_failed_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, module: Any, arguments: list[str]
) -> None:
    case_shards.write_combined(tmp_path, {"status": "pass", "problems": []})
    monkeypatch.setattr(sys, "argv", ["combine", *arguments, str(tmp_path)])
    with pytest.raises(SystemExit) as refused:
        module.main()
    left = json.loads((tmp_path / "combined.json").read_text(encoding="utf-8"))
    check(refused.value.code != 0 and left["status"] == "fail", f"the earlier pass does not stand: {left}")


@pytest.mark.parametrize(
    ("module", "arguments"),
    [
        (run_feature_columns_e2e, ["--list-cases", "--output-directory"]),
        (policy_script_defects, ["inventory", "--directory"]),
        (policy_script_defects, ["run", "--shard", "1/2", "--help", "--directory"]),
        (ci_hooks, ["--group", HOOK_GROUP, "--list", "--shard", "1/2", "--output-directory"]),
    ],
    ids=["list_cases", "inventory", "help", "hook_list"],
)
def test_a_command_that_runs_nothing_leaves_the_earlier_results(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, module: Any, arguments: list[str]) -> None:
    earlier = [tmp_path / "report.json", tmp_path / "shard_1" / "report.json", tmp_path / "shard_1" / "manifest.json"]
    (tmp_path / "shard_1").mkdir()
    for path in earlier:
        path.write_text('{"status": "pass"}', encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["command", *arguments, str(tmp_path)])
    try:
        module.main()
    except SystemExit as ended:
        check(ended.code == 0, f"the command succeeds: {ended.code}")
    check(all(path.read_text(encoding="utf-8") == '{"status": "pass"}' for path in earlier), "the earlier results are untouched")


def hook_root(root: Path) -> Path:
    """A repository root that holds only what the hook partition is read from."""
    for name in (".pre-commit-config.yaml", "config/quality/ci_groups.json"):
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / name, root / name)
    return root


@pytest.mark.parametrize("group", ["no_such_group", "../../../escaped", HOOK_GROUP])
def test_the_default_hook_folder_is_derived_only_from_a_known_group(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, group: str) -> None:
    root = hook_root(tmp_path / "a" / "b" / "repository")
    monkeypatch.setattr(sys, "argv", ["ci_hooks", "--root", str(root), "--group", group, "--combine", "--count", "many" if group == HOOK_GROUP else "1"])
    with pytest.raises(SystemExit) as refused:
        ci_hooks.main()
    written = sorted(path.relative_to(tmp_path).as_posix() for path in tmp_path.rglob("combined.json"))
    expected = [f"a/b/repository/data/e2e/hooks/{group}/combined.json"] if group == HOOK_GROUP else []
    check(refused.value.code != 0 and written == expected, f"the failed result is written only under a known group: {written}")


def broken_baseline(directory: Path, key: str, value: object) -> None:
    shards = manifests(directory, 2)
    for index in range(1, len(shards) + 1):
        path = directory / f"shard_{index}" / "manifest.json"
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if key == "case":
            manifest["cases"][0]["case"] = value
        else:
            manifest["shared"].update({key: value, "baseline_summary": "1 passed"})
        path.write_text(json.dumps(manifest), encoding="utf-8")


@pytest.mark.parametrize(
    ("key", "value", "problem"),
    [
        ("baseline_executed", [{"id": 1}], "not a string"),
        ("baseline_executed", [["nested"]], "not a string"),
        ("baseline_executed", [1], "not a string"),
        ("case", ["nested"], "exactly once"),
    ],
    ids=["object_id", "list_id", "number_id", "case_name"],
)
def test_combine_names_malformed_evidence_as_a_problem(tmp_path: Path, key: str, value: object, problem: str) -> None:
    broken_baseline(tmp_path, key, value)
    result = policy_script_defects.combine(2, tmp_path)
    check(result["status"] == "fail" and problem in str(result["problems"]), f"the malformed value is a named problem: {result['problems'][:3]}")


def test_concurrent_writers_of_one_manifest_all_finish_and_leave_one_whole_file(tmp_path: Path) -> None:
    def write(number: int) -> None:
        for attempt in range(60):
            case_shards.write_started(tmp_path, f"suite_{number}", f"{attempt}/60")
            feature_shards.write_unfinished(tmp_path, "report.json", {"suite": f"suite_{number}"})
            case_shards.write_combined(tmp_path, {"suite": f"suite_{number}", "status": "fail"})

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(write, range(8)))
    for name in ("manifest.json", "report.json", "combined.json"):
        check(json.loads((tmp_path / name).read_text(encoding="utf-8"))["status"] == "fail", f"{name} is one whole file")
    check(not list(tmp_path.glob("*.partial")), "no staging file is left")


def test_a_writer_waits_for_the_folder_lock_and_fails_visibly_at_its_deadline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case_shards.write_started(tmp_path, "suite", "1/1")
    monkeypatch.setattr(case_shards, "LOCK_SECONDS", 0.5, raising=False)
    holder = os.open(tmp_path / ".write.lock", os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(holder, fcntl.LOCK_EX)
        with pytest.raises(TimeoutError, match="lock"):
            case_shards.write_started(tmp_path, "other", "1/1")
    finally:
        os.close(holder)
    check(json.loads((tmp_path / "manifest.json").read_text(encoding="utf-8"))["suite"] == "suite", "the held folder is not written")
    case_shards.write_started(tmp_path, "other", "1/1")
