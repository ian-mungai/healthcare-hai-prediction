"""The pytest run with coverage is five groups in three hosted Core jobs, so each stays within the time target.

Core Configuration Policy Checks keeps the policy E2E.

The cases read the real workflow, group files and configuration.
"""

from __future__ import annotations

import fnmatch
import json
from pathlib import Path
from typing import Any

import pytest

from scripts.quality import core_commands
from scripts.quality.repo_checks import load_yaml
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
GROUP = "configuration_pytest_checks"
# The hosted part and job title of each pytest group.
JOBS = {
    GROUP: ("core_configuration_pytest", "Core Configuration Pytest Checks"),
    "configuration_pytest_data": ("core_configuration_pytest", "Core Configuration Pytest Checks"),
    "configuration_pytest_policy": ("core_configuration_pytest_policy", "Core Configuration Pytest Policy Checks"),
    "configuration_pytest_iam": ("core_configuration_pytest_policy", "Core Configuration Pytest Policy Checks"),
    "configuration_pytest_glossary": ("core_configuration_pytest_glossary", "Core Configuration Pytest Glossary Checks"),
}
POLICY_TITLE = "Core Configuration Policy Checks"
TARGET_MINUTES = 45
COVERAGE = '"$python_bin" -m pytest --cov=scripts.infrastructure --cov-report=term-missing -q -p no:cacheprovider'
FILES = {
    "configuration_pytest_data": ["tests/test_data_*.py", "tests/test_ingestion_s*.py", "tests/test_kms_*.py", "tests/test_manifest_*.py"],
    "configuration_pytest_policy": ["tests/test_policy_*.py"],
    "configuration_pytest_iam": ["tests/test_iam_*.py", "tests/test_role_boundary_*.py"],
    "configuration_pytest_glossary": ["tests/test_layer_*.py", "tests/test_glossary_*.py"],
}
LEFT_OUT = ["tests/test_ingestion_registry*.py", *(pattern for patterns in FILES.values() for pattern in patterns)]
COMMANDS = {
    GROUP: " ".join([COVERAGE, *(f'--ignore-glob="{pattern}"' for pattern in LEFT_OUT)]),
    **{group: " ".join([COVERAGE, *patterns]) for group, patterns in FILES.items()},
}


def load_json(path: str) -> Any:
    return json.loads((ROOT / path).read_text(encoding="utf-8"))


def workflow_jobs() -> dict[str, Any]:
    document = load_yaml((ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8"))
    jobs: dict[str, Any] = document["jobs"] if isinstance(document, dict) else {}
    check(jobs, "the workflow has jobs")
    return jobs


def core_legs() -> dict[str, dict[str, Any]]:
    return {str(leg["title"]): leg for leg in workflow_jobs()["core"]["strategy"]["matrix"]["include"]}


def test_the_policy_group_runs_no_pytest() -> None:
    inventory = core_commands.inventory(ROOT)
    check([command for command in inventory["configuration_policy_checks"] if " -m pytest " in command] == [], "no pytest command in the policy group")
    for group, command in COMMANDS.items():
        check(inventory.get(group) == [command], f"{group} runs its coverage command once: {inventory.get(group)}")


@pytest.mark.parametrize("group", JOBS)
def test_each_pytest_group_writes_its_own_coverage_file(group: str) -> None:
    """Two groups run at the same time in one job, so a shared coverage file would lose or mix results."""
    lines = (ROOT / f"scripts/ci/groups/{group}.sh").read_text(encoding="utf-8").splitlines()
    code = [line.strip() for line in lines if not line.lstrip().startswith("#")]
    found = [line for line in code if "COVERAGE_FILE" in line]
    check(found == [f'export COVERAGE_FILE="$scratch/{group}.coverage"'], f"{group} names its own coverage file once: {found}")
    check(code.index(found[0]) < next(index for index, line in enumerate(code) if " -m pytest " in line), f"{group} names the file before it starts pytest")


def groups_of(files: list[str], root: Path = ROOT) -> dict[str, list[str]]:
    """The pytest groups that run each file, by the rules of the shell and of pytest: ``*`` of a shell pattern stays in its folder and ``*`` of an
    --ignore-glob also crosses folders."""
    named = {"registry_checks": LEFT_OUT[:1], **FILES}
    runs = {file: [group for group, patterns in named.items() if any(Path(file).full_match(pattern) for pattern in patterns)] for file in files}
    for file, groups in runs.items():
        if not any(fnmatch.fnmatch(str(root / file), str(root / pattern)) for pattern in LEFT_OUT):
            groups.append(GROUP)
    return runs


def test_every_test_file_runs_in_exactly_one_group() -> None:
    """The files are read at every depth, so a pattern that matches nothing, two patterns that share a file and a file that no group runs fail."""
    files = sorted({path.relative_to(ROOT).as_posix() for name in ("test_*.py", "*_test.py") for path in (ROOT / "tests").rglob(name)})
    runs = groups_of(files)
    check({file: groups for file, groups in runs.items() if len(groups) != 1} == {}, "each test file runs in exactly one group")
    check({group for groups in runs.values() for group in groups} == {"registry_checks", *JOBS}, "every group runs a file")
    check(all(any(Path(file).full_match(pattern) for file in files) for pattern in LEFT_OUT), "every pattern names a file")


def test_a_test_file_in_a_subfolder_that_no_group_runs_is_seen() -> None:
    """The general run leaves out a folder with a policy name and the policy run reads one folder only."""
    check(groups_of(["tests/test_policy_new/test_example.py"]) == {"tests/test_policy_new/test_example.py": []}, "no group runs the file")
    check(groups_of(["tests/new/test_example.py"]) == {"tests/new/test_example.py": [GROUP]}, "the general group runs another subfolder")


@pytest.mark.parametrize("group", JOBS)
def test_each_pytest_group_is_in_its_hosted_core_part_with_its_own_worker_limit(group: str) -> None:
    config = load_json("config/quality/ci_groups.json")
    part, title = JOBS[group]
    wanted = [name for name, (its_part, _) in JOBS.items() if its_part == part]
    check(config["parts"][part] == wanted, f"the part holds its pytest groups: {config['parts'].get(part)}")
    check(group not in config["parts"]["core_configuration_policy"], "the policy part does not hold the pytest group")
    check(group in config["always"], "every scope runs the pytest group")
    limit = config["worker_limits"][group]
    leg = core_legs()[title]
    check(limit["job"] == title and limit["minutes"] == leg["timeout"], f"the worker limit is the job timeout: {limit} against {leg}")
    check(leg["part"] == part, f"the leg runs the pytest part: {leg}")


def test_the_pytest_jobs_are_in_the_job_registry_and_the_gate_needs_the_core_job() -> None:
    registry = load_json("config/quality/ci_jobs.json")
    check(all(title in registry for _, title in JOBS.values()), "config/quality/ci_jobs.json lists the pytest jobs")
    check("core" in workflow_jobs()["ci_gate"]["needs"], "the gate waits for the Core job, which holds every Core leg")


def test_every_core_policy_job_estimate_is_within_the_target_and_its_timeout_is_two_to_two_point_six_times_it() -> None:
    entries = {entry["job"]: entry for entry in load_json("config/quality/job_durations.json")["jobs"]}
    legs = core_legs()
    for title in (*(title for _, title in JOBS.values()), POLICY_TITLE):
        entry = entries[title]
        measured, timeout = float(entry["measured_minutes"]), int(entry["timeout_minutes"])
        check(measured <= TARGET_MINUTES, f"{title}: the estimate of {measured} minutes is over {TARGET_MINUTES}")
        check(2.0 * measured <= timeout <= 2.6 * measured, f"{title}: the timeout of {timeout} is not 2 to 2.6 times {measured}")
        check(legs[title]["timeout"] == timeout, f"{title}: the workflow timeout {legs[title]['timeout']} is not the recorded {timeout}")
        check("estimate" in entry["basis"] or "hosted" in entry["basis"], f"{title}: the basis says where the figure comes from")
