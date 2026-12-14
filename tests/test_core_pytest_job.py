"""The pytest run with coverage is its own hosted Core job, so Core Configuration Policy Checks keeps the policy E2E and the checks beside it.

The cases read the real workflow, group files and configuration.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from scripts.quality import core_commands
from scripts.quality.repo_checks import load_yaml
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
GROUP = "configuration_pytest_checks"
PART = "core_configuration_pytest"
TITLE = "Core Configuration Pytest Checks"
POLICY_TITLE = "Core Configuration Policy Checks"
TARGET_MINUTES = 45
COVERAGE_COMMAND = '"$python_bin" -m pytest --cov=scripts.infrastructure --cov-report=term-missing -q --ignore-glob="tests/test_ingestion_registry*.py"'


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
    check(inventory[GROUP] == [COVERAGE_COMMAND], f"the pytest group runs the coverage command once: {inventory.get(GROUP)}")


def test_the_pytest_job_is_one_hosted_core_part_with_its_own_worker_limit() -> None:
    config = load_json("config/quality/ci_groups.json")
    check(config["parts"][PART] == [GROUP], f"the part holds the pytest group: {config['parts'].get(PART)}")
    check(GROUP not in config["parts"]["core_configuration_policy"], "the policy part does not hold the pytest group")
    limit = config["worker_limits"][GROUP]
    leg = core_legs()[TITLE]
    check(limit["job"] == TITLE and limit["minutes"] == leg["timeout"], f"the worker limit is the job timeout: {limit} against {leg}")
    check(leg["part"] == PART, f"the leg runs the pytest part: {leg}")


def test_the_pytest_job_is_in_the_job_registry_and_the_gate_needs_the_core_job() -> None:
    check(TITLE in load_json("config/quality/ci_jobs.json"), "config/quality/ci_jobs.json lists the pytest job")
    check("core" in workflow_jobs()["ci_gate"]["needs"], "the gate waits for the Core job, which holds every Core leg")


def test_every_core_policy_job_estimate_is_within_the_target_and_its_timeout_is_two_to_two_point_six_times_it() -> None:
    entries = {entry["job"]: entry for entry in load_json("config/quality/job_durations.json")["jobs"]}
    legs = core_legs()
    for title in (TITLE, POLICY_TITLE):
        entry = entries[title]
        measured, timeout = float(entry["measured_minutes"]), int(entry["timeout_minutes"])
        check(measured <= TARGET_MINUTES, f"{title}: the estimate of {measured} minutes is over {TARGET_MINUTES}")
        check(2.0 * measured <= timeout <= 2.6 * measured, f"{title}: the timeout of {timeout} is not 2 to 2.6 times {measured}")
        check(legs[title]["timeout"] == timeout, f"{title}: the workflow timeout {legs[title]['timeout']} is not the recorded {timeout}")
        check("estimate" in entry["basis"] or "hosted" in entry["basis"], f"{title}: the basis says where the figure comes from")
