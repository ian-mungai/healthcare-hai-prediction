"""Synthetic dbt artifact regressions through the real readers of the fixture kit and the gold checks, with inert launcher transport and fixture production."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from orchestration import launcher
from scripts.lakehouse import dbt_package_archive, package_fixture, run_gold_e2e
from scripts.quality.run_worktree_checks_e2e import synthetic_archive
from tests.support import check

TEST_NAME = "assert_report_input"
TEST_ID = f"test.report_fixture.{TEST_NAME}"
RELEASE_ID = "test.report_fixture.release_copy_consistency_dim_release_.0123456789"


@dataclass(frozen=True)
class DbtReply:
    rows: tuple[tuple[str, str], ...]
    exit_code: int = 0


class DbtTransport:
    """Emit synthetic dbt artifacts where a launcher attempt would produce them."""

    def __init__(self) -> None:
        self.replies: list[DbtReply] = []
        self.emitted: list[DbtReply] = []
        self.allocations: list[str] = []
        self.released: list[str] = []

    def allocate(self) -> str:
        allocation = f"synthetic-allocation-{len(self.allocations)}"
        self.allocations.append(allocation)
        return allocation

    def principal_alloc(self, allocation: str) -> dict[str, str]:
        check(allocation in self.allocations, "only this test's synthetic allocation is used")
        return {"kind": "alloc", "alloc_id": allocation}

    def release_allocation(self, allocation: str) -> None:
        self.released.append(allocation)

    def run_attempt(
        self, principal: dict[str, Any], template: str, launch: str, args: list[str], params: dict[str, Any], **_arguments: Any
    ) -> launcher.AttemptResult:
        check(principal["alloc_id"] in self.allocations, "the real Session supplies the synthetic allocation principal")
        check(template == "fixture_dbt", "no other launcher template is permitted by this test transport")
        check(args[0] == "test", "only the requested dbt test command reaches the transport")
        check(bool(self.replies), "each dbt command must consume an explicitly supplied synthetic reply")
        reply = self.replies.pop(0)
        path = Path(params["case_host"]) / "target/run_results.json"
        check(not path.exists(), "the real dbt reader removes stale results before invoking transport")
        path.write_text(json.dumps({"results": [{"unique_id": unique_id, "status": status} for unique_id, status in reply.rows]}), encoding="utf-8")
        self.emitted.append(reply)
        return launcher.AttemptResult(launch, "exited", reply.exit_code, "synthetic dbt output", "", {})


@dataclass
class Rig:
    folder: Path
    transport: DbtTransport

    def make_case(self, name: str) -> package_fixture.Case:
        folder = self.folder / "cases" / name
        target = folder / "target"
        target.mkdir(parents=True, exist_ok=True)
        if not (folder / "project").exists():
            dbt_package_archive.copy_project(self.folder / "checkout/dbt", folder / "project")
        identifiers = {TEST_ID, "model.report_fixture.dim_release"}
        nodes = {
            unique_id: {
                "resource_type": unique_id.split(".")[0],
                "name": unique_id.split(".")[2],
                "checksum": {"checksum": hashlib.sha256(unique_id.encode()).hexdigest()},
            }
            for unique_id in identifiers
        }
        nodes[RELEASE_ID] = {
            "resource_type": "test",
            "name": "release_copy_consistency_dim_release_",
            "attached_node": "model.report_fixture.dim_release",
            "config": {"enabled": True, "severity": "error"},
        }
        (target / "manifest.json").write_text(json.dumps({"nodes": nodes, "sources": {}, "disabled": {}}), encoding="utf-8")
        return package_fixture.Case(name, folder)


@pytest.fixture
def rig(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Rig]:
    monkeypatch.delenv("HAI_ALLOCATION", raising=False)
    for name, value in {
        "AWS_PROFILE": "dbt_report_no_cloud",
        "AWS_CONFIG_FILE": "/dev/null",
        "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
        "AWS_EC2_METADATA_DISABLED": "true",
    }.items():
        monkeypatch.setenv(name, value)
    transport = DbtTransport()
    harness = Rig(tmp_path, transport)
    synthetic_archive(tmp_path / "checkout")
    monkeypatch.setattr(dbt_package_archive, "ROOT", tmp_path / "checkout")
    active_before = tuple(package_fixture.ACTIVE)
    monkeypatch.setattr(package_fixture.launcher, "load_client", lambda *_args, **_kwargs: transport)
    monkeypatch.setattr(package_fixture, "TEST_REGISTRY", None)
    yield harness
    check(tuple(package_fixture.ACTIVE) == active_before, "every real reservation removes its active Session")
    check(transport.released == transport.allocations, "every synthetic allocation is released, including refused controls")


@pytest.mark.parametrize("failed_status", ["fail", "error"])
def test_raw_results_do_not_replace_an_earlier_failure_with_pass(rig: Rig, failed_status: str) -> None:
    rig.transport.replies = [DbtReply(((TEST_ID, failed_status), (TEST_ID, "pass")))]
    with package_fixture.reservation() as session:
        case = rig.make_case("raw_duplicate")
        try:
            _code, _tail, statuses = package_fixture.dbt(case, ["test", "--select", TEST_NAME], session)
        except package_fixture.FixtureError as refusal:
            message = str(refusal).lower()
            check(TEST_ID in str(refusal) and ("duplicate" in message or "ambig" in message), "refusal must identify the duplicate full unique ID")
        else:
            check(statuses.get(TEST_ID) == failed_status, "a later pass must not erase the earlier failure for the identical full unique ID")
    check(len(rig.transport.emitted) == 1, "the real reader consumed the duplicate raw result list")


def test_gold_test_nodes_rejects_nonzero_control_exit_with_passing_rows(rig: Rig) -> None:
    rig.transport.replies = [DbtReply(((TEST_ID, "pass"),), exit_code=7)]
    with package_fixture.reservation():
        case = rig.make_case("gold_nonzero")
        problems, evidence = run_gold_e2e.test_nodes(case, [TEST_NAME], require_release_test=True)
    check(not run_gold_e2e.not_passing(evidence["statuses"]), "the rows pass and the required release declaration is valid")
    check(any("dbt" in problem.lower() and "7" in problem for problem in problems), "gold test evidence must preserve the control command's exit 7")


@pytest.mark.parametrize("other_id", [f"test.other_package.{TEST_NAME}", f"test.report_fixture.{TEST_NAME}.fedcba9876"])
def test_gold_short_names_do_not_erase_a_distinct_ids_failure(rig: Rig, other_id: str) -> None:
    rig.transport.replies = [DbtReply(((TEST_ID, "fail"), (other_id, "pass")))]
    with package_fixture.reservation():
        case = rig.make_case("gold_names")
        try:
            problems, _evidence = run_gold_e2e.test_nodes(case, [TEST_NAME], require_release_test=True)
        except package_fixture.FixtureError as refusal:
            message = str(refusal).lower()
            check(
                TEST_NAME in str(refusal) and any(word in message for word in ("ambig", "collis", "duplicate")), "refusal must identify ambiguous test evidence"
            )
        else:
            check(any(TEST_NAME in problem for problem in problems), "the failure must survive reduction of distinct full IDs to one short name")


@pytest.mark.parametrize("status", ["pass", "success"])
def test_gold_test_nodes_accepts_passing_distinct_test_ids(rig: Rig, status: str) -> None:
    rows = ((TEST_ID, status), (f"test.other_package.{TEST_NAME}", status), (f"test.report_fixture.{TEST_NAME}.fedcba9876", status))
    rig.transport.replies = [DbtReply(rows)]
    with package_fixture.reservation():
        case = rig.make_case("gold_positive")
        problems, evidence = run_gold_e2e.test_nodes(case, [TEST_NAME], require_release_test=True)
    check(problems == [], "legitimate passing test IDs must not receive a blanket package or short-name collision refusal")
    check(bool(evidence["statuses"]), "the real gold reader retains passing status evidence")
    check(rig.transport.emitted == [DbtReply(rows)], "the real raw reader consumes the supplied distinct IDs")


def test_gold_name_helper_accepts_passing_distinct_resource_ids() -> None:
    raw = {"model.package_one.shared_name": "success", "seed.package_two.shared_name": "success", "test.package_one.shared_name.0123456789": "pass"}
    statuses = run_gold_e2e.statuses_by_name(raw)
    check(bool(statuses) and run_gold_e2e.not_passing(statuses) == [], "distinct passing resource IDs may share a short name without a blanket refusal")
