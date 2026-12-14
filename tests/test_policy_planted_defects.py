"""The planted policy defects of the policy E2E: each finds its target in the policy it changes and is caught by its intended case.

The cases run the real planted defects on the real rendered policies. A plant whose target is gone fails as ``target not found``, not as uncaught.
"""

from __future__ import annotations

import copy
from collections.abc import Iterator
from typing import Any

import pytest

from scripts.infrastructure import policy_cases, run_policy_e2e
from tests.support import check

LOGGING_PREFIX = "s3:PutBucketLogging on example-project-ci-bucket"
GRANTING_SID = "ManageApprovedBucketSecurity"


@pytest.fixture(scope="module")
def suite() -> Iterator[tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]]:
    operations = policy_cases.approved_requests()
    documents = run_policy_e2e.load_all()
    yield documents, [*policy_cases.all_cases(operations), *policy_cases.coverage_cases(documents)]


def grants_logging(documents: dict[str, dict[str, Any]]) -> bool:
    return "s3:PutBucketLogging" in run_policy_e2e.as_list(policy_cases.by_sid(documents, "s3", GRANTING_SID)["Action"])


def test_the_logging_plant_removes_the_grant_from_the_statement_that_holds_it_and_is_caught(
    suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]],
) -> None:
    documents, cases = suite
    check(grants_logging(documents), f"the shipped s3 policy grants s3:PutBucketLogging in {GRANTING_SID}")
    plants = {name: plant for name, plant in policy_cases.planted_defects().items() if plant[0] == LOGGING_PREFIX}
    check(len(plants) == 1, f"exactly one plant names {LOGGING_PREFIX}: {sorted(plants)}")
    (name, (prefix, mutation)), *_ = plants.items()
    mutated = copy.deepcopy(documents)
    mutation(mutated)
    check(not grants_logging(mutated), f"{name}: the plant removes s3:PutBucketLogging from {GRANTING_SID}")
    check(mutated != documents, f"{name}: the plant changes the policies")
    caught = [item["label"] for item in run_policy_e2e.evaluate_cases(mutated, cases) if item["label"].startswith(prefix)]
    check(caught, f"{name}: the plant is caught by a case that starts with {prefix!r}")


def test_dropping_a_statement_that_the_policy_does_not_hold_fails_as_target_not_found(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, _ = suite
    with pytest.raises(LookupError, match="target not found"):
        policy_cases.drop(copy.deepcopy(documents), "s3", GRANTING_SID, "NoSuchStatement")
    with pytest.raises(LookupError, match="target not found"):
        policy_cases.by_sid(copy.deepcopy(documents), "s3", "NoSuchStatement")


def test_every_planted_policy_defect_finds_its_target(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, _ = suite
    unchanged: list[str] = []
    for name, (_, mutation) in policy_cases.planted_defects().items():
        mutated = copy.deepcopy(documents)
        try:
            mutation(mutated)
        except LookupError as error:
            unchanged.append(f"{name}: {error}")
            continue
        if mutated == documents:
            unchanged.append(name)
    check(not unchanged, f"plants that change nothing, so their target text is not in the policy: {unchanged}")


def test_a_plant_that_changes_nothing_fails_the_run_as_target_not_found(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, cases = suite
    operations = policy_cases.approved_requests()
    with pytest.raises(LookupError, match="target not found"):
        run_policy_e2e.run_planted_defect(documents, cases, operations, "a plant without a target", LOGGING_PREFIX, lambda copied: None)


def test_a_plant_that_drops_an_absent_statement_names_the_defect_and_the_statement(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, cases = suite
    operations = policy_cases.approved_requests()
    with pytest.raises(LookupError) as raised:
        run_policy_e2e.run_planted_defect(
            documents,
            cases,
            operations,
            "the old logging statement is removed",
            LOGGING_PREFIX,
            lambda copied: policy_cases.drop(copied, "s3", "SetAccessLoggingOnApprovedBucket"),
        )
    message = str(raised.value)
    check("the old logging statement is removed" in message and "SetAccessLoggingOnApprovedBucket" in message and "target not found" in message, message)


def test_a_planted_defect_that_is_caught_reports_its_intended_cases(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, cases = suite
    operations = policy_cases.approved_requests()
    row = run_policy_e2e.run_planted_defect(
        documents, cases, operations, "the logging grant is removed", LOGGING_PREFIX, lambda copied: policy_cases.drop(copied, "s3", GRANTING_SID)
    )
    check(row["caught"] and row["intended_failing_cases"] and row["defect"] == "the logging grant is removed", str(row))


ABSENT_POLICY_HELPERS = [
    lambda documents: policy_cases.by_sid(documents, "s3", GRANTING_SID),
    lambda documents: policy_cases.statements(documents, "s3"),
    lambda documents: policy_cases.drop(documents, "s3", GRANTING_SID),
    lambda documents: policy_cases.add_action(documents, "s3", GRANTING_SID, "s3:GetObject"),
    lambda documents: policy_cases.owner_statement(documents, "snapshots", GRANTING_SID),
    lambda documents: policy_cases.drop_owner(documents, "snapshots", GRANTING_SID),
]


@pytest.mark.parametrize("helper", ABSENT_POLICY_HELPERS, ids=["by_sid", "statements", "drop", "add_action", "owner_statement", "drop_owner"])
def test_a_policy_document_that_is_absent_fails_as_target_not_found(helper: Any) -> None:
    with pytest.raises(policy_cases.TargetNotFound, match="target not found"):
        helper({})


def test_every_planted_defect_whose_policy_is_absent_fails_as_target_not_found_and_never_as_a_missing_key() -> None:
    wrong: list[str] = []
    for name, (prefix, mutation) in policy_cases.planted_defects().items():
        try:
            run_policy_e2e.run_planted_defect({}, [], {}, name, prefix, mutation)
        except policy_cases.TargetNotFound:
            continue
        except LookupError as error:
            wrong.append(f"{name}: {type(error).__name__}: {error}")
        else:
            wrong.append(f"{name}: no error")
    check(not wrong, f"{len(wrong)} plants do not fail as target not found when their policy is absent: {wrong[:3]}")
