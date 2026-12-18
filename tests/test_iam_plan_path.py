"""Every AWS call of ``terraform plan`` for the IAM stack is allowed to the project profile, decided from the calls Terraform really makes.

One plan runs per module, with the locked AWS provider against a loopback stand-in. The other cases decide the same recording again with a changed policy or
principal, so they show that the check finds a missing read and that the state keys of the stack stay closed to the CI plan role.
"""

from __future__ import annotations

import copy
from collections.abc import Iterator
from typing import Any

import pytest

from scripts.infrastructure import iam_plan_path, policy_cases, run_policy_e2e
from tests.support import check


@pytest.fixture(scope="module")
def documents() -> Iterator[dict[str, dict[str, Any]]]:
    yield run_policy_e2e.load_all()


def without_action(documents: dict[str, dict[str, Any]], action: str) -> dict[str, dict[str, Any]]:
    changed = copy.deepcopy(documents)
    held = 0
    for document in policy_cases.principals(changed)["user"]:
        for statement in document["Statement"]:
            actions = run_policy_e2e.as_list(statement.get("Action", []))
            if statement["Effect"] == "Allow" and action in actions:
                held += 1
                statement["Action"] = [item for item in actions if item != action]
    check(held > 0, f"target not found: no policy of the project user allows {action}")
    return changed


def test_the_project_profile_is_allowed_every_call_of_an_iam_plan(documents: dict[str, dict[str, Any]]) -> None:
    problems = iam_plan_path.check_iam_plan_path(documents)
    check(not problems, "\n".join(problems))


def test_the_plan_reads_the_backend_the_data_sources_and_the_resources() -> None:
    calls = {(call.service, call.operation) for call in iam_plan_path.recorded_plan().calls}
    wanted = {
        ("s3", "GetObject"),
        ("s3", "PutObject"),
        ("s3", "DeleteObject"),
        ("ssm", "GetParameter"),
        ("ec2", "DescribeInstanceTypeOfferings"),
        ("iam", "GetRole"),
        ("sns", "GetTopicAttributes"),
    }
    check(wanted <= calls, f"the recording lacks {sorted(wanted - calls)}")


@pytest.mark.parametrize(
    "action", ["iam:GetRolePolicy", "ec2:DescribePrefixLists", "glue:GetTags", "budgets:ListTagsForResource", "ssm:DescribeDocumentPermission"]
)
def test_a_read_that_the_policies_lose_is_named(documents: dict[str, dict[str, Any]], action: str) -> None:
    problems = iam_plan_path.check_iam_plan_path(without_action(documents, action))
    check(any(f"not allowed {action} on " in problem for problem in problems), f"{action} is not named: {problems[:5]}")


def test_a_call_without_a_mapping_is_a_problem(documents: dict[str, dict[str, Any]]) -> None:
    recording = iam_plan_path.Recording(calls=[iam_plan_path.Call("lambda", "ListFunctions", {})])
    problems = iam_plan_path.check_recording(recording, policy_cases.principals(documents)["user"], ())
    check(problems == ["IAM plan path: lambda ListFunctions has no mapping to an IAM request"], str(problems))


def test_the_ci_plan_role_is_denied_the_iam_state_and_lock_keys() -> None:
    statements = iam_plan_path.state_statements()
    anything = [{"Statement": [{"Sid": "Anything", "Effect": "Allow", "Action": "s3:*", "Resource": "*"}]}]
    objects = [
        request
        for call in iam_plan_path.recorded_plan().calls
        if call.service == "s3" and call.operation != "ListObjectsV2"
        for request in iam_plan_path.requests_of(call)
    ]
    check(len({request.resource for request in objects}) == 2, "the recording holds the state key and the lock key of the iam stack")
    for request in objects:
        decision = iam_plan_path.decide_as(iam_plan_path.PLAN_ROLE, anything, statements, request)
        check(decision.effect == "deny" and decision.statements == ("DenyIamStateToProjectIdentities",), f"{request.action} on {request.resource}: {decision}")


@pytest.mark.parametrize(
    "key", ["terraform_state/iam/other.tfstate", "terraform_state/iam/workspaces/dev/terraform.tfstate", "terraform_state/iam/terraform.tfstate.backup"]
)
def test_the_project_profile_is_granted_no_other_key_of_the_iam_stack(documents: dict[str, dict[str, Any]], key: str) -> None:
    identity = policy_cases.principals(documents)["user"]
    for action in ("s3:GetObject", "s3:PutObject", "s3:DeleteObject"):
        request = iam_plan_path.Request(action, f"arn:aws:s3:::{policy_cases.B}/{key}", {"aws:RequestedRegion": (policy_cases.R,)})
        decision = iam_plan_path.decide_as(iam_plan_path.USER, identity, iam_plan_path.state_statements(), request)
        check(not decision.allowed, f"{action} on {key}: {decision}")


def test_the_project_profile_cannot_delete_the_iam_state(documents: dict[str, dict[str, Any]]) -> None:
    request = iam_plan_path.Request(
        "s3:DeleteObject", f"arn:aws:s3:::{policy_cases.B}/terraform_state/iam/terraform.tfstate", {"aws:RequestedRegion": (policy_cases.R,)}
    )
    decision = iam_plan_path.decide_as(iam_plan_path.USER, policy_cases.principals(documents)["user"], iam_plan_path.state_statements(), request)
    check(not decision.allowed, str(decision))
