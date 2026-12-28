"""The one EC2 policy against the two it replaced: it differs only on pinned pairs that AWS never evaluates and on the two grants added after the merge.

The merged policy puts a wildcard resource type in its create, tag and change statements to fit the managed policy limit. Every request that it allows and the
old ec2 and ec2network policies refused must be a pair of action and resource type that the AWS Service Authorization Reference does not list for the action
(``tests/fixtures/ec2_merge_not_listed_pairs.json``), or a CreateTags request on a network type whose creating action creates another type. Two grants came
after the merge: the tags at a launch and a volume from a snapshot with the project tag. The seven requests of six pairs that the reference does list stay
refused. A new widening on any other pair fails.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Iterator
from typing import Any

import pytest

from scripts.infrastructure import policy_cases, policy_evaluator, run_policy_e2e
from scripts.infrastructure.policy_evaluator import Request, decide, merged_context
from tests.support import check

PINNED = json.loads(run_policy_e2e.EC2_NOT_LISTED.read_text(encoding="utf-8"))
TAGGED = {"aws:RequestTag/Project": (policy_cases.P,), "aws:TagKeys": ("Project",)}
# The six pairs that the reference lists for their action and that the wildcard would have widened (ec2_F_reference_check.md).
CLOSED = (
    ("ec2:CreateTags", "elastic-ip", {**TAGGED, "ec2:CreateAction": ("CreateVpc",)}),
    ("ec2:CreateTags", "instance", {**TAGGED, "ec2:CreateAction": ("CreateVpc",)}),
    ("ec2:CreateTags", "snapshot", {**TAGGED, "ec2:CreateAction": ("CreateVpc",)}),
    ("ec2:CreateTags", "volume", {**TAGGED, "ec2:CreateAction": ("CreateVpc",)}),
    ("ec2:CreateVolume", "snapshot", dict(TAGGED)),
    ("ec2:CreateVolume", "snapshot", {**TAGGED, "ec2:CreateAction": ("CreateVolume",)}),
    ("ec2:ModifyNetworkInterfaceAttribute", "instance", {"aws:ResourceTag/Project": (policy_cases.P,)}),
)


@pytest.fixture(scope="module")
def suite() -> Iterator[tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]]:
    operations = policy_cases.approved_requests()
    documents = run_policy_e2e.load_all()
    yield documents, [*policy_cases.all_cases(operations), *policy_cases.coverage_cases(documents)]


def test_the_pinned_list_is_the_reference_checked_set() -> None:
    pairs = [tuple(pair) for pair in PINNED["pairs"]]
    check(len(pairs) == len(set(pairs)) == 202, f"the pinned list holds the 202 pairs that the lead's check found not listed: {len(pairs)}")
    check(all(kind in run_policy_e2e.EC2_TYPES for _, kind in pairs), "every pinned pair names a real EC2 resource type")
    check(not set(pairs) & {(action, kind) for action, kind, _ in CLOSED}, "no pinned pair is one of the six pairs that the reference lists")


def test_the_merged_ec2_policy_differs_from_the_old_pair_only_on_the_pinned_pairs(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, cases = suite
    problems = run_policy_e2e.check_ec2_merge_differences(documents, cases)
    check(not problems, f"differences outside the pinned list: {problems[:5]}")
    differing = run_policy_e2e.ec2_merge_differences(documents, cases)
    check(differing, "the merge widens some pinned pair, so the comparison is not empty")


def test_the_six_listed_pairs_stay_refused_as_they_were(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, _ = suite
    old = run_policy_e2e.ec2_merge_baseline_documents(documents)
    held_new, held_old = policy_cases.principals(documents)["user"], policy_cases.principals(old)["user"]
    for action, kind, context in CLOSED:
        request = Request(action, policy_cases.arn("ec2", f"{kind}/x"), merged_context(context, {"aws:username": (policy_cases.USER,)}))
        check(not decide(held_old, request).allowed, f"{action} on {kind} was refused before the merge")
        check(not decide(held_new, request).allowed, f"{action} on {kind} stays refused")


def test_the_launch_tags_and_the_project_snapshot_are_the_only_additions_after_the_merge(
    suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]],
) -> None:
    documents, _ = suite
    held = policy_cases.principals(documents)["user"]
    launch = {**TAGGED, "ec2:CreateAction": ("RunInstances",)}
    allowed = {kind for kind in run_policy_e2e.EC2_TYPES if decide(held, Request("ec2:CreateTags", policy_cases.arn("ec2", f"{kind}/x"), launch)).allowed}
    check(allowed == {"instance", "network-interface", "volume"}, f"tags at a launch reach exactly what the launch template tags: {sorted(allowed)}")
    old = policy_cases.principals(run_policy_e2e.ec2_merge_baseline_documents(documents))["user"]
    actions = {action for action in policy_evaluator.allowed_actions(held) if action.startswith("ec2:")}
    requests = [Request(action, policy_cases.SNAPSHOT, {"aws:ResourceTag/Project": (policy_cases.P,)}) for action in sorted(actions)]
    added = [request.action for request in requests if decide(held, request).allowed and not decide(old, request).allowed]
    check(added == ["ec2:CreateVolume"], f"a project snapshot gains exactly the creation of a volume: {added}")


@pytest.mark.parametrize(
    "plant",
    [
        "drop the denial of the instance and snapshot pairs",
        "drop the denial of network tags on volumes and addresses",
        "add RunInstances to the change statement",
        "add DeleteSnapshot to the change statement",
        "add a creating action to the create statement",
        "let tags at a launch reach every resource type",
        "drop the denial of other snapshots",
        "add DeleteSnapshot to the snapshot statement",
    ],
)
def test_a_new_widening_fails_the_comparison(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]], plant: str) -> None:
    documents, cases = suite
    changed = copy.deepcopy(documents)
    if plant.startswith("drop the denial of the instance"):
        policy_cases.drop(changed, "ec2", "DenyInstances")
    elif plant.startswith("drop the denial of network tags"):
        policy_cases.drop(changed, "ec2", "DenyNetTags")
    elif plant.startswith("drop the denial of other snapshots"):
        policy_cases.drop(changed, "ec2", "DenySnapshots")
    elif plant.endswith("to the snapshot statement"):
        policy_cases.add_action(changed, "ec2", "FromSnapshot", "ec2:DeleteSnapshot")
    elif "RunInstances" in plant:
        statement = policy_cases.by_sid(changed, "ec2", "Change")
        statement["Action"] = [*statement["Action"], "ec2:RunInstances"]
    elif "DeleteSnapshot" in plant:
        statement = policy_cases.by_sid(changed, "ec2", "Change")
        statement["Action"] = [*statement["Action"], "ec2:DeleteSnapshot"]
    elif "launch" in plant:
        policy_cases.drop(changed, "ec2", "DenyLaunchTags")
    else:
        statement = policy_cases.by_sid(changed, "ec2", "CreateAndTag")
        statement["Action"] = [*statement["Action"], "ec2:CreateKeyPair"]
    problems = run_policy_e2e.check_ec2_merge_differences(changed, cases)
    check(problems, f"{plant}: the comparison finds the new widening")
