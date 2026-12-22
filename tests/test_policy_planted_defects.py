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
GRANTING_SID = policy_cases.DATA_BUCKET_VERSIONING_LOGGING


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


DOCUMENT = f"arn:aws:ssm:{policy_cases.R}:{policy_cases.A}:document/{policy_cases.P}_airflow_forward_{policy_cases.E}"
DOCUMENTS = f"arn:aws:ssm:{policy_cases.R}:{policy_cases.A}:document"
CALLER = {"ArnEquals": {"aws:PrincipalArn": f"arn:aws:iam::{policy_cases.A}:user/{policy_cases.USER}"}}
WRITES: dict[str, dict[str, Any]] = {
    "a write conditioned on the caller": {"Action": "ssm:UpdateDocument", "Resource": DOCUMENT, "Condition": CALLER},
    "a default version conditioned on a tag": {
        "Action": ["ssm:UpdateDocumentDefaultVersion"],
        "Resource": DOCUMENT,
        "Condition": {"StringEquals": {"aws:ResourceTag/Project": "a_value_no_case_sends"}},
    },
    "a wildcard action on every resource": {"Action": "ssm:Update*", "Resource": "*", "Condition": CALLER},
    "a name pattern that covers the documents": {"Action": "ssm:DeleteDocument", "Resource": f"{DOCUMENTS}/{policy_cases.P}_*", "Condition": CALLER},
    "a pattern that overlaps without covering": {"Action": "ssm:CreateDocument", "Resource": f"{DOCUMENTS}/*_airflow_*", "Condition": CALLER},
    "every action but one": {"NotAction": "ssm:GetDocument", "Resource": f"{DOCUMENTS}/*", "Condition": CALLER},
    "every resource but the parameters": {"Action": "ssm:ModifyDocumentPermission", "NotResource": "arn:aws:ssm:*:*:parameter/*", "Condition": CALLER},
}
NO_WRITES: dict[str, dict[str, Any]] = {
    "a conditional read": {"Action": "ssm:GetDocument", "Resource": DOCUMENT, "Condition": CALLER},
    "a write on the documents of another project": {"Action": "ssm:UpdateDocument", "Resource": f"{DOCUMENTS}/other_project_*"},
    "a write on parameters": {"Action": "ssm:AddTagsToResource", "Resource": f"arn:aws:ssm:{policy_cases.R}:{policy_cases.A}:parameter/*"},
    "a deny": {"Effect": "Deny", "Action": "ssm:UpdateDocument", "Resource": DOCUMENT},
}


def with_statement(documents: dict[str, dict[str, Any]], statement: dict[str, Any]) -> dict[str, dict[str, Any]]:
    changed = copy.deepcopy(documents)
    changed["healthcare_hai_prediction_ssm_policy"]["Statement"].append({"Sid": "Planted", "Effect": "Allow", **statement})
    return changed


def test_the_shipped_policies_allow_no_write_of_a_session_document(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, _ = suite
    check(not run_policy_e2e.check_session_documents(documents), str(run_policy_e2e.check_session_documents(documents)[:3]))


@pytest.mark.parametrize("plant", sorted(WRITES))
def test_an_overlapping_write_allow_is_refused_whatever_its_condition(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]], plant: str) -> None:
    documents, _ = suite
    problems = run_policy_e2e.check_session_documents(with_statement(documents, WRITES[plant]))
    written = [problem for problem in problems if "statement Planted allows ssm:" in problem and "a document the project user starts sessions with" in problem]
    check(written, f"{plant}: the check names the statement and the document it writes: {problems[:3]}")


@pytest.mark.parametrize("plant", sorted(NO_WRITES))
def test_a_statement_that_writes_no_session_document_is_accepted(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]], plant: str) -> None:
    documents, _ = suite
    check(not run_policy_e2e.check_session_documents(with_statement(documents, NO_WRITES[plant])), f"{plant}: nothing to refuse")


WILDCARD_REPRODUCTION = "a session on a wildcard document name, with a write that excludes only a one character name"
SESSIONS: dict[str, list[dict[str, Any]]] = {
    WILDCARD_REPRODUCTION: [
        {"Sid": "Planted", "Action": "ssm:StartSession", "Resource": f"{DOCUMENTS}/{policy_cases.P}_*_forward_{policy_cases.E}"},
        {"Sid": "PlantedWrite", "Action": "ssm:UpdateDocument", "NotResource": f"{DOCUMENTS}/{policy_cases.P}_?_forward_{policy_cases.E}"},
    ],
    "a session on every resource but the parameters": [{"Sid": "Planted", "Action": "ssm:StartSession", "NotResource": "arn:aws:ssm:*:*:parameter/*"}],
    "a session on a one character wildcard": [
        {"Sid": "Planted", "Action": "ssm:StartSession", "Resource": f"{DOCUMENTS}/{policy_cases.P}_airflow_forward_de?"}
    ],
    "a session on a policy variable": [{"Sid": "Planted", "Action": "ssm:StartSession", "Resource": f"{DOCUMENTS}/${{aws:username}}"}],
    "a session on a document that is no forward document": [
        {"Sid": "Planted", "Action": "ssm:StartSession", "Resource": policy_cases.GENERIC_FORWARD_DOCUMENT}
    ],
    "a wildcard action that holds the session on every resource": [{"Sid": "Planted", "Action": "ssm:Start*", "Resource": "*", "Condition": CALLER}],
    "every action but one, which holds the session": [{"Sid": "Planted", "NotAction": "ssm:GetDocument", "Resource": "*", "Condition": CALLER}],
    "a session on the instances of another account": [{"Sid": "Planted", "Action": "ssm:StartSession", "Resource": "arn:aws:ec2:*:*:instance/*"}],
}


def with_session_grants(documents: dict[str, dict[str, Any]], plant: str) -> dict[str, dict[str, Any]]:
    """The shipped policies plus the planted statements. The wildcard reproduction is planted without the shipped document grants, as the reviewer ran it: with
    them, its write statement would be refused for reaching a shipped document and the session grant itself would go unjudged."""
    changed = copy.deepcopy(documents)
    target = changed["healthcare_hai_prediction_ssm_policy"]["Statement"]
    if plant == WILDCARD_REPRODUCTION:
        target[:] = [statement for statement in target if statement["Sid"] != "PortForwardDocumentsOnly"]
    target.extend({"Effect": "Allow", **statement} for statement in SESSIONS[plant])
    return changed


@pytest.mark.parametrize("plant", sorted(SESSIONS))
def test_a_session_grant_that_names_anything_but_known_exact_values_is_refused(
    suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]], plant: str
) -> None:
    documents, _ = suite
    problems = run_policy_e2e.check_session_documents(with_session_grants(documents, plant))
    check(any("statement Planted allows ssm:StartSession" in problem for problem in problems), f"{plant}: the check names the session grant: {problems[:3]}")


ALERT_TOPIC = f"arn:aws:sns:{policy_cases.R}:{policy_cases.A}:{policy_cases.P}_alerts_{policy_cases.E}"


@pytest.mark.parametrize(
    "scope",
    [
        {"Resource": [f"{ALERT_TOPIC[:-1]}?"]},
        {"Resource": [f"{ALERT_TOPIC}${{aws:username}}"]},
        {"NotResource": [ALERT_TOPIC]},
        {"Resource": [ALERT_TOPIC, policy_cases.arn("sns", "another_project_alerts")]},
    ],
    ids=["one character wildcard", "policy variable", "every topic but one", "another exact topic"],
)
def test_the_wildcard_action_is_accepted_only_on_exact_topics(scope: dict[str, Any]) -> None:
    exact = {"Statement": [{"Sid": "Planted", "Effect": "Allow", "Action": ["sns:*"], "Resource": [ALERT_TOPIC, f"{ALERT_TOPIC}:*"]}]}
    check(
        run_policy_e2e.exact_wildcard_grant(exact, policy_cases.ALERT_WILDCARD_ACTION), "sns:* on the exact topic and its subscriptions is the accepted grant"
    )
    planted = {"Statement": [{"Sid": "Planted", "Effect": "Allow", "Action": ["sns:*"], **scope}]}
    check(not run_policy_e2e.exact_wildcard_grant(planted, policy_cases.ALERT_WILDCARD_ACTION), f"sns:* with {scope} is no exact grant")


@pytest.mark.parametrize("resource", ["arn:aws:*", "**", "arn:aws:*:*:*:*"])
def test_a_resource_pattern_that_holds_every_resource_is_held_to_the_every_resource_rule(
    suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]], resource: str
) -> None:
    documents, _ = suite
    changed = with_statement(documents, {"Action": ["ssm:DescribeDocument"], "Resource": resource})
    problems = run_policy_e2e.check_inventory(changed, policy_cases.approved_requests())
    check(any("statement Planted allows ['ssm:DescribeDocument'] on every resource" in problem for problem in problems), f"{resource}: {problems[:3]}")


def test_a_one_character_wildcard_is_sampled_with_a_path(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, _ = suite
    changed = copy.deepcopy(documents)
    policy_cases.drop(changed, "iam", "DenyPathedIdentities")
    changed["healthcare_hai_prediction_iam_policy"]["Statement"].append(
        {
            "Sid": "Planted",
            "Effect": "Allow",
            "Action": ["iam:DeleteInstanceProfile"],
            "Resource": f"arn:aws:iam::{policy_cases.A}:instance-profile/{policy_cases.P}_a?b_{policy_cases.E}",
        }
    )
    problems = run_policy_e2e.check_path_scope(changed)
    check(
        any("Planted lets iam:DeleteInstanceProfile reach" in problem for problem in problems), f"the check samples the one character wildcard: {problems[:3]}"
    )


def test_an_ssm_tag_read_on_ec2_instances_must_be_protected_from_removal(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, _ = suite
    check(policy_cases.tag_policy_problems(documents) == [], "the shipped policies protect every EC2 tag key they read")
    mutated = copy.deepcopy(documents)
    policy_cases.by_sid(mutated, "ssm", "PortForwardToProjectHost")["Condition"]["StringEquals"]["ssm:resourceTag/ExtraTag"] = "value"
    problems = policy_cases.tag_policy_problems(mutated)
    check(any("RemoveOtherTags must protect" in problem and "extratag" in problem for problem in problems), f"an SSM read of ExtraTag is flagged: {problems}")
