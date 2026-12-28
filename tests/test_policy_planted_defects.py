"""The planted policy defects of the policy E2E: each finds its target in the policy it changes and is caught by its intended case.

The cases run the real planted defects on the real rendered policies. A plant whose target is gone fails as ``target not found``, not as uncaught.
"""

from __future__ import annotations

import copy
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from scripts.infrastructure import policy_cases, run_policy_e2e
from scripts.infrastructure.policy_evaluator import Request, build_request, decide, merged_context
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


Change = Callable[[dict[str, dict[str, Any]]], Any]
SSM, LOGS, EC2, S3 = (f"healthcare_hai_prediction_{service}_policy" for service in ("ssm", "logs", "ec2", "s3"))
OTHERS = {"StringNotEquals": {"aws:username": policy_cases.USER}}
OWN_SESSIONS = list(policy_cases.OWN_SESSION_ACTIONS)
OWNER = policy_cases.SESSION_OWNER


def own_statement(documents: dict[str, dict[str, Any]]) -> dict[str, Any]:
    return policy_cases.by_sid(documents, "ssm", "EndOwnSessions")


def one_more(name: str, **statement: Any) -> Change:
    """Add a statement to the policy ``name``."""
    return lambda documents: documents[name]["Statement"].append({"Sid": "Planted", "Effect": "Deny", "Resource": "*", **statement})


def changed(**elements: Any) -> Change:
    """Change elements of the approved session statement."""
    return lambda documents: own_statement(documents).update(elements)


def new_policy(documents: dict[str, dict[str, Any]]) -> None:
    documents["healthcare_hai_prediction_planted_policy"] = {"Version": "2012-10-17", "Statement": []}
    one_more("healthcare_hai_prediction_planted_policy", Action="ssm:Terminate*", Condition=OTHERS)(documents)


def every_resource_but_one(documents: dict[str, dict[str, Any]]) -> None:
    statement = own_statement(documents)
    statement["NotResource"] = statement.pop("Resource")


def moved(documents: dict[str, dict[str, Any]]) -> None:
    documents[LOGS]["Statement"].append(own_statement(documents))
    policy_cases.drop(documents, "ssm", "EndOwnSessions")


# Each plant with the start of every problem it must give, and a text of the planted record that one of them must hold.
EXTRA, LOST, TWICE = "session statement not approved", "approved session statement held 0 times", "approved session statement held 2 times"
SESSION_PLANTS: dict[str, tuple[Change, list[str], str]] = {
    "a conditional deny in the logs policy": (one_more(LOGS, Action="ssm:Terminate*", Condition=OTHERS), [EXTRA], LOGS),
    "an allow of every session action in the ec2 policy": (one_more(EC2, Effect="Allow", Action="ssm:*Session"), [EXTRA], EC2),
    "a deny with a question mark": (one_more(LOGS, Action="ssm:Resume?ession"), [EXTRA], LOGS),
    "a deny in another case": (one_more(EC2, Action=["s3:GetObject", "SSMMESSAGES:opendatachannel"]), [EXTRA], EC2),
    "a new user policy": (new_policy, [EXTRA], "planted_policy"),
    "an allow of every action but some": (one_more(S3, Effect="Allow", NotAction="s3:*"), [EXTRA], S3),
    "a deny of every action but the three": (one_more(S3, NotAction=OWN_SESSIONS), [EXTRA], S3),
    "a deny on every resource but some": (
        lambda documents: documents[LOGS]["Statement"].append({"Sid": "Planted", "Effect": "Deny", "Action": "ssmmessages:*", "NotResource": "arn:aws:s3:::*"}),
        [EXTRA],
        LOGS,
    ),
    "every resource but the own sessions": (every_resource_but_one, [EXTRA, LOST], "NotResource"),
    "moved to the logs policy": (moved, [EXTRA, LOST], LOGS),
    "held twice": (lambda documents: documents[SSM]["Statement"].append(copy.deepcopy(own_statement(documents))), [TWICE], "EndOwnSessions"),
    "a second and wider statement": (one_more(SSM, Effect="Allow", Action=OWN_SESSIONS), [EXTRA], "Planted"),
    "removed": (lambda documents: policy_cases.drop(documents, "ssm", "EndOwnSessions"), [LOST], "EndOwnSessions"),
    "the old policy version": (lambda documents: documents[SSM].update(Version="2008-10-17"), [EXTRA, LOST], "2008-10-17"),
    "renamed": (changed(Sid="Planted"), [EXTRA, LOST], "Planted"),
    "an empty condition": (changed(Condition={}), [EXTRA, LOST], '"Condition": {}'),
    "no condition": (lambda documents: own_statement(documents).pop("Condition"), [EXTRA, LOST], "EndOwnSessions"),
    "a fixed user name": (changed(Resource=policy_cases.arn("ssm", f"session/{policy_cases.USER}-*")), [EXTRA, LOST], policy_cases.USER),
    "every session": (changed(Resource=policy_cases.arn("ssm", "session/*")), [EXTRA, LOST], "session/*"),
    "no data channel": (changed(Action=OWN_SESSIONS[:2]), [EXTRA, LOST], "EndOwnSessions"),
    "one more action": (changed(Action=[*OWN_SESSIONS, "ssmmessages:OpenControlChannel"]), [EXTRA, LOST], "OpenControlChannel"),
    "one caller only": (
        changed(Condition={"StringEquals": {OWNER: "${aws:userid}", "aws:username": policy_cases.USER}}),
        [EXTRA, LOST],
        f'"aws:username": "{policy_cases.USER}"',
    ),
    "a deny": (changed(Effect="Deny"), [EXTRA, LOST], '"Deny"'),
    "the owner key in another case": (changed(Condition={"StringEquals": {OWNER.lower(): "${aws:userid}"}}), [EXTRA, LOST], OWNER.lower()),
}


def test_the_shipped_session_statement_is_the_approved_one(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, _ = suite
    check(not (problems := run_policy_e2e.check_own_session_statements(documents)), f"the shipped policies differ from the approved list: {problems}")


@pytest.mark.parametrize("name", SESSION_PLANTS)
def test_every_other_statement_about_own_sessions_is_reported(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]], name: str) -> None:
    documents, _ = suite
    mutation, expected, planted = SESSION_PLANTS[name]
    mutated = copy.deepcopy(documents)
    mutation(mutated)
    problems = run_policy_e2e.check_own_session_statements(mutated)
    check([problem.split(":", 1)[0] for problem in problems] == expected, f"{expected} expected: {problems}")
    check(any(planted in problem for problem in problems), f"the problems do not name {planted}: {problems}")


def test_the_comparison_with_the_old_policies_leaves_own_sessions_to_the_approved_list(
    suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]],
) -> None:
    documents, cases = suite
    probes = run_policy_e2e.ssm_probes(documents, run_policy_e2e.ssm_baseline_documents(documents), cases)
    actions = {case.request.action for case in probes}
    check(not actions & set(OWN_SESSIONS), f"probes on own sessions: {sorted(actions & set(OWN_SESSIONS))}")
    check({"ssm:StartSession", "ssm:PutParameter", "ssm:GetDocument"} <= actions, f"the other probes stay: {sorted(actions)}")


@pytest.mark.parametrize("key", ["aws:userid", "AWS:USERID"])
def test_a_generated_request_sends_the_given_value_in_any_spelling_of_its_key(key: str) -> None:
    statement = {"Action": list(policy_cases.OWN_SESSION_ACTIONS), "Resource": "*"}
    sent = [item.sent("aws:userid") for item in policy_cases.coverage_requests(statement, {key: (policy_cases.USER_ID,)})]
    check(sent == [(policy_cases.USER_ID,)] * len(policy_cases.OWN_SESSION_ACTIONS), f"the given user ID must be sent: {sent}")


def test_a_request_holds_each_condition_key_once_without_regard_to_case() -> None:
    owner, mine, other = policy_cases.SESSION_OWNER, (policy_cases.USER_ID,), ("AIDAEXAMPLEEXAMPLE02",)
    for first, second in (({owner: mine}, {owner.lower(): other}), ({owner.lower(): other}, {owner: mine})):
        with pytest.raises(ValueError, match="gives one condition key two values"):
            Request("ssm:TerminateSession", policy_cases.SESSION, {**first, **second})
    request = Request("ssm:TerminateSession", policy_cases.SESSION, {owner: mine})
    check(request.sent(owner.upper()) == mine and request.sent("aws:userid") == (), f"a key must match in any case: {request.context}")
    twice = Request("ssm:TerminateSession", policy_cases.SESSION, {owner: mine, owner.lower(): mine})
    check(twice == request, f"two spellings with one value are one key: {twice.context}")
    replaced = merged_context(request.context, {owner.upper(): other})
    for region in ("aws:RequestedRegion", "AWS:REQUESTEDREGION"):
        built = build_request("ecs:RunTask", "*", region="eu-west-1", tags=policy_cases.TAG, extra={region: "us-east-1", "AWS:TAGKEYS": ("Other",)})
        check(built.sent("aws:RequestedRegion") == ("us-east-1",) and built.sent("aws:TagKeys") == ("Other",), f"{region} must replace: {built.context}")
    check(Request(request.action, request.resource, replaced).sent(owner) == other, f"the later value must replace the earlier one: {replaced}")


@pytest.mark.parametrize("change", [str, str.lower, str.upper], ids=["as_written", "lower_case", "upper_case"])
def test_the_scope_cases_read_the_condition_keys_in_any_case(change: Callable[[str], str]) -> None:
    sent = {change("aws:RequestedRegion"): (policy_cases.R,), change("aws:username"): (policy_cases.USER,), change("ec2:Example"): (policy_cases.P,)}
    listing = list(policy_cases.scope_cases({"read": [Request("ec2:DescribeInstances", "*", sent)]}))
    check([case.allowed for case in listing] == [True, False], f"the case of another region is missing: {[case.label for case in listing]}")
    check(listing[1].request.sent("aws:RequestedRegion") == ("us-east-1",), f"the other region must be sent: {listing[1].request.context}")
    aimed = list(policy_cases.scope_cases({"read": [Request("logs:GetLogEvents", policy_cases.LOG_GROUP, sent)]}))
    region = next(case.request for case in aimed if " in another region" in case.label)
    project = next(case.request for case in aimed if " in another project" in case.label)
    check(region.sent("aws:RequestedRegion") == ("us-east-1",), f"the other region must be sent: {region.context}")
    check(
        project.sent("aws:username") == (policy_cases.USER,) and project.sent("ec2:Example") == ("other_project",),
        f"only the user name stays: {project.context}",
    )


def test_a_generated_request_of_the_project_user_reaches_its_session_grant(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, _ = suite
    statement = policy_cases.by_sid(documents, "ssm", "EndOwnSessions")
    requests = list(policy_cases.coverage_requests(statement, policy_cases.USER_CONTEXT))
    refused = [item.action for item in requests if not decide([{"Version": "2012-10-17", "Statement": [statement]}], item).allowed]
    check(sorted(item.action for item in requests) == sorted(policy_cases.OWN_SESSION_ACTIONS), f"one request per action expected: {requests}")
    check(not refused, f"the generated requests do not reach the grant: {refused}")


def test_the_ssm_policy_decides_as_the_old_ones_did_but_for_the_accepted_changes(suite: tuple[dict[str, dict[str, Any]], list[policy_cases.Case]]) -> None:
    documents, cases = suite
    check(not (problems := run_policy_e2e.check_same_decisions_as_ssm_baseline(documents, cases)), f"other differences: {problems[:5]}")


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
    check(any("RemoveTags must protect" in problem and "extratag" in problem for problem in problems), f"an SSM read of ExtraTag is flagged: {problems}")
