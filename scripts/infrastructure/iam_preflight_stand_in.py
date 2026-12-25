"""A stand-in ``aws`` for the preflight E2E: it answers ``sts get-caller-identity``, ``iam simulate-principal-policy`` and ``ecs describe-task-definition``.

The environment selects the behavior: ``IAM_PREFLIGHT_INFRA`` is the IAM stack folder to render, ``IAM_PREFLIGHT_MODE`` is ``ok``, ``denied``, ``hang``,
``hang_describe``, ``slow_setup``, ``garbage``, ``no_key``, ``other_user``, ``forged_error_code`` or the JSON text of the edits of ``planted_answer`` and
``IAM_PREFLIGHT_LOG`` receives one JSON line per call. The decision is the offline evaluator's, so it models the policy files and not IAM itself. The form of an
answer is that of real answers of the service (``right_answer``). The file ``live.json`` beside the log is the live state that
a case writes: the policy documents and the permissions boundary of each role by name, and the registered task definitions by family. A role's use of the data
key, its job launches and its role passes (``LIVE_ACTIONS``) are decided by that state alone, and every other request by the rendered policy files.
``no_key`` and ``slow_setup`` are modes of the stand-in ``terraform`` of the E2E, and ``slow_setup`` also delays the identity answer.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any

from scripts.infrastructure.iam_preflight_policies import OFFLINE_VALUES, TableError, expand, infra_names, load_table, role_documents
from scripts.infrastructure.policy_evaluator import Request, decide, decide_bounded, statement_matches

ACCOUNT = OFFLINE_VALUES["AWS_ACCOUNT_ID"]
PROFILE = f"{OFFLINE_VALUES['PROJECT_NAME']}_{OFFLINE_VALUES['ENVIRONMENT']}"
# The live check validates the profile as the project name, an underscore and the environment, so the stand-in's user is that name; the offline
# values hold a made-up profile name.
LIVE_VALUES = {**OFFLINE_VALUES, "AWS_PROFILE": PROFILE}
SLOW_SECONDS = 10  # the time that each setup answer takes in the mode slow_setup
LIVE_ACTIONS = {"kms:Decrypt", "kms:GenerateDataKey", "ecs:RunTask", "iam:PassRole"}
DECISIONS = {"allow": "allowed", "deny": "explicitDeny", "implicit_deny": "implicitDeny"}
STATEMENT = {
    "SourcePolicyId": "example_policy",
    "SourcePolicyType": "IAM Policy",
    "StartPosition": {"Line": 1, "Column": 38},
    "EndPosition": {"Line": 1, "Column": 357},
}


def options(arguments: list[str]) -> dict[str, str]:
    found: dict[str, str] = {}
    for index, token in enumerate(arguments[2:], start=2):
        if token.startswith("--") and index + 1 < len(arguments) and not arguments[index + 1].startswith("--"):
            found[token] = arguments[index + 1]
    return found


def fail(code: str, operation: str) -> int:
    sys.stderr.write(f"\nAn error occurred ({code}) when calling the {operation} operation: stand-in\n")
    return 254


def live_state() -> dict[str, dict[str, Any]]:
    """The live state of the case: ``policies`` and ``boundaries`` by role name and ``definitions`` by family name."""
    return json.loads(Path(os.environ["IAM_PREFLIGHT_LOG"]).with_name("live.json").read_text(encoding="utf-8"))


def missing_keys(documents: list[dict[str, Any]], request: Request) -> list[str]:
    """The condition keys that an Allow statement for the action and the resource of the request needs and the request lacks."""
    given = {key.lower() for key in request.context}
    statements = [statement for document in documents for statement in document["Statement"] if statement["Effect"] == "Allow"]
    reached = [item for item in statements if statement_matches({key: value for key, value in item.items() if key != "Condition"}, request)]
    return sorted({key for item in reached for block in item.get("Condition", {}).values() for key in block if key.lower() not in given})


def rendered_documents(kind: str, name: str) -> list[dict[str, Any]] | None:
    """The documents that the policy files give a role or user of the table, or None when the table has no such principal."""
    infra = Path(os.environ["IAM_PREFLIGHT_INFRA"])
    names = infra_names(infra)
    values = {**names, **LIVE_VALUES}
    roles = load_table()["roles"].values()
    role = next((item for item in roles if item.get("kind", "role") == kind and expand(item["name"], values) == name), None)
    return None if role is None else role_documents(role, infra, LIVE_VALUES, names)


def simulate(given: dict[str, str]) -> dict[str, Any] | None:
    """The evaluator's answer for one request, or None when its principal is no whole ARN of the account or does not exist."""
    start, prefix, principal = given["--policy-source-arn"].partition(f"arn:aws:iam::{ACCOUNT}:")
    if start or not prefix:
        return None
    kind, name = principal.split("/", 1)
    context = {entry["ContextKeyName"]: tuple(entry["ContextKeyValues"]) for entry in json.loads(given["--context-entries"])}
    request = Request(given["--action-names"], given["--resource-arns"], context)
    boundary: list[dict[str, Any]] | None = None
    if kind == "role" and request.action in LIVE_ACTIONS:
        state = live_state()
        documents, boundary = state["policies"].get(name), state["boundaries"].get(name)
    else:
        documents = rendered_documents(kind, name)
    if documents is None:
        return None
    decision = decide(documents, request) if boundary is None else decide_bounded(documents, boundary, request)
    answer = right_answer(
        request,
        DECISIONS[decision.effect],
        [] if decision.allowed else missing_keys(documents, request),
        boundary is None or decide(boundary, request).allowed,
    )
    mode = os.environ["IAM_PREFLIGHT_MODE"]
    if mode.startswith("{"):
        planted_answer(json.loads(mode), answer)
    return answer


def right_answer(request: Request, decision: str, missing: list[str], bounded: bool) -> dict[str, Any]:
    """One decision in the form that the service gives. A request that names its resource has a result of the resource, which leaves out an empty list, and an
    empty map of details. A request for ``*`` has neither."""
    lists = {"MatchedStatements": [] if decision == "implicitDeny" else [STATEMENT], "MissingContextValues": missing}
    boundary = {"PermissionsBoundaryDecisionDetail": {"AllowedByPermissionsBoundary": bounded}}
    result: dict[str, Any] = {"EvalActionName": request.action, "EvalResourceName": request.resource, "EvalDecision": decision, **lists, **boundary}
    if request.resource != "*":
        filled = {name: value for name, value in lists.items() if value}
        specific = {"EvalResourceName": request.resource, "EvalResourceDecision": decision, **filled, **boundary}
        result.update(EvalDecisionDetails={}, ResourceSpecificResults=[specific])
    return {"EvaluationResults": [result]}


def planted_answer(edits: dict[str, dict[str, Any]], answer: dict[str, Any]) -> None:
    """Set these fields of the ``result`` and of the result of the ``resource``, and leave every other field as the policies decide it. A field of null is
    left out. ``top`` is the name on top by action, and ``copies`` is the number of times that a list of results holds its one result."""
    result = answer["EvaluationResults"][0]
    result["EvalResourceName"] = edits.get("top", {}).get(result["EvalActionName"], result["EvalResourceName"])
    for part, target in {"result": result, "resource": result.get("ResourceSpecificResults", [{}])[0]}.items():
        target.update(edits.get(part, {}))
        for name in [name for name, value in target.items() if value is None]:
            del target[name]
    for name, number in edits.get("copies", {}).items():
        holder = answer if name in answer else result
        holder[name] = holder[name] * number


def describe(given: dict[str, str], mode: str) -> int:
    """The registered definition of one family from the live state, or the error that ECS gives for a family without one. A text is the code of an error."""
    if mode == "hang_describe":
        time.sleep(60)
    answer = live_state()["definitions"].get(given["--task-definition"])
    if answer is None or isinstance(answer, str):
        return fail(answer or "ClientException", "DescribeTaskDefinition")
    sys.stdout.write(json.dumps(answer))
    return 0


def main(arguments: list[str]) -> int:
    mode = os.environ["IAM_PREFLIGHT_MODE"]
    service, operation = arguments[0], arguments[1]
    given = options(arguments)
    with open(os.environ["IAM_PREFLIGHT_LOG"], "a", encoding="utf-8") as log:
        log.write(json.dumps({"service": service, "operation": operation, "profile": given.get("--profile")}) + "\n")
    if given.get("--profile") != PROFILE:
        sys.stderr.write(f"\nThe config profile ({given.get('--profile')}) could not be found\n")
        return 255
    if (service, operation) == ("sts", "get-caller-identity"):
        if mode == "slow_setup":
            time.sleep(SLOW_SECONDS)
        user = "someone_else" if mode == "other_user" else PROFILE
        sys.stdout.write(json.dumps({"Account": ACCOUNT, "Arn": f"arn:aws:iam::{ACCOUNT}:user/{user}", "UserId": "AIDAEXAMPLE"}))
        return 0
    if (service, operation) == ("ecs", "describe-task-definition"):
        return describe(given, mode)
    if (service, operation) != ("iam", "simulate-principal-policy"):
        return fail("UnsupportedOperation", operation)
    if mode == "denied":
        return fail("AccessDenied", "SimulatePrincipalPolicy")
    if mode == "forged_error_code":
        return fail(ACCOUNT, "SimulatePrincipalPolicy")
    if mode == "hang":
        time.sleep(60)
    if mode == "garbage":
        sys.stdout.write("not json")
        return 0
    try:
        answer = simulate(given)
    except TableError:
        return fail("InternalFailure", operation)
    if answer is None:
        return fail("NoSuchEntity", "SimulatePrincipalPolicy")
    sys.stdout.write(json.dumps(answer))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
