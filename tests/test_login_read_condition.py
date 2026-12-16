"""The condition of ``infra/iam/tests/github_oidc.tftest.hcl`` that decides whether the image push role can read the Docker read token in Secrets Manager.

That condition matches every Action, NotAction, Resource and NotResource pattern of the role policy and the delivery boundary by IAM's wildcard rules, written
as Terraform expressions. The case runs the condition as it is written in the tracked test file, with ``terraform console``, on synthetic role and boundary
documents, and requires the decision of the repository's IAM evaluator (``decide_bounded``) for every one: wildcard, case, punctuation and literal patterns,
in an Allow of the role, an Allow of the boundary and a Deny of either. The documents use example account and folder names; no AWS call is made.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from scripts.infrastructure.policy_evaluator import Request, decide_bounded, glob_match
from scripts.process import run_command
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
TFTEST = ROOT / "infra" / "iam" / "tests" / "github_oidc.tftest.hcl"
ANCHOR = "The read as IAM decides it"
ROLE = 'jsondecode(aws_iam_role_policy.github["image_push"].policy).Statement'
BOUNDARY = 'local.github_boundary_documents["delivery"].Statement'
PREFIX = "arn:aws:secretsmanager:us-west-2:111111111111:secret:"
ARNS = [PREFIX + "dhi_token-AbCdEf"]
ACTION = "secretsmanager:GetSecretValue"
ACTIONS = [
    *(
        "secretsmanager:GetSecretValue",
        "SECRETSMANAGER:getsecretvalue",
        "secretsmanager:GetSecret*",
        "secretsmanager:*",
        "*",
        "secretsmanager:Get?" + "ec" + "retValue",
        "s?cretsmanager:*Value",
        "secretsmanager:GetSecr*lue",
        "secretsmanager:GetSecretValue*",
    ),
    *(
        "secretsmanager:GetSecretValues",
        "secretsmanager:GetSecretVa" + "lu[e]",
        "secretsmanager:GetSecretValue.",
        "secretsmanager:Get." + "ec" + "retValue",
        "secretsmanager:GetSecretValue?",
        "secretsmanager:get(secretvalue)",
        "secretsmanager:getsecretvalue$",
    ),
    *(
        "^secretsmanager:getsecretvalue",
        "secretsmanager:Get+SecretValue",
        "ec2:*",
        "secretsmanager:GetSecretValue|x",
        "secretsmanager:GetSecretValue\\",
        "secretsmanager:Get{1}SecretValue",
        "secretsmanager:GetSecretValue{0,1}",
    ),
]
RESOURCES = [
    *(
        PREFIX + "dhi_*",
        PREFIX + "dhi_token-AbCde?",
        "arn:aws:secretsmanager:*:*:secret:*",
        PREFIX + "DHI_TOKEN-AbCdEf",
        "arn:aws:secretsmanager:us.west.2:111111111111:secret:*",
    ),
    *(PREFIX + "dhi_[a-z]*", PREFIX + "dhi_(token|other)-AbCdEf", "arn:aws:s3:::*", PREFIX + "dhi_token-AbCdEf$", PREFIX + "dhi_.*", PREFIX + "dhi_+"),
]
ALLOW = {"Effect": "Allow", "Action": [ACTION], "Resource": ARNS}


def token_read_condition() -> str:
    """The condition expression of the token read assertion, with its two policy references replaced by the fields of a case."""
    text = TFTEST.read_text(encoding="utf-8")
    block = text[text.index(ANCHOR) :]
    start = block.index("condition = ") + len("condition = ")
    depth = 0
    for index, character in enumerate(block[start:], start):
        depth += character in "([{"
        depth -= character in ")]}"
        if depth == 0 and character in ")]}":
            condition = block[start : index + 1]
            break
    check(condition.count(ROLE) == 2 and condition.count(BOUNDARY) == 2, "the token read condition no longer reads the role policy and the boundary")
    return condition.replace(ROLE, "case.role").replace(BOUNDARY, "case.boundary")


def cases() -> list[dict[str, list[dict[str, Any]]]]:
    """Every pattern in each place the condition matches one: a Deny of the role or the boundary (Action, NotAction, Resource and NotResource), and an Allow
    of the role or the boundary."""
    built: list[dict[str, list[dict[str, Any]]]] = []
    for action in ACTIONS:
        deny = {"Effect": "Deny", "Action": [action], "Resource": [PREFIX + "dhi_token-AbCdEf"]}
        built += [{"role": [ALLOW, deny], "boundary": [ALLOW]}, {"role": [ALLOW], "boundary": [ALLOW, deny]}]
        built += [{"role": [ALLOW, {"Effect": "Deny", "NotAction": [action], "Resource": [PREFIX + "dhi_token-AbCdEf"]}], "boundary": [ALLOW]}]
        allow = {"Effect": "Allow", "Action": [action], "Resource": ARNS}
        built += [{"role": [allow], "boundary": [ALLOW]}, {"role": [ALLOW], "boundary": [allow]}]
    for pattern in RESOURCES:
        built += [{"role": [ALLOW, {"Effect": "Deny", "Action": [ACTION], "Resource": [pattern]}], "boundary": [ALLOW]}]
        built += [{"role": [ALLOW], "boundary": [ALLOW, {"Effect": "Deny", "Action": [ACTION], "NotResource": [pattern]}]}]
        allow = {"Effect": "Allow", "Action": [ACTION], "Resource": [pattern]}
        built += [{"role": [allow], "boundary": [ALLOW]}, {"role": [ALLOW], "boundary": [allow]}]
    return built


def modeled(statement: dict[str, Any]) -> dict[str, Any]:
    """The statement in the elements the evaluator models: for the one action of the read, a NotAction is an Action that names it when no pattern of the
    NotAction matches it, by the evaluator's own wildcard match."""
    if "NotAction" not in statement:
        return statement
    excluded = any(glob_match(pattern, ACTION, ignore_case=True) for pattern in statement["NotAction"])
    return {**{key: value for key, value in statement.items() if key != "NotAction"}, "Action": [] if excluded else [ACTION]}


def document(case: dict[str, list[dict[str, Any]]], layer: str) -> list[dict[str, Any]]:
    return [{"Statement": [modeled(statement) for statement in case[layer]]}]


def test_the_token_read_condition_decides_every_pattern_as_the_iam_evaluator_does(tmp_path: Path) -> None:
    built = cases()
    expected = [all(decide_bounded(document(case, "role"), document(case, "boundary"), Request(ACTION, arn)).allowed for arn in ARNS) for case in built]
    check(any(expected) and not all(expected), "the cases must include reads both allowed and denied")
    (tmp_path / "main.tf").write_text(
        f"locals {{\n  cases = jsondecode({json.dumps(json.dumps(built))})\n  results = [for case in local.cases : {token_read_condition()}]\n}}\n",
        encoding="utf-8",
    )
    result = run_command("terraform", ["console", "-no-color"], cwd=tmp_path, input_text="jsonencode(local.results)\n", timeout=120)
    check(result.returncode == 0, f"terraform console failed: {result.stderr}")
    decided = json.loads(json.loads(result.stdout))
    wrong = [(case, want) for case, want, have in zip(built, expected, decided, strict=True) if want != have]
    check(wrong == [], f"{len(wrong)} of {len(built)} cases differ from the IAM evaluator: {json.dumps(wrong)[:2000]}")
