"""Hold every secret that a planned IAM policy lets a role read to the list of ``create_project_secrets``.

AWS refuses a read that no Allow names, and a plan holds each resource as one finished text, whatever expression built it. A resource passes only when it is
equal to the ARN of a listed secret, of one of the three plain String parameters or of a version of the pseudonym key.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from scripts import project_names
from scripts.infrastructure import secret_store
from scripts.infrastructure.create_project_secrets import BROUGHT, LISTED, PSEUDONYM
from scripts.infrastructure.policy_evaluator import as_list, glob_match
from scripts.infrastructure.secret_metadata_apply import is_key_version

VARIABLES = Path(__file__).resolve().parents[2] / secret_store.VARIABLES
POLICY_TYPES = ("aws_iam_role_policy", "aws_iam_policy")
READ_ACTIONS = (
    *(f"ssm:{name}" for name in ("GetParameter", "GetParameters", "GetParametersByPath", "GetParameterHistory")),
    *(f"secretsmanager:{name}" for name in ("GetSecretValue", "BatchGetSecretValue")),
)
NEGATED = ("NotAction", "NotResource")
CODE_RUN = "current_code_run"


def readable(stack: Mapping[str, str]) -> set[str]:
    """The ARN of every listed secret and of the three String parameters in the account of ``stack``. A plan test gives some names the folder of its project."""
    place = f"{stack['aws_region']}:{stack['expected_account_id']}"
    folders = (secret_store.PREFIX, f"/{stack['project_name']}/")
    parameters = {folder + name for folder in folders for name in (*LISTED, CODE_RUN) if name != PSEUDONYM}
    parameters |= set(secret_store.launch_hold_names(VARIABLES).values())
    defaults = secret_store.terraform_variables(VARIABLES)
    return {f"arn:aws:ssm:{place}:parameter{name}" for name in parameters} | {
        f"arn:aws:secretsmanager:{place}:secret:{defaults[variable]}-??????" for variable in BROUGHT
    }


def reads_secrets(statement: Mapping[str, Any]) -> bool:
    """Whether the statement allows an action that returns the value of a secret, matched as IAM matches it."""
    allowed = as_list(statement.get("Action", "*"))
    return statement["Effect"] == "Allow" and any(glob_match(pattern, action, ignore_case=True) for pattern in allowed for action in READ_ACTIONS)


def read_problems(plan: Mapping[str, Any], stack: Mapping[str, str]) -> list[str]:
    """Each secret that a planned policy text, on a resource of any type, lets someone read and the list does not hold, and each IAM policy whose reads the
    plan does not name."""
    known, keys = readable(stack), f"arn:aws:ssm:{stack['aws_region']}:{stack['expected_account_id']}:parameter"
    projects = (project_names.DEFAULT_PROJECT, stack["project_name"])
    problems: list[str] = []
    for change in plan.get("resource_changes", []):
        if change.get("mode") != "managed" or "create" not in change["change"]["actions"]:
            continue
        address, text = change["address"], (change["change"].get("after") or {}).get("policy")
        if not isinstance(text, str):
            # AWS fills in the policy that another resource, such as an endpoint, leaves out, and that text gives no role a read.
            if change.get("type") not in POLICY_TYPES:
                continue
            problems.append(f"{address}: policy is not known at plan time, so the plan cannot decide it")
            continue
        unlisted: list[str] = []
        for statement in filter(reads_secrets, as_list(json.loads(text).get("Statement", []))):
            if negated := [element for element in NEGATED if element in statement]:
                unlisted.append(f"what {' and '.join(negated)} leaves open")
            else:
                unlisted += [
                    name
                    for name in as_list(statement["Resource"])
                    if name not in known and not any(is_key_version(name.removeprefix(keys), project) for project in projects)
                ]
        if unlisted:
            problems.append(
                f"{address} reads {', '.join(unlisted)}, which create_project_secrets does not list: add each secret there with the command that makes it, or "
                "correct the grant"
            )
    return problems
