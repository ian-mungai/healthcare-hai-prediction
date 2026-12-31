"""Check, before an attended AWS step, that each project role and the project user hold the grants the project needs: one read-only simulation per row.

Run from the repository root: ``.venv/bin/python -m scripts.infrastructure.iam_preflight``. The profile, region and account come from ``.env`` through
``load_configuration`` and the calls go through the project's ``AwsCli`` wrapper under the project profile. For each row of
``config/aws/iam_preflight_checks.json`` the command calls ``iam simulate-principal-policy`` for the role, the action, the resource and the condition keys of
the row, and prints one line, ``PASS`` or ``FAIL``. A ``PASS`` is a positive proof (``decide``): the one answer is about the action and the resource of the row,
each decision in it is ``allowed``, each boundary and organization flag is true and no condition key is missing. Everything else fails, also a denied simulation
call, a missing role, a call that outlives its deadline and a resource type without a published ARN form (``ARN_FORMS``). The exit status is 0 when every row
passes, 1 when one fails and 2 when the setup is wrong (no configuration, a wrong identity, no data key output or a table that does not parse). ``--scope
silver`` runs only the rows of the first Silver run: the image pull and parameter reads of the execution role, the calls of the Silver writer task and the
RunTask, PassRole, describe and log calls of the project user. ``--scope features`` does the same for the first features run. Each denied call is a ``FAIL``
line with its role, action and resource.

Two groups of rows are generated, and the simulation alone judges what is granted:

- The data key rows (``key_rows``): ``kms:Decrypt`` for each role that reads the data bucket and also ``kms:GenerateDataKey`` for each role that writes there.
  The needs are those of the key role table (``infra/kms_key_roles.json``) and those of the table rows together. The key ARN is the storage stack's output
  ``data_key_arn``, read with ``terraform output``. A scope has the key rows of its own roles.
- The job launches of the Airflow launch role, in the whole table only (``launch_outcomes``): the host definition of each family of the launcher's tables is
  read with ``ecs describe-task-definition``. Its revision gives one ``ecs:RunTask`` row, and the roles that the definitions name give one ``iam:PassRole`` row
  each. A definition that cannot be read, that is not the active one of its family or that does not name its two roles is a ``FAIL`` line of its family.

The simulation judges the policies and the permissions boundary of the role and not the key policy. ``write_line`` writes every line: no part of it holds a
number of 12 or more digits, whatever an answer, a file or a setting holds. Only the resource of a row may hold an ARN, which has a placeholder of the table.
A PassRole line that lost a number names the first definition field that holds the role, for example ``example_[number]#gold.taskRoleArn``.
Accepted limit: the check cannot see what the AWS CLI removes from an answer (a null in a map or a list, a continuation mark, a decision in the wrong place)
and it ignores a field that the service adds later. Review this limit when the AWS CLI is upgraded or when IAM leaves the query protocol.
The project profile needs ``iam:SimulatePrincipalPolicy`` on the roles and on its own user, which the IAM policy files grant after the owner applies them.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TextIO

from orchestration.ecs_adapter import FamilyNames
from orchestration.ecs_launch import LaunchRefused
from orchestration.ecs_preflight import load_tables
from scripts.acquisition.s3_store import AwsCli, StorageError
from scripts.command_flags import Once
from scripts.infrastructure import data_key_policy
from scripts.infrastructure.iam_preflight_policies import (
    ARN_NAME,
    SAMPLE_USER_ID,
    SCOPES,
    TABLE,
    TableError,
    expand,
    infra_names,
    load_table,
    principal_arn,
    published_form,
    scoped_checks,
)
from scripts.infrastructure.render_project_config import REPO_ROOT, ConfigurationError, load_configuration, project_data_key
from scripts.process import TimeoutExpired, run_command

CALL_SECONDS = 30
KEY_SECONDS = 120  # the read of the storage stack output starts Terraform, which takes longer than one call
TOTAL_SECONDS = 900
NOT_UNDERSTOOD = "the answer was not understood"
DENIED = (
    "the simulation call was denied: the project profile lacks iam:SimulatePrincipalPolicy on this principal. The owner applies the IAM policy update first"
)
CODE_MESSAGES = {
    "AccessDenied": DENIED,
    "AccessDeniedException": DENIED,
    "NoSuchEntity": "the role does not exist yet; the owner applies the stack that creates it",
    "request_unconfirmed": "no answer before the call deadline",
    "deadline_passed": "not run: the total deadline passed",
    "invalid_response": NOT_UNDERSTOOD,
}
# The form of a condition key, with the tag key or context key that some of them name. A name with an ARN or an account ID in it has another form.
CONDITION_KEY = re.compile(r"(?!.*(?:arn:|[0-9]{12}))[a-z][a-z0-9-]*:[A-Za-z][A-Za-z0-9-]*(?:[/:][A-Za-z0-9_.:/=+@-]{1,128})?")
OTHER_NAME = "a name that is not a condition key"
ERROR_CODE = re.compile(r"[A-Za-z_]{1,64}")
ACCOUNT_NUMBER = re.compile(r"[0-9]{12,}")
ARN = re.compile(r"(?i)arn:\S*")
DEPLOYED_ARN = re.compile(r"(?i)arn:(?!\S*\$\{)\S*")  # the ARNs of the table hold placeholders
NO_FORM = "the preflight has no published ARN form for this resource type"
DECISIONS = ("allowed", "implicitDeny", "explicitDeny")  # the values of PolicyEvaluationDecisionType in the IAM API
LAST_REVISION = 2**31 - 1  # the revision of a task definition is an Integer in the ECS API
DATA_KEY = "${DATA_KEY_ARN}"
# The key actions of each use of the data bucket, and the object actions that show a use.
KEY_ACTIONS = {"read": ("kms:Decrypt",), "write": ("kms:Decrypt", "kms:GenerateDataKey")}
OBJECT_USES = {"s3:GetObject": "read", "s3:GetObjectVersion": "read", "s3:GetObjectAttributes": "read", "s3:PutObject": "write"}
LAUNCH_ROLE = "airflow_launch"
ROLE_ARN = "arn:aws:iam::${AWS_ACCOUNT_ID}:role/"
DEFINITION_ARN = "arn:aws:ecs:${AWS_REGION}:${AWS_ACCOUNT_ID}:task-definition/"
CLUSTER_ARN = "arn:aws:ecs:${AWS_REGION}:${AWS_ACCOUNT_ID}:cluster/${PROJECT_NAME}_cluster_${ENVIRONMENT}"


@dataclass(frozen=True)
class Calls:
    """The read-only calls of one run: each ends at its own deadline or at the deadline of the whole run, whichever comes first."""

    client: AwsCli
    seconds: float
    deadline: float

    def left(self) -> float:
        """The seconds that are left of the whole run."""
        return self.deadline - time.monotonic()

    def read(self, service: str, operation: str, arguments: list[str]) -> dict[str, Any]:
        left = self.left()
        if left <= 0:
            raise StorageError(operation, "deadline_passed")
        return self.client.call_bounded(service, operation, arguments, timeout=min(self.seconds, left))


def shown(part: str, arn: re.Pattern[str] = ARN) -> str:
    """One part of a line as the output may show it."""
    return ACCOUNT_NUMBER.sub("[number]", arn.sub("[ARN]", " ".join(part.splitlines())))


def write_line(stream: TextIO, start: str, resource: str = "", *rest: str) -> None:
    """Write the parts as one line. Each part is made safe alone, so that the text of two parts together is never read as an ARN. Only ``resource``, the
    resource text of a row, may show an ARN of the table."""
    stream.write("".join([shown(start), shown(resource, DEPLOYED_ARN), *map(shown, rest)]) + "\n")


def code_text(error: StorageError) -> str:
    """The code of a failed call as the output may name it."""
    return error.code if ERROR_CODE.fullmatch(error.code) else "a code of another form"


def context_entries(row: dict[str, Any], values: dict[str, str]) -> list[dict[str, Any]]:
    """The condition keys of a row, with the one global key that stage-read policies name."""
    entries = [{"ContextKeyName": "aws:userid", "ContextKeyValues": [SAMPLE_USER_ID], "ContextKeyType": "string"}]
    for key, item in row.get("context", {}).items():
        listed = isinstance(item, list)
        entries.append(
            {
                "ContextKeyName": key,
                "ContextKeyValues": [expand(value, values) for value in (item if listed else [item])],
                "ContextKeyType": "stringList" if listed else "string",
            }
        )
    return entries


def flags(parts: list[dict[str, Any]], detail: str, name: str) -> list[bool | None]:
    """The values of one yes or no field of the parts of an answer that have ``detail``. None is a detail without the field."""
    return [part[detail].get(name) for part in parts if detail in part]


def names_type(template: str, resource: str) -> bool:
    """Whether the ARN template is the published form of the type of the resource, whatever the names of its placeholders. The template may leave the region
    or the account empty or give a placeholder for it."""
    form = published_form(resource)
    if form is None:
        return False
    given, wanted = template.split(":", 5), form.split(":", 5)
    literals = [ARN_NAME.split(":".join(parts[:3] + parts[5:])) for parts in (given, wanted)]
    return literals[0] == literals[1] and all(not place or ARN_NAME.fullmatch(place) for place in given[3:5])


def answers_request(result: dict[str, Any], specific: list[dict[str, Any]], action: str, resource: str) -> bool:
    """Whether the result is about the action on the resource. The one result of the resource names it, and the name on top may then also be ``*`` or the
    published template of its resource type. Without a result of the resource the name on top is the resource."""
    top = result.get("EvalResourceName", "")
    if result.get("EvalActionName") != action or len(specific) > 1:
        return False
    if not specific:
        return top == resource
    return specific[0].get("EvalResourceName") == resource and (top in (resource, "*") or names_type(top, resource))


def decide(answer: dict[str, Any], action: str, resource: str) -> str | None:
    """None when the answer proves that the call is allowed, else the reason the row fails. A decision stands in the result, in the result of the resource and
    in the details of both."""
    results = answer.get("EvaluationResults", [])
    if len(results) != 1:
        return NOT_UNDERSTOOD
    specific = results[0].get("ResourceSpecificResults", [])
    parts = [results[0], *specific]
    decisions = [results[0].get("EvalDecision"), *(item.get("EvalResourceDecision") for item in specific)]
    decisions += [value for part in parts for value in part.get("EvalDecisionDetails", {}).values()]
    boundary = flags(parts, "PermissionsBoundaryDecisionDetail", "AllowedByPermissionsBoundary")
    organization = flags(parts, "OrganizationsDecisionDetail", "AllowedByOrganizations")
    known = all(item in DECISIONS for item in decisions) and None not in [*boundary, *organization]
    if not known or not answers_request(results[0], specific, action, resource):
        return NOT_UNDERSTOOD
    causes = [] if all(boundary) else ["the permissions boundary of the role does not allow it"]
    if "explicitDeny" in decisions:
        causes.insert(0, "explicitDeny: a policy denies it")
    elif "implicitDeny" in decisions:
        causes = [f"implicitDeny: {causes[0] if causes else 'no policy of the role allows it'}"]
    missing = dict.fromkeys(key if CONDITION_KEY.fullmatch(key) else OTHER_NAME for part in parts for key in part.get("MissingContextValues", []))
    if missing:
        causes.append(f"the decision needs condition keys the row does not give: {', '.join(missing)}")
    if not all(organization):
        causes.append("a policy of the organization does not allow it")
    return "; ".join(causes) or None


def check(calls: Calls, row: dict[str, Any], role: dict[str, Any], values: dict[str, str]) -> str | None:
    """Simulate one row; None means pass, anything else is the failure message."""
    resource = expand(row["resource"], values)
    if resource != "*" and published_form(resource) is None:
        return NO_FORM
    arguments = [
        "--policy-source-arn",
        principal_arn(role, values["AWS_ACCOUNT_ID"], values),
        "--action-names",
        row["action"],
        "--resource-arns",
        resource,
        "--context-entries",
        json.dumps(context_entries(row, values)),
    ]
    try:
        answer = calls.read("iam", "simulate-principal-policy", arguments)
    except StorageError as error:
        return CODE_MESSAGES.get(error.code, f"the call failed ({code_text(error)})")
    return decide(answer, row["action"], resource)


def role_text(name: str, values: dict[str, str]) -> str:
    """A role name as the table writes it, with the project, the environment and an account ID as placeholders."""
    name = name.replace(values["AWS_ACCOUNT_ID"], "${AWS_ACCOUNT_ID}")
    start, end = f"{values['PROJECT_NAME']}_", f"_{values['ENVIRONMENT']}"
    if name.startswith(start) and name.endswith(end) and len(name) > len(start) + len(end):
        return f"${{PROJECT_NAME}}_{name[len(start) : -len(end)]}_${{ENVIRONMENT}}"
    return name


def key_rows(table: dict[str, Any], scope: str | None, root: Path, values: dict[str, str]) -> list[dict[str, Any]]:
    """The data key rows of every role that uses the data bucket, or of the roles of one scope. The needs of the key role table below ``root`` and of the
    table's own object rows are joined, so each source can only add a need. ``principal`` is the name of the role. The key role table names the lakehouse
    reader and writer."""
    tables = data_key_policy.load(root)
    lakehouse = {f"LAKEHOUSE_{kind.upper()}_NAME": f"{values['PROJECT_NAME']}_{suffix}" for kind, suffix in tables.lakehouse.items()}
    names = {key: expand(role["name"], {**values, **lakehouse}) for key, role in table["roles"].items() if role.get("kind", "role") == "role"}
    listed = data_key_policy.role_uses(tables, values["PROJECT_NAME"], values["ENVIRONMENT"])
    uses = {name: {use} for name, use in listed.items()}
    objects = f"arn:aws:s3:::{values['DATA_BUCKET_NAME']}/"
    for row in table["checks"]:
        if row["role"] in names and row["action"] in OBJECT_USES and expand(row["resource"], values).startswith(objects):
            uses.setdefault(names[row["role"]], set()).add(OBJECT_USES[row["action"]])
    scoped = {names[row["role"]] for row in scoped_checks(table, scope) if row["role"] in names}
    keys = {name: key for key, name in names.items()}
    rows = []
    for name in sorted(uses if scope is None else uses.keys() & scoped):
        short = role_text(name, values).removeprefix("${PROJECT_NAME}_").removesuffix("_${ENVIRONMENT}")
        role = {"role": keys.get(name, short), "principal": name}
        for action in KEY_ACTIONS["write" if "write" in uses[name] else "read"]:
            rows.append({**role, "action": action, "resource": DATA_KEY, "context": {"kms:ViaService": "s3.${AWS_REGION}.amazonaws.com"}})
    return rows


def launch_families(root: Path) -> list[str]:
    """The families that the launcher starts, from its own tables below ``root``."""
    try:
        return sorted(load_tables(root)[1]["jobs"])
    except (LaunchRefused, ValueError, KeyError) as error:
        raise TableError(f"The launcher's job tables cannot be used: {error}") from None


def host_definition(calls: Calls, resource: str, values: dict[str, str]) -> tuple[int, dict[str, str]] | str:
    """The revision of the active host definition and the role names of its two role fields, or why they cannot be judged."""
    identifier = expand(resource, values)
    family = identifier.rsplit("/", 1)[1]
    try:
        found = calls.read("ecs", "describe-task-definition", ["--task-definition", family]).get("taskDefinition", {})
    except StorageError as error:
        if error.code == "deadline_passed":
            return CODE_MESSAGES[error.code]
        return f"the host definition could not be described ({code_text(error)}): apply the jobs stack first"
    revision = found.get("revision")
    if not isinstance(revision, int) or isinstance(revision, bool) or not 1 <= revision <= LAST_REVISION:
        return NOT_UNDERSTOOD
    if (found.get("taskDefinitionArn"), found.get("family"), found.get("status")) != (f"{identifier}:{revision}", family, "ACTIVE"):
        return NOT_UNDERSTOOD
    account_roles, roles = expand(ROLE_ARN, values), {}
    for field, kind in (("taskRoleArn", "a task role"), ("executionRoleArn", "an execution role")):
        if field not in found:
            return f"the host definition names no {kind.split(' ', 1)[1]}"
        arn = found[field]
        if not isinstance(arn, str):
            return NOT_UNDERSTOOD
        name = arn.removeprefix(account_roles)
        if name == arn or not data_key_policy.IAM_NAME.fullmatch(name):
            return f"the host definition names {kind} outside the project account or with a path"
        roles[field] = name
    return revision, roles


def launch_outcomes(calls: Calls, families: list[str], role: dict[str, Any], values: dict[str, str]) -> Iterator[tuple[dict[str, Any], str | None]]:
    """One RunTask outcome for each family, whatever its definition says, then one PassRole outcome for each role that the described definitions name."""
    names = FamilyNames.deployment("${PROJECT_NAME}", "${ENVIRONMENT}")
    passed: dict[str, str] = {}
    for family in families:
        row = {
            "role": LAUNCH_ROLE,
            "action": "ecs:RunTask",
            "resource": DEFINITION_ARN + names.of(family),
            "context": {
                "ecs:cluster": CLUSTER_ARN,
                "aws:RequestTag/Project": "${PROJECT_NAME}",
                "aws:RequestTag/HaiJob": family,
                "aws:TagKeys": ["Project", "HaiJob"],
            },
        }
        found = host_definition(calls, str(row["resource"]), values)
        if isinstance(found, str):
            yield row, f"{found}. Its role grants were not checked"
            continue
        revision, roles = found
        row["resource"] = f"{row['resource']}:{revision}"
        for field, name in roles.items():
            passed.setdefault(name, f"#{family}.{field}")
        yield row, check(calls, row, role, values)
    for name in sorted(passed):
        context = {"iam:PassedToService": "ecs-tasks.amazonaws.com"}
        text = ROLE_ARN + role_text(name, values)
        mark = passed[name] if ACCOUNT_NUMBER.search(text) else ""
        row = {"role": LAUNCH_ROLE, "action": "iam:PassRole", "resource": text, "context": context, "mark": mark}
        yield row, check(calls, row, role, values)


def verify_identity(calls: Calls, settings: dict[str, str]) -> None:
    """The simulations run under the project user of the configured account, as the other project tools require."""
    try:
        identity = calls.read("sts", "get-caller-identity", [])
    except StorageError:
        raise ConfigurationError("Could not verify the project AWS identity; check local profile credentials.") from None
    account = settings["expected_account_id"]
    if identity.get("Account") != account or identity.get("Arn") != f"arn:aws:iam::{account}:user/{settings['aws_profile']}":
        raise ConfigurationError("The project profile must authenticate as its same-named IAM user in the configured account.")


def data_key_arn(calls: Calls, settings: dict[str, str], directory: Path) -> str:
    """The data bucket key from the output of the storage stack in ``directory``, read in the time that is left of the run, or the refusal of
    ``project_data_key``."""
    try:
        result = run_command("terraform", [f"-chdir={directory}", "output", "-json", "data_key_arn"], timeout=min(KEY_SECONDS, calls.left()))
    except (OSError, TimeoutExpired):
        return project_data_key(None, settings)
    return project_data_key(result.stdout if result.returncode == 0 else None, settings)


def run(
    table: dict[str, Any], settings: dict[str, str], client: AwsCli, call_seconds: float, total_seconds: float, scope: str | None = None, root: Path = REPO_ROOT
) -> int:
    """Print one line per row of the scope (every row without one) and return the exit status. ``root`` holds the tables of the generated rows. The identity
    check and the read of the key count in ``total_seconds``."""
    calls = Calls(client, call_seconds, time.monotonic() + total_seconds)
    checks = scoped_checks(table, scope)
    if not checks:
        raise TableError(f"The preflight table has no check for the scope {scope}.")
    roles = table["roles"]
    if LAUNCH_ROLE not in roles:
        raise TableError(f"The preflight table has no role {LAUNCH_ROLE}.")
    values = {**infra_names(project=settings["project_name"]), **{key: settings[source] for key, source in BASE.items()}}
    checks = checks + key_rows(table, scope, root, values)
    families = launch_families(root) if scope is None else []
    verify_identity(calls, settings)
    values["DATA_KEY_ARN"] = data_key_arn(calls, settings, root / "infra")

    def outcomes() -> Iterator[tuple[dict[str, Any], str | None]]:
        for row in checks:
            yield row, check(calls, row, {"name": row["principal"]} if "principal" in row else roles[row["role"]], values)
        yield from launch_outcomes(calls, families, roles[LAUNCH_ROLE], values)

    lines = failures = 0
    for row, message in outcomes():
        lines += 1
        failures += message is not None
        verdict, cause = ("PASS", "") if message is None else ("FAIL", f": {message}")
        write_line(sys.stdout, f"{verdict} {row['role']} {row['action']} ", row["resource"], row.get("mark", ""), cause)
    write_line(sys.stdout, f"{lines - failures} of {lines} {scope + ' ' if scope else ''}checks passed")
    return 1 if failures else 0


BASE = {
    "AWS_REGION": "aws_region",
    "AWS_ACCOUNT_ID": "expected_account_id",
    "AWS_PROFILE": "aws_profile",
    "PROJECT_NAME": "project_name",
    "ENVIRONMENT": "environment",
    "DATA_BUCKET_NAME": "data_bucket_name",
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=REPO_ROOT / ".env", help="The project .env file.")
    parser.add_argument("--table", action=Once, type=Path, default=TABLE, help="The table of role, action and resource rows.")
    parser.add_argument(
        "--root", action=Once, type=Path, default=REPO_ROOT, help="The repository root with the key role table, the launcher's tables and the storage stack."
    )
    parser.add_argument("--scope", action=Once, choices=SCOPES, help="Check only the rows of one first run. Without it every row runs.")
    parser.add_argument("--call-seconds", type=float, default=CALL_SECONDS, help="The deadline of one call.")
    parser.add_argument("--total-seconds", type=float, default=TOTAL_SECONDS, help="The deadline of the whole run.")
    arguments = parser.parse_args(argv)
    try:
        settings, _ = load_configuration(arguments.env_file)
        table = load_table(arguments.table)
        return run(table, settings, AwsCli(settings), arguments.call_seconds, arguments.total_seconds, arguments.scope, arguments.root)
    except (ConfigurationError, TableError, data_key_policy.PolicyRefused, OSError) as error:
        write_line(sys.stderr, f"ERROR {error}")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
