"""Evaluate the rendered per-service IAM policies against the approved list, plant defects in them and record what each defect breaks.

Offline: no AWS call, no credentials. The report is written to a new directory.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import logging
import re
import shutil
import tempfile
import time
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from infra.iam.scripts.render_policy import MAX_POLICY_CHARACTERS, non_whitespace_length, render_template, template_service, terraform_names
from scripts.infrastructure import policy_cases, secret_store
from scripts.infrastructure.policy_cases import Case, coverage_requests
from scripts.infrastructure.policy_evaluator import Decision, Request, allowed_actions, as_list, decide, decide_bounded, load_policies
from scripts.infrastructure.policy_script_defects import run_script_defects
from scripts.process import run_command

REPO_ROOT = Path(__file__).resolve().parents[2]
POLICY_DIRECTORY = REPO_ROOT / "infra" / "iam" / "policies"
OWNER_DIRECTORY = REPO_ROOT / "infra" / "iam" / "owner_policies"
ROLE_DIRECTORY = REPO_ROOT / "infra" / "iam" / "role_policies"
# Outside ``policies/``: the group tooling attaches every file there, and the administrator attaches these at bootstrap.
BOUNDARY_DIRECTORY = REPO_ROOT / "infra" / "iam" / "boundary"
BOUNDARY_FILE = "healthcare_hai_prediction_role_boundary_policy.json"
DELIVERY_BOUNDARY_FILE = "healthcare_hai_prediction_delivery_boundary_policy.json"
DEPLOY_BOUNDARY_FILE = "healthcare_hai_prediction_deploy_boundary_policy.json"
CODE_STAGING_BOUNDARY_FILE = "healthcare_hai_prediction_code_staging_boundary_policy.json"
ECS_POLICY_FILE = "healthcare_hai_prediction_ecs_policy.json"
ECS_ENVIRONMENTS = ("dev", "prod")
VARIABLES = REPO_ROOT / "infra" / "iam" / "variables.tf"
GITHUB_OIDC = REPO_ROOT / "infra" / "iam" / "github_oidc.tf"
IAM_DIRECTORY = REPO_ROOT / "infra" / "iam"
BRONZE_TABLES = REPO_ROOT / "config" / "lakehouse" / "bronze_tables.json"
PERSON_POLICIES = REPO_ROOT / "config" / "lakehouse" / "person_policies.json"
# The longest values the real deployment can use, to check the managed policy size limit with them.
LONGEST_VALUES = {
    "AWS_REGION": "ap-southeast-2",
    "AWS_ACCOUNT_ID": "111111111111",
    "PROJECT_NAME": "healthcare_hai_prediction",
    "ENVIRONMENT": "prod",
    "DATA_BUCKET_NAME": "healthcare-hai-prediction-data-bucket-0123456789ab",
}
ANY_RESOURCE = {item.action for requests in policy_cases.approved_requests().values() for item in requests if item.resource == "*"}


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def code_revision() -> dict[str, Any]:
    """The commit and whether the working tree differs from it, so the report names the code it evaluated."""
    head = run_command("git", ["rev-parse", "--short", "HEAD"], cwd=REPO_ROOT, timeout=30).stdout.strip()
    dirty = run_command("git", ["status", "--porcelain", "--", "infra/iam", "scripts/infrastructure"], cwd=REPO_ROOT, timeout=30).stdout.strip()
    return {"head": head, "uncommitted_changes_in_scope": bool(dirty)}


def hcl_list(text: str, name: str) -> list[str]:
    """A list of strings that a Terraform file writes out in one line, such as ``lakehouse_read_prefixes = ["a/", "b/"]``."""
    found = re.findall(rf"^\s*{name}\s*=\s*(\[[^\]\n]*\])", text, re.MULTILINE)
    if len(found) != 1:
        raise RuntimeError(f"{name} must be written once as a one-line list")
    return [str(item) for item in json.loads(found[0])]


def variable_default(name: str) -> str:
    """The string default of one Terraform variable of the IAM stack."""
    found = [match for path in sorted(IAM_DIRECTORY.glob("*variables.tf")) for match in re.findall(
        rf'variable "{name}" \{{[^}}]*?default\s*=\s*"([^"]*)"', path.read_text(encoding="utf-8"), re.DOTALL)]  # fmt: skip
    if len(found) != 1:
        raise RuntimeError(f"the default of {name} must be written once")
    return str(found[0])


def render_role_template(path: Path, inputs: dict[str, str], expressions: dict[str, list[str]] | None = None) -> dict[str, Any]:
    """Render a role policy the way Terraform ``templatefile`` does with the stack's inputs.

    ``inputs`` replaces the placeholders the policy renderer does not know with their text; ``expressions`` replaces a whole
    ``${jsonencode(...)}`` expression with its JSON list. Each must occur in the file, or a changed template would go unchecked.
    """
    text = path.read_text(encoding="utf-8")
    for expression, values in (expressions or {}).items():
        text = plant(text, expression, json.dumps(values))
    for key, value in inputs.items():
        if "${" + key + "}" not in text:
            raise RuntimeError(f"{path.name} holds no ${{{key}}}")
        text = text.replace("${" + key + "}", value)
    return render_template(text, policy_cases.VALUES)


def load_roles() -> dict[str, dict[str, Any]]:
    """The policies of every role the IAM stack creates, keyed ``role/<role>/<policy>``, with the inputs the stack passes.

    Prepared and unattached role policies (the bronze and qualification deltas) are included, so the boundary covers them before they are attached.
    The qualification collection is the first mapped one, because the variable default is empty until the lead selects one.
    """
    roles_tf = (IAM_DIRECTORY / "roles.tf").read_text(encoding="utf-8")
    bucket = f"arn:aws:s3:::{policy_cases.B}"
    owner = OWNER_DIRECTORY
    lakehouse_inputs = {"DATA_BUCKET_NAME": policy_cases.B}
    expressions: dict[str, dict[str, list[str]]] = {}
    for kind in ("READ", "WRITE"):
        listed = hcl_list(roles_tf, f"lakehouse_{kind.lower()}_prefixes")
        expressions[kind] = {
            f'${{jsonencode([for prefix in {kind}_PREFIXES : "arn:aws:s3:::${{DATA_BUCKET_NAME}}/${{prefix}}*"])}}': [
                f"{bucket}/{prefix}*" for prefix in listed
            ],
            f'${{jsonencode(flatten([for prefix in {kind}_PREFIXES : [trimsuffix(prefix, "/"), "${{prefix}}*"]]))}}': [
                item for prefix in listed for item in (prefix.removesuffix("/"), f"{prefix}*")
            ],
        }
    namespaces = hcl_list((IAM_DIRECTORY / "bronze_writer.tf").read_text(encoding="utf-8"), "bronze_namespaces")
    test_namespaces = [f"{name}_e2e" for name in namespaces]
    collections = sorted({str(table["collection"]) for table in json.loads(BRONZE_TABLES.read_text(encoding="utf-8"))["tables"]})
    qualification = collections[0]

    def objects(names: list[str]) -> str:
        return json.dumps([f"{bucket}/lakehouse/{name}/*" for name in names])

    def prefixes(names: list[str]) -> str:
        return json.dumps([f"lakehouse/{name}/*" for name in names])

    def parameters(*variables: str) -> str:
        return json.dumps([f"arn:aws:ssm:{policy_cases.R}:{policy_cases.A}:parameter{variable_default(name)}" for name in variables])

    bronze = {"BUCKET_ARN": bucket, "TABLE_OBJECT_ARNS": objects(namespaces), "TABLE_LIST_PREFIXES": prefixes(namespaces)}
    bronze_test = {**bronze, "TABLE_OBJECT_ARNS": objects(test_namespaces), "TABLE_LIST_PREFIXES": prefixes(test_namespaces)}
    # The source reads of the bronze task are managed policies (infra/iam/bronze_writer.tf), one object policy per root; the default has the bucket root only.
    key_version = json.loads(PERSON_POLICIES.read_text(encoding="utf-8"))["key_version"]
    bronze_sources = {
        "source_lists": ("bronze_writer_source_lists", {"BUCKET_ARN": bucket, "SOURCE_LIST_PREFIXES": json.dumps([f"{name}/*" for name in collections])}),
        "source_objects_root": (
            "bronze_writer_source_objects",
            {"SOURCE_OBJECT_ARNS": json.dumps([*[f"{bucket}/{name}/*" for name in collections], f"{bucket}/bronze_objects/sha256/*"])},
        ),
        "pseudonym_key": (
            "bronze_writer_pseudonym_key",
            {"PSEUDONYM_KEY_ARN": f"arn:aws:ssm:{policy_cases.R}:{policy_cases.A}:parameter{variable_default('pseudonym_key_prefix')}{key_version}"},
        ),
    }  # fmt: skip
    e2e_names = ["silver_e2e", "gold_e2e", "features_e2e", *test_namespaces]
    e2e = {"BUCKET_ARN": bucket, "TEST_OBJECT_ARNS": objects(e2e_names), "TEST_LIST_PREFIXES": prefixes(e2e_names),
           "BRONZE_TEST_OBJECT_ARNS": objects(test_namespaces), "BRONZE_TEST_LIST_PREFIXES": prefixes(test_namespaces),
           "SOURCE_OBJECT_ARNS": json.dumps([f"{bucket}/{qualification}/*"]), "SOURCE_LIST_PREFIXES": json.dumps([f"{qualification}/*"]),
           "E2E_PARAMETER_ARNS": parameters("aws_polaris_e2e_client_id_name", "aws_polaris_e2e_client_secret_name")}  # fmt: skip

    def read(name: str, inputs: dict[str, str] | None = None) -> dict[str, Any]:
        return render_role_template(owner / f"{name}.json", inputs or {})

    # Terraform passes TASK_USER_ID as the IAM policy variable ${aws:userid}, which IAM fills in per role session.
    stage = read("job_stage_read", {"TASK_USER_ID": "${aws:userid}"})
    return {
        "role/lakehouse_reader/access": render_role_template(ROLE_DIRECTORY / "reader.json", lakehouse_inputs, expressions["READ"]),
        "role/lakehouse_writer/access": render_role_template(ROLE_DIRECTORY / "writer.json", lakehouse_inputs, expressions["WRITE"]),
        "role/ecs_host/container_host": read("ecs_host"),
        "role/polaris_task/polaris_task": read("polaris_task"),
        "role/job_execution/job_execution": read("job_execution"),
        "role/job_execution/inject_qualification_pair": read("job_writer_e2e_execution", {"E2E_PARAMETER_ARNS": e2e["E2E_PARAMETER_ARNS"]}),
        "role/job_execution/bronze_execution_delta": read(
            "bronze_execution", {"BRONZE_PARAMETER_ARNS": parameters("aws_polaris_bronze_client_id_name", "aws_polaris_bronze_client_secret_name")}
        ),
        "role/job_try_writer/try_outputs": read("job_try_writer"),
        "role/job_write_bronze_task/bronze_objects_and_versioned_sources": read("bronze_writer_storage", bronze),
        **{f"role/job_write_bronze_task/{name}": read(template, inputs) for name, (template, inputs) in bronze_sources.items()},
        "role/job_write_e2e_task/qualification_objects_and_versioned_source": read(
            "job_writer_e2e_storage",
            {key: e2e[key] for key in ("BUCKET_ARN", "TEST_OBJECT_ARNS", "TEST_LIST_PREFIXES", "SOURCE_OBJECT_ARNS", "SOURCE_LIST_PREFIXES")},
        ),  # fmt: skip
        "role/job_write_e2e_task/qualification_storage_delta": read("bronze_writer_storage", bronze_test),
        "role/job_write_e2e_task/stage_read": stage,
        # The promote task role is the training role: research records and the owner notice (alerts topic set). The launch role reads the records.
        f"role/{policy_cases.TRAIN_TASK}/research_records": read("research_records"),
        f"role/{policy_cases.TRAIN_TASK}/owner_notice": read("owner_notice", {"ALERTS_TOPIC_ARN": policy_cases.TOPIC}),
        f"role/{policy_cases.LAUNCH_TASK}/research_records": read("airflow_launch_research_records"),
    }


# What the plan role never reads, the same list as ``github_plan_unreadable`` in infra/iam/github_oidc.tf.
PLAN_UNREADABLE = frozenset(
    {
        "secretsmanager:GetSecretValue", "ssm:GetParameter", "ssm:GetParameters", "ssm:DescribeParameters", "ssm:ListTagsForResource",
        "logs:GetLogEvents", "logs:FilterLogEvents", "ecr:GetAuthorizationToken",
        "ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer", "ec2:GetConsoleOutput", "ec2:GetConsoleScreenshot", "ec2:GetPasswordData", "logs:GetLogRecord",
        "logs:GetQueryResults", "s3:ListBucketVersions", "s3:ListBucketMultipartUploads", "s3:ListMultipartUploadParts", "sns:GetSubscriptionAttributes",
    }
)  # fmt: skip
PLAN_READ_ACTION = re.compile(r"^[a-z0-9]+:(Describe|List|Get|BatchGet)")


def plan_read_statements(documents: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """The statements of the plan role's reads, built the way ``github_plan_read_statements`` in infra/iam/github_oidc.tf builds them.

    Each approved describe, list or get action keeps the resources and conditions of the project policy statement that allows it, less the actions that
    return a secret value, log content, an image layer or a listing of versions and uploads, and with the region condition added.
    """
    statements = []
    for name, document in sorted(documents.items()):
        if not (name.startswith("healthcare_hai_prediction_") and name.endswith("_policy")):
            continue
        for statement in document["Statement"]:
            actions = sorted(
                action
                for action in dict.fromkeys(as_list(statement["Action"]))
                if PLAN_READ_ACTION.match(action) and action not in PLAN_UNREADABLE and not action.startswith("s3:GetObject")
            )
            if statement["Effect"] != "Allow" or "NotResource" in statement or not actions:
                continue
            condition = dict(statement.get("Condition", {}))
            condition["StringEquals"] = {**condition.get("StringEquals", {}), "aws:RequestedRegion": policy_cases.R}
            statements.append(
                {"Sid": f"Read{template_service(name)}{statement['Sid']}", "Effect": "Allow", "Action": actions, "Resource": as_list(statement["Resource"]),
                 "Condition": condition}
            )  # fmt: skip
    return statements


def load_delivery(documents: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """The policies of the four GitHub delivery roles, keyed ``delivery/<role>/<policy>``, with the values the IAM stack passes.

    The statements follow ``github_statements`` in infra/iam/github_oidc.tf. The deploy role's service and task role names are the test inputs
    ``policy_cases.DEPLOY_SERVICE`` and ``policy_cases.DEPLOY_STREAMLIT``. No delivery role applies Terraform or holds an attached policy. The plan role
    also saves plans under ``terraform_plans/`` (D18).
    """
    state_read = [
        {"Sid": "ReadStateObjects", "Effect": "Allow", "Action": ["s3:GetObject"], "Resource": list(policy_cases.STATE_KEYS)},
        {"Sid": "ListStateKeys", "Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": [policy_cases.BUCKET],
         "Condition": {"StringLike": {"s3:prefix": [f"{policy_cases.STATE_PREFIX}/*"]}}},
    ]  # fmt: skip
    repository = f"arn:aws:ecr:{policy_cases.R}:{policy_cases.A}:repository/{policy_cases.P}_*_{policy_cases.E}"
    plans = f"{policy_cases.BUCKET}/{policy_cases.PLAN_PREFIX}/*"
    families = [
        f"arn:aws:ecs:{policy_cases.R}:{policy_cases.A}:task-definition/{policy_cases.P}_{policy_cases.E}_{name}:*" for name in policy_cases.SERVING_SERVICES
    ]
    statements = {
        "image_push": [
            {"Sid": "GetRegistryToken", "Effect": "Allow", "Action": ["ecr:GetAuthorizationToken"], "Resource": ["*"]},
            {"Sid": "PushProjectImages", "Effect": "Allow", "Resource": [repository], "Action": [
                "ecr:BatchCheckLayerAvailability", "ecr:InitiateLayerUpload", "ecr:UploadLayerPart", "ecr:CompleteLayerUpload", "ecr:PutImage",
                "ecr:BatchGetImage", "ecr:DescribeImages", "ecr:DescribeRepositories"]},
        ],
        "deploy": [
            {"Sid": "ReadCluster", "Effect": "Allow", "Resource": ["*"],
             "Action": ["ecs:DescribeClusters", "ecs:DescribeServices", "ecs:DescribeTasks", "ecs:ListTasks"]},
            {"Sid": "DescribeTaskDefinitions", "Effect": "Allow", "Action": ["ecs:DescribeTaskDefinition"], "Resource": ["*"]},
            {"Sid": "RegisterServingTaskDefinitions", "Effect": "Allow", "Action": ["ecs:RegisterTaskDefinition"], "Resource": families,
             "Condition": {"StringEquals": {"aws:RequestTag/Project": policy_cases.P}, "ForAnyValue:StringEquals": {"aws:TagKeys": ["Project"]}}},
            {"Sid": "TagRegisteredTaskDefinitions", "Effect": "Allow", "Action": ["ecs:TagResource"], "Resource": families,
             "Condition": {"StringEquals": {"ecs:CreateAction": "RegisterTaskDefinition"}}},
            {"Sid": "PassServingRoles", "Effect": "Allow", "Action": ["iam:PassRole"], "Resource": list(policy_cases.SERVING_ROLES),
             "Condition": {"StringEquals": {"iam:PassedToService": policy_cases.ECS_TASKS}}},
            {"Sid": "UpdateNamedServices", "Effect": "Allow", "Action": ["ecs:UpdateService"],
             "Resource": [policy_cases.DEPLOY_SERVICE, policy_cases.DEPLOY_STREAMLIT]},
        ],
        "code_staging": [
            {"Sid": "StageCodeFilesOnce", "Effect": "Allow", "Action": ["s3:PutObject"],
             "Resource": [f"{policy_cases.BUCKET}/lakehouse/run_stage/*/inputs/code.*"], "Condition": {"StringEquals": {"s3:if-none-match": "*"}}},
            {"Sid": "NameCurrentCodeRun", "Effect": "Allow", "Action": ["ssm:PutParameter"], "Resource": [policy_cases.CODE_RUN_PARAMETER]},
        ],
        "terraform_plan": [
            {"Sid": "NeverReadObjectsExceptStateKeys", "Effect": "Deny", "NotResource": list(policy_cases.STATE_KEYS),
             "Action": ["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAttributes", "s3:GetObjectTagging"]},
            {"Sid": "NeverWriteObjectsExceptSavedPlans", "Effect": "Deny", "NotResource": [plans],
             "Action": ["s3:PutObject", "s3:PutObjectAcl", "s3:DeleteObject", "s3:DeleteObjectVersion"]},
            {"Sid": "SaveTerraformPlans", "Effect": "Allow", "Action": ["s3:PutObject"], "Resource": [plans],
             "Condition": {"StringEquals": {"aws:RequestedRegion": policy_cases.R}}},
            *plan_read_statements(documents),
            *state_read,
        ],
    }  # fmt: skip
    loaded = {f"delivery/{role}/access": {"Version": "2012-10-17", "Statement": items} for role, items in statements.items()}
    return loaded


def load_all() -> dict[str, dict[str, Any]]:
    """The 13 project user policies by template stem, the policies the IAM stack renders, as ``owner_<name>``, the role boundary, the delivery
    boundary, every role policy as ``role/<role>/<policy>`` and every delivery role policy as ``delivery/<role>/<policy>``."""
    documents = load_policies(POLICY_DIRECTORY, policy_cases.VALUES)
    documents[policy_cases.BOUNDARY] = render_template((BOUNDARY_DIRECTORY / BOUNDARY_FILE).read_text(encoding="utf-8"), policy_cases.VALUES)
    documents["owner_snapshots"] = render_template((OWNER_DIRECTORY / "snapshots.json").read_text(encoding="utf-8"), policy_cases.VALUES)
    documents[TASK_EXECUTION] = render_task_execution(OWNER_DIRECTORY)
    documents[policy_cases.DELIVERY_BOUNDARY] = render_template((BOUNDARY_DIRECTORY / DELIVERY_BOUNDARY_FILE).read_text(encoding="utf-8"), policy_cases.VALUES)
    documents[policy_cases.DEPLOY_BOUNDARY] = render_template((BOUNDARY_DIRECTORY / DEPLOY_BOUNDARY_FILE).read_text(encoding="utf-8"), policy_cases.VALUES)
    documents[policy_cases.CODE_STAGING_BOUNDARY] = render_template(
        (BOUNDARY_DIRECTORY / CODE_STAGING_BOUNDARY_FILE).read_text(encoding="utf-8"), policy_cases.VALUES
    )
    documents["owner_serving_execution"] = render_template((OWNER_DIRECTORY / "serving_execution.json").read_text(encoding="utf-8"), policy_cases.VALUES)
    return {**documents, **load_roles(), **load_delivery(documents)}


def evaluate_cases(documents: dict[str, dict[str, Any]], cases: list[policy_cases.Case]) -> list[dict[str, Any]]:
    """Run every case; return the failures with the decision, the statement and the expected outcome.

    The boundary is shared by every role, so it cannot keep one role inside its own scope: a role's refusal must also hold under the role's own
    policies alone. The wide roles are the exception; only their boundary refuses them.
    """
    failures = []
    held = policy_cases.principals(documents)
    bounds = policy_cases.boundaries(documents)
    for case in cases:
        boundary = bounds.get(case.principal)
        decision: Decision = decide(held[case.principal], case.request) if boundary is None else decide_bounded(held[case.principal], boundary, case.request)
        if boundary is not None and case.principal not in (policy_cases.WIDE_ROLE, *policy_cases.WIDE_PRINCIPALS) and not case.allowed and not decision.allowed:
            own = decide(held[case.principal], case.request)
            decision = own if own.allowed else decision
        wrong_effect = decision.allowed != case.allowed
        wrong_reason = case.sid is not None and case.sid not in decision.statements
        if wrong_effect or wrong_reason:
            failures.append({"label": case.label, "action": case.request.action, "resource": case.request.resource, "expected_allowed": case.allowed,
                             "expected_statement": case.sid, "effect": decision.effect, "statements": list(decision.statements)})  # fmt: skip
    return failures


# Owner decision D18: GitHub plans and the owner applies, so the roles are these three. A role that applies, or a policy attached beside the inline
# policy, would hold permissions the coverage cases never see, and the boundary could cap them without anyone noticing.
DELIVERY_ROLES = frozenset({"image_push", "deploy", "terraform_plan", "code_staging"})
ATTACHMENT_RESOURCE = re.compile(r'^resource "(aws_iam_(?:role_policy_attachments?_exclusive|role_policy_attachment|policy_attachment))" "(\w+)"', re.MULTILINE)


def check_delivery_roles(path: Path = GITHUB_OIDC) -> list[str]:
    """The delivery roles are exactly the plan, push and deploy roles, and no policy is attached to any of them."""
    text = path.read_text(encoding="utf-8")
    block = re.search(r"^  github_roles = var\.github_oidc_enabled \? \{\n(.*?)^  \} : \{\}", text, re.MULTILINE | re.DOTALL)
    if block is None:
        return [f"{path.name}: the github_roles map is not found"]
    roles = set(re.findall(r"^    (\w+) = \{$", block.group(1), re.MULTILINE))
    problems = []
    if roles != DELIVERY_ROLES:
        problems.append(f"{path.name}: delivery roles {sorted(roles)} differ from {sorted(DELIVERY_ROLES)}: GitHub plans and the owner applies")
    parts = re.split(r"^(?=resource |output |locals )", text, flags=re.MULTILINE)
    for part in parts:
        match = ATTACHMENT_RESOURCE.match(part)
        if match and "aws_iam_role.github" in part:
            problems.append(f"{path.name}: {match.group(1)}.{match.group(2)} attaches a policy to a delivery role; load it into the coverage cases first")
    return problems


def exact_wildcard_grant(document: dict[str, Any], action: str) -> bool:
    """The one wildcard action the policies may hold is sns:*, and only where every resource of its statements is an exact ARN or an exact ARN with ``:*``."""
    if action != policy_cases.ALERT_WILDCARD_ACTION:
        return False
    return not any(
        "*" in resource.removesuffix(":*")
        for statement in document["Statement"]
        if statement["Effect"] == "Allow" and action in as_list(statement["Action"])
        for resource in as_list(statement["Resource"])
    )


def check_inventory(documents: dict[str, dict[str, Any]], operations: dict[str, list[Request]]) -> list[str]:
    """Policy files, allowed actions, wildcards and sizes against the approved list."""
    problems = []
    expected_names = {f"healthcare_hai_prediction_{service}_policy" for service in policy_cases.SERVICES}
    user_names = {name for name in documents if name.startswith("healthcare_hai_prediction_")}
    if user_names != expected_names:
        extra, missing = sorted(user_names - expected_names), sorted(expected_names - user_names)
        problems.append(f"policy files differ from the {len(policy_cases.SERVICES)} approved services: extra {extra}, missing {missing}")
    approved = policy_cases.approved_actions(operations)
    for name, actions in policy_cases.APPROVED_OWNER_ACTIONS.items():
        allowed = allowed_actions([documents[f"owner_{name}"]])
        problems += [f"{name}: action not approved: {action}" for action in sorted(allowed - actions)]
        problems += [f"{name}: approved action missing: {action}" for action in sorted(actions - allowed)]
    for name, document in sorted((name, document) for name, document in documents.items() if name in user_names):
        service = template_service(name)
        actual = allowed_actions([document])
        wildcard = sorted(action for action in actual if "*" in action and not exact_wildcard_grant(document, action))
        if wildcard:
            problems.append(f"{service}: wildcard actions {wildcard}")
        for sid_action in sorted(actual - approved.get(service, set())):
            problems.append(f"{service}: action not on the approved list: {sid_action}")
        for sid_action in sorted(approved.get(service, set()) - actual):
            problems.append(f"{service}: approved action missing: {sid_action}")
        for statement in document["Statement"]:
            if statement["Effect"] == "Allow" and "*" in as_list(statement["Resource"]):
                outside = sorted(set(as_list(statement["Action"])) - ANY_RESOURCE)
                if outside:
                    problems.append(f"{service}: statement {statement['Sid']} allows {outside} on every resource")
                if "Condition" not in statement and service != "s3":
                    problems.append(f"{service}: statement {statement['Sid']} on every resource has no region condition")
    return problems


def resources(document: dict[str, Any], sid: str) -> set[str]:
    """The resources of the statement with this identifier."""
    return {resource for statement in document["Statement"] if statement["Sid"] == sid for resource in as_list(statement["Resource"])}


def parameter_arn(name: str) -> str:
    return f"arn:aws:ssm:{policy_cases.R}:{policy_cases.A}:parameter{name}"


def secret_arn(name: str) -> str:
    return f"arn:aws:secretsmanager:{policy_cases.R}:{policy_cases.A}:secret:{name}-??????"


ROLE_PLACEHOLDERS = ("LAKEHOUSE_READER_ROLE_NAME", "LAKEHOUSE_WRITER_ROLE_NAME")
EXECUTION_PLACEHOLDERS = tuple(f"{name.upper()}_NAME" for name in policy_cases.EXECUTION_PARAMETERS)
AWS_POLARIS_PLACEHOLDERS = tuple(f"{name.upper()}_NAME" for name in policy_cases.AWS_POLARIS_PARAMETERS)
AWS_PAIRS = ("ssm", "SetUpAwsPolarisPairs")
OPENMETADATA_PLACEHOLDERS = tuple(f"{name.upper()}_NAME" for name in policy_cases.OPENMETADATA_PASSWORDS)
OPENMETADATA_PASSWORDS = ("ssm", policy_cases.OPENMETADATA_STATEMENT)
OPENMETADATA_DENY = ("ssm", policy_cases.OPENMETADATA_DENY)
MLFLOW_READER_PLACEHOLDER = "MLFLOW_METADATA_READER_PASSWORD_NAME"
MLFLOW_READER = ("ssm", policy_cases.MLFLOW_READER_STATEMENT)
HOST_LAUNCH_HOLD_PLACEHOLDER = "HOST_LAUNCH_HOLD_PARAMETER_NAME"
HOST_LAUNCH_HOLD = ("ssmcap", policy_cases.HOST_LAUNCH_HOLD_STATEMENT)
SERVICES_APPLY_LOCK_PLACEHOLDER = "SERVICES_APPLY_LOCK_PARAMETER_NAME"
SERVICES_APPLY_LOCK = ("ssmcap", policy_cases.SERVICES_APPLY_LOCK_STATEMENT)
TASK_EXECUTION = "owner_task_execution"
STS = ("sts", "AssumeLakehouseRolesOnly")
INJECT = (TASK_EXECUTION, "InjectNamedParameters")


def role_arn(name: str) -> str:
    return f"arn:aws:iam::{policy_cases.A}:role/{name}"


def expected_grants(names: dict[str, Any]) -> dict[tuple[str, str], set[str]]:
    """The resources of the statements that carry a name from a variable (secrets, parameters, lakehouse roles), for these names."""
    return {
        ("secretsmanager", "ReadSharedApiKeys"): {secret_arn(name) for name in names["SHARED_SECRET_NAME"]},
        ("ssm", "ManageProjectParameters"): {parameter_arn(name) for name in names["MANAGED_PARAMETER_NAME"]},
        ("ssm", "ReadAirflowAdminParameter"): {parameter_arn(names["AIRFLOW_ADMIN_SECRET_NAME"])},
        STS: {role_arn(names[key]) for key in ROLE_PLACEHOLDERS},
        INJECT: {parameter_arn(names[key]) for key in EXECUTION_PLACEHOLDERS},
        AWS_PAIRS: {parameter_arn(names[key]) for key in AWS_POLARIS_PLACEHOLDERS},
        OPENMETADATA_PASSWORDS: {parameter_arn(names[key]) for key in OPENMETADATA_PLACEHOLDERS},
        OPENMETADATA_DENY: {parameter_arn(names[key]) for key in OPENMETADATA_PLACEHOLDERS},
        MLFLOW_READER: {parameter_arn(names[MLFLOW_READER_PLACEHOLDER])},
        HOST_LAUNCH_HOLD: {parameter_arn(names[HOST_LAUNCH_HOLD_PLACEHOLDER])},
        SERVICES_APPLY_LOCK: {parameter_arn(names[SERVICES_APPLY_LOCK_PLACEHOLDER])},
    }


def statement_resources(documents: dict[str, dict[str, Any]], key: tuple[str, str]) -> set[str]:
    """The resources of one statement, from a project user policy (by service) or the task execution policy."""
    service, sid = key
    return resources(documents[service if service.startswith("owner_") else f"healthcare_hai_prediction_{service}_policy"], sid)


def render_task_execution(directory: Path, names: dict[str, Any] | None = None, values: dict[str, str] | None = None) -> dict[str, Any]:
    """The task execution policy with monitoring on: the base template plus the one Grafana statement, joined under ``InjectNamedParameters``.

    The IAM stack attaches the Grafana statement as a separate policy and only while monitoring is on. The cases evaluate the largest grant, so the
    parameter checks cover all eleven names. ``check_monitoring_gate`` holds the base template to eight names and the monitoring template to three.
    """
    values = values or policy_cases.VALUES
    document = render_template((directory / "task_execution.json").read_text(encoding="utf-8"), values, names)
    monitoring = render_template((directory / "task_execution_monitoring.json").read_text(encoding="utf-8"), values, names)
    grant = next(statement for statement in document["Statement"] if statement["Sid"] == "InjectNamedParameters")
    grant["Resource"] = [*as_list(grant["Resource"]), *(resource for statement in monitoring["Statement"] for resource in as_list(statement["Resource"]))]
    return document


def with_task_execution(documents: dict[str, dict[str, Any]], names: dict[str, Any], directory: Path = OWNER_DIRECTORY) -> dict[str, dict[str, Any]]:
    """The documents with the task execution policy rendered from the same names, unless they already hold one."""
    if TASK_EXECUTION in documents:
        return documents
    return {**documents, TASK_EXECUTION: render_task_execution(directory, names)}


def check_monitoring_gate(directory: Path = OWNER_DIRECTORY) -> list[str]:
    """The base task execution template names no Grafana parameter, and the monitoring template names exactly the Grafana and the two exporter ones."""
    base = (directory / "task_execution.json").read_text(encoding="utf-8")
    monitoring = render_template((directory / "task_execution_monitoring.json").read_text(encoding="utf-8"), policy_cases.VALUES)
    problems = []
    if "GRAFANA" in base.upper():
        problems.append("the base task execution template names the Grafana parameter, so the IAM stack changes while monitoring is off")
    granted = {resource for statement in monitoring["Statement"] for resource in as_list(statement["Resource"])}
    wanted = {
        f"arn:aws:ssm:{policy_cases.R}:{policy_cases.A}:parameter/{policy_cases.PARAMETER_FOLDER}/{name}"
        for name in ("grafana_admin_password", "redis_exporter_password", "postgres_exporter_password")
    }
    if granted != wanted:
        problems.append(f"the monitoring template grants {sorted(granted)}, not exactly the Grafana and the two exporter parameters")
    if any(as_list(statement["Action"]) != ["ssm:GetParameters"] for statement in monitoring["Statement"]):
        problems.append("the monitoring template grants an action other than ssm:GetParameters")
    return problems


def difference(label: str, actual: set[str], expected: set[str]) -> list[str]:
    if actual == expected:
        return []
    return [f"{label}: extra {sorted(actual - expected)}, missing {sorted(expected - actual)}"]


def check_names(documents: dict[str, dict[str, Any]], variables: Path = VARIABLES) -> list[str]:
    """The names in the statements equal the Terraform variable defaults, and the defaults equal the owner's approved list.

    The parameter read set is the 17 project parameters and the write set the 16 managed ones, the same lists as ``read_parameter_names`` and
    ``managed_parameter_names`` in ``infra/iam/main.tf`` (its tests pin those). The sts policy grants the two lakehouse roles and the task execution
    policy injects nine of the managed parameters, each from its own variable, checked here with ``PROJECT_NAME`` set to a value that no variable
    default contains. The approved lists are written out in ``policy_cases``, not read from a file.
    """
    names = terraform_names(variables)
    documents = with_task_execution(documents, names)
    problems = check_monitoring_gate()
    for key, expected in expected_grants(names).items():
        problems += difference(f"{key[0]} {key[1]} against the variable defaults", statement_resources(documents, key), expected)
    folder = f"/{policy_cases.PARAMETER_FOLDER}/"
    approved: dict[str, set[str]] = {
        "SHARED_SECRET_NAME": set(policy_cases.SHARED_KEYS),
        "READ_PARAMETER_NAME": {folder + name for name in (*policy_cases.PARAMETERS, *policy_cases.READ_ONLY_PARAMETERS)},
        "MANAGED_PARAMETER_NAME": {folder + name for name in policy_cases.PARAMETERS},
    }
    for placeholder, name in zip(ROLE_PLACEHOLDERS, ("reader", "writer"), strict=True):
        approved[placeholder] = {f"{policy_cases.PARAMETER_FOLDER}_lakehouse_{name}"}
    for placeholder, name in zip(EXECUTION_PLACEHOLDERS, policy_cases.EXECUTION_PARAMETERS, strict=True):
        approved[placeholder] = {folder + name}
    for placeholder, name in zip(AWS_POLARIS_PLACEHOLDERS, policy_cases.AWS_POLARIS_PARAMETERS, strict=True):
        approved[placeholder] = {folder + name}
    for placeholder, name in zip(OPENMETADATA_PLACEHOLDERS, policy_cases.OPENMETADATA_PASSWORDS, strict=True):
        approved[placeholder] = {folder + name}
    approved[MLFLOW_READER_PLACEHOLDER] = {folder + policy_cases.MLFLOW_READER_PARAMETER}
    approved[HOST_LAUNCH_HOLD_PLACEHOLDER] = {folder + policy_cases.HOST_LAUNCH_HOLD}
    approved[SERVICES_APPLY_LOCK_PLACEHOLDER] = {folder + policy_cases.SERVICES_APPLY_LOCK}
    for placeholder, expected_names in approved.items():
        problems += difference(
            f"{placeholder} variable defaults against the approved list", {str(item) for item in as_list(names[placeholder])}, expected_names
        )
    return problems


def sentinel_names(real: dict[str, Any]) -> dict[str, Any]:
    """Names that appear in no file, in the shape of the real ones: two for each list, one for each single name."""

    def make(key: str, value: str, index: int = 0) -> str:
        return ("/sentinel_folder/" if value.startswith("/") else "sentinel_") + f"{key.lower()}_{index}"

    return {key: ([make(key, value[0], index) for index in (1, 2)] if isinstance(value, list) else make(key, value)) for key, value in real.items()}


def check_name_source(directory: Path = POLICY_DIRECTORY, owner_directory: Path = OWNER_DIRECTORY) -> list[str]:
    """Render the templates with names that are in no file: each name statement must hold exactly those, and no other statement names a parameter or secret.

    A template that lists a name itself, or builds one from ``PROJECT_NAME``, keeps it here, so a second source of names cannot hide behind the right values.
    """
    sentinel = sentinel_names(terraform_names())
    documents = with_task_execution(load_policies(directory, policy_cases.VALUES, names=sentinel), sentinel, owner_directory)
    expected = expected_grants(sentinel)
    problems = []
    for key, wanted in expected.items():
        problems += difference(f"{key[0]} {key[1]} against the injected names", statement_resources(documents, key), wanted)
    public = f"arn:aws:ssm:{policy_cases.R}::parameter/aws/service/ecs/*"
    granted = {
        resource
        for document in documents.values()
        for statement in document["Statement"]
        for resource in as_list(statement["Resource"])
        if ":parameter" in resource
    } - {public}
    allowed = (
        expected[("ssm", "ManageProjectParameters")]
        | expected[("ssm", "ReadAirflowAdminParameter")]
        | expected[INJECT]
        | expected[AWS_PAIRS]
        | expected[OPENMETADATA_PASSWORDS]
        | expected[MLFLOW_READER]
        | expected[HOST_LAUNCH_HOLD]
        | expected[SERVICES_APPLY_LOCK]
    )
    problems += difference("parameter resources of all policies against the injected names", granted, allowed)
    named_secrets = {
        resource
        for document in documents.values()
        for statement in document["Statement"]
        for resource in as_list(statement["Resource"])
        if ":secret:" in resource
    }
    problems += difference("secret resources of all policies against the injected names", named_secrets, expected[("secretsmanager", "ReadSharedApiKeys")])
    return problems


def check_roles(directory: Path = ROLE_DIRECTORY, variables: Path = VARIABLES, policies: Path = POLICY_DIRECTORY) -> list[str]:
    """The sts policy grants the two roles that the role-name variables create; the roles hold no S3 action the s3 policy lacks.

    The sts policy is rendered with ``PROJECT_NAME`` set to a value that the role-name defaults do not contain, so a role name built from it fails.
    """
    names = terraform_names(variables)
    real = load_policies(policies, policy_cases.VALUES, names=names)
    problems = difference("sts AssumeLakehouseRolesOnly against the role name variables", statement_resources(real, STS), expected_grants(names)[STS])
    held = allowed_actions([real["healthcare_hai_prediction_s3_policy"], real["healthcare_hai_prediction_s3content_policy"]])
    for name in ("reader", "writer"):
        text = (directory / f"{name}.json").read_text(encoding="utf-8")
        actions = {action for block in re.findall(r'"Action":\s*(\[[^\]]*\]|"[^"]*")', text) for action in re.findall(r'"([a-z0-9]+:[A-Za-z0-9*]+)"', block)}
        problems += [f"the {name} role holds {action}, which the project user's s3 policy does not grant" for action in sorted(actions - held)]
    return problems


def plant(text: str, old: str, new: str) -> str:
    """The text with one change; the planted text must occur once, or the defect would silently not be planted."""
    if text.count(old) != 1:
        raise RuntimeError(f"the planted text must occur once: {old}")
    return text.replace(old, new)


def name_defects(documents: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Plant defects in the names, the roles and their sources, one at a time, and record what the name checks report for each."""
    results: list[dict[str, Any]] = []

    def record(defect: str, found: list[str]) -> None:
        results.append({"defect": defect, "problems": len(found), "first_problem": found[0] if found else "", "caught": bool(found)})

    def drift(documents: dict[str, dict[str, Any]], service: str, sid: str, old: str, new: str) -> dict[str, dict[str, Any]]:
        mutated = copy.deepcopy(documents)
        statement = policy_cases.by_sid(mutated, service, sid)
        statement["Resource"] = [resource.replace(old, new) for resource in as_list(statement["Resource"])]
        return mutated

    def dropped(documents: dict[str, dict[str, Any]], service: str, sid: str, name: str) -> dict[str, dict[str, Any]]:
        mutated = copy.deepcopy(documents)
        statement = policy_cases.by_sid(mutated, service, sid)
        statement["Resource"] = [resource for resource in as_list(statement["Resource"]) if name not in resource]
        return mutated

    record(
        "a parameter name in the managed list drifts from its variable default",
        check_names(drift(documents, "ssm", "ManageProjectParameters", "redis_password", "redis_passwd")),
    )
    record(
        "another parameter name in the managed list drifts from its variable default",
        check_names(drift(documents, "ssm", "ManageProjectParameters", "postgres_password", "postgres_passwd")),
    )
    record("a managed parameter is missing from the managed list", check_names(dropped(documents, "ssm", "ManageProjectParameters", "redis_password")))
    record(
        "another managed parameter is missing from the managed list", check_names(dropped(documents, "ssm", "ManageProjectParameters", "airflow_fernet_key"))
    )
    record(
        "the Airflow administrator password is missing from its read grant",
        check_names(dropped(documents, "ssm", "ReadAirflowAdminParameter", "airflow_admin")),
    )
    record(
        "a catalog password is missing from its grant",
        check_names(dropped(documents, "ssm", policy_cases.OPENMETADATA_STATEMENT, "openmetadata_db_password")),
    )
    record(
        "a catalog password name in its grant drifts from its variable default",
        check_names(drift(documents, "ssm", policy_cases.OPENMETADATA_STATEMENT, "openmetadata_admin_password", "openmetadata_admin_passwd")),
    )
    record(
        "the registry reader password is missing from its grant",
        check_names(dropped(documents, "ssm", policy_cases.MLFLOW_READER_STATEMENT, "mlflow_metadata_reader_password")),
    )
    record(
        "the registry reader password name in its grant drifts from its variable default",
        check_names(drift(documents, "ssm", policy_cases.MLFLOW_READER_STATEMENT, "mlflow_metadata_reader_password", "mlflow_metadata_reader_passwd")),
    )
    record("a shared API key is missing from the Secrets Manager grant", check_names(dropped(documents, "secretsmanager", "ReadSharedApiKeys", "jev_api_key")))
    record(
        "a shared API key name drifts from its variable default", check_names(drift(documents, "secretsmanager", "ReadSharedApiKeys", "hud_api_key", "hud_key"))
    )
    with tempfile.TemporaryDirectory(prefix="policy_name_defects_") as scratch:
        root = Path(scratch)
        original = VARIABLES.read_text(encoding="utf-8")
        for sibling in (*secret_store.OPENMETADATA_FILES, *secret_store.FEATURES_PAIR_FILES, *secret_store.LAUNCH_HOLD_FILES):
            shutil.copy(VARIABLES.parent / sibling, root / sibling)

        def changed_variables(old: str, new: str, label: str) -> Path:
            path = root / f"{label}.tf"
            path.write_text(plant(original, old, new), encoding="utf-8")
            return path

        parameter_drift = changed_variables('"/healthcare_hai_prediction/redis_password"', '"/healthcare_hai_prediction/redis_passwd"', "parameter_drift")
        record(
            "a variable default drifts: the policy follows it but the approved list does not",
            check_names(load_policies(POLICY_DIRECTORY, policy_cases.VALUES, names=terraform_names(parameter_drift)), parameter_drift),
        )
        admin_drift = changed_variables('"/healthcare_hai_prediction/airflow_admin"', '"/healthcare_hai_prediction/airflow_admin_renamed"', "admin_drift")
        record(
            "the Airflow administrator password is renamed and written as a managed parameter",
            check_names(load_policies(POLICY_DIRECTORY, policy_cases.VALUES, names=terraform_names(admin_drift)), admin_drift),
        )
        role_drift = changed_variables('"healthcare_hai_prediction_lakehouse_writer"', '"healthcare_hai_prediction_lakehouse_writer_two"', "role_drift")
        record(
            "a role-name variable default changes: the sts policy follows it but the approved role does not",
            check_names(load_policies(POLICY_DIRECTORY, policy_cases.VALUES, names=terraform_names(role_drift)), role_drift),
        )

        def copied(label: str) -> Path:
            target = root / label
            shutil.copytree(POLICY_DIRECTORY, target)
            return target

        literal = copied("literal_names")
        template = literal / "healthcare_hai_prediction_ssm_policy.json"
        names = terraform_names()["MANAGED_PARAMETER_NAME"]
        placeholder = '"arn:aws:ssm:${AWS_REGION}:${AWS_ACCOUNT_ID}:parameter${MANAGED_PARAMETER_NAME}"'
        listed = ",\n        ".join(f'"arn:aws:ssm:${{AWS_REGION}}:${{AWS_ACCOUNT_ID}}:parameter{name}"' for name in names)
        template.write_text(plant(template.read_text(encoding="utf-8"), placeholder, listed), encoding="utf-8")
        same_values = check_names(load_policies(literal, policy_cases.VALUES))
        record("a template lists the parameter names itself, right today (only the injected names show it)", check_name_source(literal))
        results[-1]["right_values_pass_the_names_check"] = not same_values
        drifted = copied("literal_drift")
        template = drifted / "healthcare_hai_prediction_ssm_policy.json"
        template.write_text(template.read_text(encoding="utf-8").replace(placeholder, listed.replace("redis_password", "redis_passwd")), encoding="utf-8")
        record("a template lists the parameter names itself and one has drifted", check_names(load_policies(drifted, policy_cases.VALUES)))
        extra = copied("extra_statement")
        template = extra / "healthcare_hai_prediction_ssm_policy.json"
        statement = {
            "Sid": "ReadOneMoreParameter",
            "Effect": "Allow",
            "Action": ["ssm:GetParameter"],
            "Resource": ["arn:aws:ssm:${AWS_REGION}:${AWS_ACCOUNT_ID}:parameter/other_folder/token"],
        }
        document = json.loads(template.read_text(encoding="utf-8"))
        document["Statement"].append(statement)
        template.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
        record("a statement outside the three names one more parameter", check_name_source(extra))
        names_now = terraform_names()
        real_values = {**policy_cases.VALUES, "PROJECT_NAME": "healthcare_hai_prediction"}

        def real_sts(directory: Path) -> set[str]:
            return statement_resources(load_policies(directory, real_values, names=names_now), STS)

        sts = copied("role_names")
        template = sts / "healthcare_hai_prediction_sts_policy.json"
        template.write_text(plant(template.read_text(encoding="utf-8"), "${LAKEHOUSE_READER_ROLE_NAME}", "${PROJECT_NAME}_lakehouse_viewer"), encoding="utf-8")
        record("the sts policy names a lakehouse role the stack does not create", check_roles(policies=sts))
        hard = copied("sts_project_name")
        template = hard / "healthcare_hai_prediction_sts_policy.json"
        template.write_text(plant(template.read_text(encoding="utf-8"), "${LAKEHOUSE_WRITER_ROLE_NAME}", "${PROJECT_NAME}_lakehouse_writer"), encoding="utf-8")
        record("an sts role name is built from PROJECT_NAME, right for the real project name only", check_roles(policies=hard))
        results[-1]["identical_with_the_real_project_name"] = not difference("sts", real_sts(hard), expected_grants(names_now)[STS])
        results[-1]["caught_by_the_name_source_check"] = bool(check_name_source(hard))
        owner = root / "owner_policies"
        shutil.copytree(OWNER_DIRECTORY, owner)
        template = owner / "task_execution.json"
        original_owner = template.read_text(encoding="utf-8")
        template.write_text(plant(original_owner, "parameter${POSTGRES_PASSWORD_NAME}", "parameter/${PROJECT_NAME}/postgres_password"), encoding="utf-8")
        built = render_task_execution(owner)
        record(
            "a task execution parameter is built from PROJECT_NAME, right for the real project name only",
            check_names({**documents, TASK_EXECUTION: built}),
        )
        real_owner = render_task_execution(owner, names_now, real_values)
        results[-1]["identical_with_the_real_project_name"] = not difference(
            "exec", statement_resources({TASK_EXECUTION: real_owner}, INJECT), expected_grants(names_now)[INJECT]
        )
        results[-1]["caught_by_the_name_source_check"] = bool(check_name_source(owner_directory=owner))
        template.write_text(plant(original_owner, "parameter${REDIS_PASSWORD_NAME}", "parameter/healthcare_hai_prediction/redis_password"), encoding="utf-8")
        record("a task execution parameter is written out in the template (right today)", check_name_source(owner_directory=owner))
        template.write_text(plant(original_owner, "parameter${REDIS_PASSWORD_NAME}", "parameter/healthcare_hai_prediction/redis_passwd"), encoding="utf-8")
        built = render_task_execution(owner)
        record("a task execution parameter is written out in the template and has drifted", check_names({**documents, TASK_EXECUTION: built}))
        template.write_text(
            plant(
                original_owner,
                'parameter${POLARIS_ROOT_SECRET_NAME}"',
                'parameter${POLARIS_ROOT_SECRET_NAME}",\n        "arn:aws:ssm:${AWS_REGION}:${AWS_ACCOUNT_ID}:parameter${GRAFANA_ADMIN_PASSWORD_NAME}"',
            ),
            encoding="utf-8",
        )
        record("the Grafana password is back in the base task execution template", check_monitoring_gate(owner))
        template.write_text(original_owner, encoding="utf-8")
        widened = root / "role_policies"
        shutil.copytree(ROLE_DIRECTORY, widened)
        writer = widened / "writer.json"
        text = writer.read_text(encoding="utf-8")
        writer.write_text(plant(text, '"s3:ListMultipartUploadParts"', '"s3:ListMultipartUploadParts",\n        "s3:PutObjectAcl"'), encoding="utf-8")
        record("a lakehouse role holds an S3 action that the project user's s3 policy lacks", check_roles(directory=widened))
        # A boundary that fits the one old fixture (a 25 character project name, a 51 character bucket) and not the longest names the variables accept.
        padded = root / "padded_boundary"
        padded.mkdir()
        template = BOUNDARY_DIRECTORY / DELIVERY_BOUNDARY_FILE
        document = json.loads(template.read_text(encoding="utf-8"))
        room = MAX_POLICY_CHARACTERS - non_whitespace_length(render_template(json.dumps(document), LONGEST_VALUES)) - 150
        document["Statement"].append({"Sid": "Padding", "Effect": "Deny", "Action": "sns:Publish", "Resource": "x" * room})
        (padded / DELIVERY_BOUNDARY_FILE).write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
        record("a boundary fits the old fixture but is over the limit at the longest names the variables accept", check_boundary_sizes(padded))
        # The same plant in the deploy boundary, which has its own size to keep.
        padded_deploy = root / "padded_deploy_boundary"
        padded_deploy.mkdir()
        document = json.loads((BOUNDARY_DIRECTORY / DEPLOY_BOUNDARY_FILE).read_text(encoding="utf-8"))
        room = MAX_POLICY_CHARACTERS - non_whitespace_length(render_template(json.dumps(document), LONGEST_VALUES)) - 150
        document["Statement"].append({"Sid": "Padding", "Effect": "Deny", "Action": "sns:Publish", "Resource": "x" * room})
        (padded_deploy / DEPLOY_BOUNDARY_FILE).write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
        record("a deploy boundary fits the old fixture but is over the limit at the longest names the variables accept", check_boundary_sizes(padded_deploy))
        results[-1]["missed_by_the_longest_fixture"] = not check_sizes(padded, values=LONGEST_VALUES)
        # The project ECS policy with a statement that fits the 25 character fixture and passes the limit at the longest names, in either environment.
        padded_ecs = root / "padded_ecs_policy"
        padded_ecs.mkdir()
        document = json.loads((POLICY_DIRECTORY / ECS_POLICY_FILE).read_text(encoding="utf-8"))
        document["Statement"].append({"Sid": "Padding", "Effect": "Deny", "Action": "sns:Publish", "Resource": ""})
        empty = non_whitespace_length(render_template(json.dumps(document), LONGEST_VALUES, check_size=False))
        document["Statement"][-1]["Resource"] = "x" * (MAX_POLICY_CHARACTERS - empty - 100)
        (padded_ecs / ECS_POLICY_FILE).write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
        record("the project ECS policy fits the old fixture but is over the limit at the longest names the variables accept", check_ecs_policy_size(padded_ecs))
        results[-1]["missed_by_the_longest_fixture"] = not check_sizes(policy_directory=padded_ecs, values=LONGEST_VALUES)
        oidc = root / "github_oidc.tf"
        original_oidc = GITHUB_OIDC.read_text(encoding="utf-8")
        oidc.write_text(
            plant(
                original_oidc,
                "    terraform_plan = {\n      subjects",
                '    terraform_apply = {\n      subjects    = []\n      description = "x"\n    }\n    terraform_plan = {\n      subjects',
            ),
            encoding="utf-8",
        )
        record("a Terraform apply role is back among the delivery roles", check_delivery_roles(oidc))
        oidc.write_text(
            original_oidc
            + '\nresource "aws_iam_role_policy_attachment" "github_extra" {\n  role       = aws_iam_role.github["deploy"].name\n  policy_arn = "x"\n}\n',
            encoding="utf-8",
        )
        record("a policy is attached to a delivery role", check_delivery_roles(oidc))
    return results


def check_sizes(boundary_directory: Path = BOUNDARY_DIRECTORY, policy_directory: Path = POLICY_DIRECTORY, values: Mapping[str, str] | None = None) -> list[str]:
    """Each project user policy and the boundary, rendered with the longest names the variables accept, stay under the managed policy limit.

    ``values`` replaces those names; a planted defect passes ``LONGEST_VALUES``, the one older fixture, to show that it would have missed the defect.
    """
    values = name_bounds() if values is None else values
    rendered = {
        path.stem: render_template(path.read_text(encoding="utf-8"), values, check_size=False)
        for directory in (policy_directory, boundary_directory)
        for path in sorted(directory.glob("*.json"))
    }
    return [
        f"{name}: {non_whitespace_length(document)} characters over the {MAX_POLICY_CHARACTERS} limit"
        for name, document in rendered.items()
        if non_whitespace_length(document) > MAX_POLICY_CHARACTERS
    ]


BASELINE_S3_POLICY = REPO_ROOT / "tests" / "fixtures" / "healthcare_hai_prediction_s3_policy_3852222.json"
S3_SPLIT = ("healthcare_hai_prediction_s3_policy", "healthcare_hai_prediction_s3content_policy")


def baseline_documents(documents: dict[str, dict[str, Any]], baseline: Path = BASELINE_S3_POLICY) -> dict[str, dict[str, Any]]:
    """The documents with the one S3 policy of commit 3852222 in place of the S3 policy and the single-copy policy that replaced it."""
    old = {name: document for name, document in documents.items() if name != S3_SPLIT[1]}
    old[S3_SPLIT[0]] = render_template(baseline.read_text(encoding="utf-8"), policy_cases.VALUES, check_size=False)
    return old


def check_same_decisions_as_baseline(documents: dict[str, dict[str, Any]], cases: list[policy_cases.Case], baseline: Path = BASELINE_S3_POLICY) -> list[str]:
    """The split S3 policies give the same effect (allow, explicit deny or implicit deny) as the one policy of commit 3852222 did, for every project user
    case and for a request built from each action and resource of every statement of either version."""
    old = baseline_documents(documents, baseline)
    probes = [case for case in cases if case.principal == "user"]
    for version, source in (("new", documents), ("old", old)):
        for name in S3_SPLIT:
            if name in source:
                for statement in source[name]["Statement"]:
                    probes += [Case(f"{version} {statement['Sid']} {item.action} {item.resource}", item, True) for item in coverage_requests(statement, {})]
    held_new, held_old = policy_cases.principals(documents)["user"], policy_cases.principals(old)["user"]
    return [
        f"{case.label}: {decide(held_new, case.request).effect} now, {decide(held_old, case.request).effect} before"
        for case in probes
        if decide(held_new, case.request).effect != decide(held_old, case.request).effect
    ]


def element_items(statement: Mapping[str, Any], element: str) -> list[tuple[str, Any]]:
    """The statement's ``Action`` or ``Resource`` items one by one; a ``Not`` list stays whole, because splitting it would change what it means."""
    if f"Not{element}" in statement:
        return [(f"Not{element}", sorted(as_list(statement[f"Not{element}"])))]
    return [(element, item) for item in as_list(statement[element])]


def statement_rows(documents: Iterable[Mapping[str, Any]]) -> set[str]:
    """One row for each version, effect, action, resource and condition of the statements, in a normal form that ignores identifiers, order and the
    scalar or list spelling."""
    named = ("Sid", "Effect", "Action", "NotAction", "Resource", "NotResource", "Condition")
    rows = set()
    for document in documents:
        for statement in document["Statement"]:
            condition = {
                operator: {key: sorted(str(value) for value in as_list(values)) for key, values in keys.items()}
                for operator, keys in statement.get("Condition", {}).items()
            }
            other = {key: value for key, value in statement.items() if key not in named}
            for action in element_items(statement, "Action"):
                for resource in element_items(statement, "Resource"):
                    rows.add(json.dumps([document.get("Version"), statement["Effect"], action, resource, condition, other], sort_keys=True))
    return rows


def check_same_rows_as_baseline(documents: dict[str, dict[str, Any]], baseline: Path = BASELINE_S3_POLICY) -> list[str]:
    """The split S3 policies hold the same effect, action, resource and condition rows as the one policy of commit 3852222. The request cases cannot see a
    condition on a key that no case sends, such as one added to a deny with ``BoolIfExists``; the rows can."""
    now = statement_rows(documents[name] for name in S3_SPLIT if name in documents)
    before = statement_rows([baseline_documents(documents, baseline)[S3_SPLIT[0]]])
    return [f"a row only in the split S3 policies: {row}" for row in sorted(now - before)] + [
        f"a row only in the S3 policy of commit 3852222: {row}" for row in sorted(before - now)
    ]


def check_cases_repeat(operations: dict[str, list[Any]]) -> list[str]:
    """A second call of the case generators yields the same cases as the first: a module-level generator is spent after one pass."""
    first = [case.label for case in policy_cases.all_cases(operations)]
    second = [case.label for case in policy_cases.all_cases(operations)]
    return [] if first == second else [f"the case generators yield {len(first)} cases on the first call and {len(second)} on the second"]


def name_bounds(variables: Path = VARIABLES) -> dict[str, str]:
    """The longest values the variable validations of the IAM stack accept, as placeholder values of that length.

    A boundary policy grows with the length of these names and with nothing else, so one rendering at the bounds is its largest size. The project name
    is capped so that the longest role name fits the 64 characters of an IAM role name, the bucket name by the S3 limit and the region code by its own
    validation. ``infra/iam/github_oidc.tf`` measures the same names at plan time.
    """
    text = variables.read_text(encoding="utf-8")

    def block(name: str) -> str:
        found = re.search(rf'variable "{name}" \{{.*?^\}}', text, re.MULTILINE | re.DOTALL)
        if found is None:
            raise RuntimeError(f"variable {name} is not found in {variables.name}")
        return found.group(0)

    def maximum(name: str, pattern: str, extra: int) -> int:
        found = re.search(pattern, block(name))
        if found is None:
            raise RuntimeError(f"the length bound of {name} is not found in {variables.name}")
        return int(found.group(1)) + extra

    return {
        "AWS_REGION": "r" * maximum("aws_region", r"length\(var\.aws_region\) <= (\d+)", 0),
        "AWS_ACCOUNT_ID": "9" * 12,
        "PROJECT_NAME": "p" * maximum("project_name", r"\{2,(\d+)\}", 1),
        "ENVIRONMENT": "prod",
        "DATA_BUCKET_NAME": "b" * maximum("data_bucket_name", r"\{1,(\d+)\}", 2),
    }


def boundary_sizes(directory: Path = BOUNDARY_DIRECTORY, variables: Path = VARIABLES) -> dict[str, int]:
    """The characters of each boundary policy that IAM counts, rendered with the longest names the variables accept."""
    bounds = name_bounds(variables)
    return {
        path.stem: non_whitespace_length(render_template(path.read_text(encoding="utf-8"), bounds, check_size=False))
        for path in sorted(directory.glob("*.json"))
    }


def check_boundary_sizes(directory: Path = BOUNDARY_DIRECTORY, variables: Path = VARIABLES) -> list[str]:
    """Each boundary policy stays under the managed policy limit at the supported name bounds, not only for one fixture."""
    bounds = name_bounds(variables)
    description = ", ".join(f"{key.lower()} {len(value)}" for key, value in bounds.items() if key != "ENVIRONMENT")
    return [
        f"{name}: {size} characters over the {MAX_POLICY_CHARACTERS} limit at the supported name bounds ({description}, prod)"
        for name, size in boundary_sizes(directory, variables).items()
        if size > MAX_POLICY_CHARACTERS
    ]


def ecs_policy_sizes(directory: Path = POLICY_DIRECTORY, variables: Path = VARIABLES) -> dict[str, int]:
    """The characters of the project ECS policy that IAM counts, rendered with the longest names the variables accept, for each environment."""
    bounds = name_bounds(variables)
    text = (directory / ECS_POLICY_FILE).read_text(encoding="utf-8")
    return {
        environment: non_whitespace_length(render_template(text, {**bounds, "ENVIRONMENT": environment}, check_size=False)) for environment in ECS_ENVIRONMENTS
    }


def check_ecs_policy_size(directory: Path = POLICY_DIRECTORY, variables: Path = VARIABLES) -> list[str]:
    """The project ECS policy stays under the managed policy limit at the supported name bounds in each environment, not only for one fixture."""
    bounds = name_bounds(variables)
    description = ", ".join(f"{key.lower()} {len(value)}" for key, value in bounds.items() if key != "ENVIRONMENT")
    return [
        f"{ECS_POLICY_FILE} ({environment}): {size} characters over the {MAX_POLICY_CHARACTERS} limit at the supported name bounds ({description})"
        for environment, size in ecs_policy_sizes(directory, variables).items()
        if size > MAX_POLICY_CHARACTERS
    ]


def run_suite(output: Path) -> dict[str, Any]:
    """Evaluate the shipped policies, then every planted defect, and return the report."""
    started = time.perf_counter()
    operations = policy_cases.approved_requests()
    documents = load_all()
    cases = [*policy_cases.all_cases(operations), *policy_cases.coverage_cases(documents)]
    failures = evaluate_cases(documents, cases)
    context_checks = [
        {"label": label, "passed": dict(item.context) == expected, "expected": expected, "observed": dict(item.context)}
        for label, item, expected in policy_cases.request_context_cases()
    ]
    problems = (
        check_inventory(documents, operations)
        + check_sizes()
        + check_cases_repeat(operations)
        + check_same_decisions_as_baseline(documents, cases)
        + check_same_rows_as_baseline(documents)
        + check_boundary_sizes()
        + check_ecs_policy_size()
        + check_names(documents)
        + check_name_source()
        + check_roles()
        + check_delivery_roles()
    )
    name_checks = name_defects(documents)
    # The comparison with the old one-file policy must see a lost deny, a lost allow, a widened resource and a changed condition of the split policies.
    split_defects = {}
    for description, edit in {
        "the percent sign deny is lost": lambda copy_: policy_cases.drop(copy_, "s3content", "DenyPercentSignInSingleCopyKeys"),
        "the single-copy read is lost": lambda copy_: policy_cases.drop(copy_, "s3content", "ReadSingleCopyContentObjects"),
        "the percent sign deny applies only with the if-none-match header": lambda copy_: policy_cases.by_sid(
            copy_, "s3content", "DenyPercentSignInSingleCopyKeys"
        ).update(Condition={"Null": {"s3:if-none-match": "false"}}),
        "a single-copy read widens to the bucket": lambda copy_: policy_cases.by_sid(copy_, "s3content", "ReadSingleCopyContentObjects").update(
            Resource=f"arn:aws:s3:::{policy_cases.B}/*"
        ),
        "the percent sign deny applies only without secure transport": lambda copy_: policy_cases.by_sid(
            copy_, "s3content", "DenyPercentSignInSingleCopyKeys"
        ).update(Condition={"BoolIfExists": {"aws:SecureTransport": "false"}}),
    }.items():
        changed = copy.deepcopy(documents)
        edit(changed)
        split_defects[description] = bool(check_same_decisions_as_baseline(changed, cases) or check_same_rows_as_baseline(changed))
    defects = []
    for description, (label_prefix, mutation) in policy_cases.planted_defects().items():
        mutated = copy.deepcopy(documents)
        mutation(mutated)
        caught = evaluate_cases(mutated, cases)
        inventory = check_inventory(mutated, operations)
        intended = [item["label"] for item in caught if item["label"].startswith(label_prefix)]
        defects.append(
            {
                "defect": description,
                "intended_case_prefix": label_prefix,
                "cases_failed": len(caught),
                "inventory_problems": len(inventory),
                "caught_by_intended_case": bool(intended),
                "intended_failing_cases": intended,
                "first_failing_cases": [item["label"] for item in caught[:3]],
                "caught": bool(intended),
            }
        )
    with tempfile.TemporaryDirectory(prefix="policy_script_defects_") as scratch:
        script_report = run_script_defects(Path(scratch))
    scripts_ok = script_report["baseline_passed"] and all(item["caught"] for item in script_report["defects"])
    names_ok = all(item["caught"] for item in name_checks) and all(
        item.get("right_values_pass_the_names_check", True)
        and item.get("identical_with_the_real_project_name", True)
        and item.get("caught_by_the_name_source_check", True)
        and item.get("missed_by_the_longest_fixture", True)
        for item in name_checks
    )
    passed = (
        all(split_defects.values())
        and not failures
        and not problems
        and all(item["caught"] for item in defects)
        and names_ok
        and scripts_ok
        and all(item["passed"] for item in context_checks)
    )
    status = "passed" if passed else "failed"
    report = {
        "schema_version": 1,
        "scope": "per_service_iam_policies_offline",
        "status": status,
        "live_aws_tested": False,
        "started_at_utc": datetime.now(UTC).isoformat(),
        "code": code_revision(),
        "repeat_command": [".venv/bin/python", "-m", "scripts.infrastructure.run_policy_e2e", "--output-directory", "<NEW_EVIDENCE_DIRECTORY>"],
        "substituted_values": policy_cases.VALUES,
        "policy_sha256": {path.name: sha256(path.read_bytes()) for path in sorted(POLICY_DIRECTORY.glob("*_policy.json"))},
        "owner_policy_sha256": {path.name: sha256(path.read_bytes()) for path in sorted(OWNER_DIRECTORY.glob("*.json"))},
        "policies": {
            name: {"statements": len(document["Statement"]), "non_whitespace_characters": non_whitespace_length(document)}
            for name, document in documents.items()
        },
        "cases": {"total": len(cases), "allowed_expected": sum(case.allowed for case in cases), "refused_expected": sum(not case.allowed for case in cases)},
        "failures": failures,
        "request_context_checks": context_checks,
        "inventory_and_size_problems": problems,
        "boundary_sizes_at_the_name_bounds": {
            "limit": MAX_POLICY_CHARACTERS,
            "names": {key: len(value) for key, value in name_bounds().items()},
            "characters": boundary_sizes(),
        },
        "ecs_policy_sizes_at_the_name_bounds": {"limit": MAX_POLICY_CHARACTERS, "characters": ecs_policy_sizes()},
        "planted_defects": defects,
        "planted_name_defects": name_checks,
        "baseline_comparison_defects_caught": split_defects,
        "script_tests": script_report,
        "seconds": round(time.perf_counter() - started, 2),
        "limits": (
            "Policy evaluation is modeled offline. RunTask context keys follow AWS documentation. "
            "Real AWS authorization, propagated-tag behavior and Terraform's requests are untested."
        ),
    }
    (output / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return report


def main() -> None:
    """Run the suite and write the report to a new directory."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-directory", type=Path, required=True, help="New directory for the report; an existing path is refused.")
    arguments = parser.parse_args()
    output = arguments.output_directory.expanduser().absolute()
    try:
        output.mkdir(mode=0o700, parents=True, exist_ok=False)
    except FileExistsError:
        parser.error("Output directory already exists; choose a new directory.")
    report = run_suite(output)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    logger = logging.getLogger(__name__)
    logger.info(
        "event=policy_e2e status=%s cases=%s failures=%s problems=%s defects_caught=%s/%s",
        report["status"],
        report["cases"]["total"],
        len(report["failures"]),
        len(report["inventory_and_size_problems"]),
        sum(item["caught"] for item in report["planted_defects"]),
        len(report["planted_defects"]),
    )
    for item in report["failures"][:20]:
        logger.error("failed case: %s -> %s %s", item["label"], item["effect"], item["statements"])
    for item in report["request_context_checks"]:
        if not item["passed"]:
            logger.error("request context differs from AWS documentation: %s", item["label"])
    for problem in report["inventory_and_size_problems"][:20]:
        logger.error("problem: %s", problem)
    for item in report["planted_defects"]:
        if not item["caught"]:
            logger.error("planted defect not caught: %s", item["defect"])
    for item in report["planted_name_defects"]:
        if not item["caught"]:
            logger.error("planted name defect not caught: %s", item["defect"])
    scripts = report["script_tests"]
    logger.info(
        "event=policy_script_tests baseline_passed=%s defects_caught=%s/%s",
        scripts["baseline_passed"],
        sum(item["caught"] for item in scripts["defects"]),
        len(scripts["defects"]),
    )
    for item in scripts["defects"]:
        if not item["caught"]:
            logger.error("planted script defect not caught: %s %s", item["defect"], item.get("problem", ""))
    if report["status"] != "passed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
