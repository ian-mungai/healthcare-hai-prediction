"""Evaluate the rendered per-service IAM policies against the approved list, plant defects in them and record what each defect breaks.

Offline: no AWS call, no credentials. The report is written to a new directory.
"""

from __future__ import annotations

import argparse
import copy
import functools
import hashlib
import json
import logging
import re
import shutil
import time
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from functools import cache
from pathlib import Path
from typing import Any

from infra.iam.scripts.render_policy import MAX_POLICY_CHARACTERS, boundary_names, non_whitespace_length, stack_inputs, template_service
from infra.iam.scripts.render_policy import render_template as render_with_names
from scripts.command_flags import Once
from scripts.infrastructure import policy_cases, role_boundary_checks, role_boundary_shards, secret_store
from scripts.infrastructure.bronze_policy_cases import INVENTORY_COLLECTIONS
from scripts.infrastructure.phase_timer import PhaseTimer
from scripts.infrastructure.policy_cases import Case, coverage_requests
from scripts.infrastructure.policy_evaluator import (
    POLICY_VARIABLE,
    Decision,
    Request,
    allowed_actions,
    as_list,
    decide,
    decide_bounded,
    glob_match,
    load_policies,
    merged_context,
)
from scripts.infrastructure.policy_script_defects import default_workers, run_script_defects
from scripts.infrastructure.policy_script_defects import passed as script_defects_passed
from scripts.infrastructure.policy_workspace import temporary_workspace
from scripts.infrastructure.terraform_eval import TerraformError, console_json, console_values, copy_stack, initialize, initialized_iam_stack, variable_values
from scripts.process import run_command
from scripts.project_names import DEFAULT_PROJECT, for_project

REPO_ROOT = Path(__file__).resolve().parents[2]


@functools.cache
def evaluated_names(values: tuple[tuple[str, str], ...]) -> dict[str, Any]:
    """The boundary names that Terraform evaluates for these values in an initialized copy of the IAM stack, once for each set of values."""
    return dict(boundary_names(dict(values), initialized_iam_stack()))


def moved(value: Any, project: str) -> Any:
    """An evaluated value with each name of the committed project moved to ``project``, the keys and items of a map or a list included."""
    if isinstance(value, dict):
        return {for_project(key, project): moved(item, project) for key, item in value.items()}
    if isinstance(value, list):
        return [moved(item, project) for item in value]
    return for_project(value, project) if isinstance(value, str) else value


@functools.cache
def stack_values(stack: Path, project: str = policy_cases.P) -> dict[str, Any]:
    """What the E2E takes from the Terraform configuration, evaluated by Terraform in an initialized copy of the IAM stack folder ``stack``.

    These are the lakehouse role prefixes, the bronze namespaces, the keys of the delivery roles, the supported environments and the value of every
    input variable, with the names of ``project`` as the settings give them. No script reads Terraform source: a name that is written with an escape, a comment
    or an expression is the value that Terraform evaluates.
    """
    found = console_values(
        stack,
        {
            "read_prefixes": "local.lakehouse_read_prefixes",
            "write_prefixes": "local.lakehouse_write_prefixes",
            "bronze_namespaces": "local.bronze_namespaces",
            "delivery_roles": "keys(local.github_roles)",
            "environments": "local.supported_environments",
            "parameter_names": "local.project_parameter_names",
            "parameter_prefixes": "local.project_parameter_prefixes",
        },
        role_boundary_checks.STACK_VARIABLES,
    )
    return dict(moved({**found, "variables": variable_values(stack, role_boundary_checks.STACK_VARIABLES)}, project))


# The inputs that name a parameter or a secret outside the managed names. The project user's policies do not grant the drift MLflow admin password or the
# pseudonym key prefix: task roles read them and the plan test decides those grants. The project user reads the metadata reader password through its own
# placeholder (OPENMETADATA_VARIABLES in SINGLE_NAME_VARIABLES, placed before this list is read), so it is never a managed name either.
NOT_THE_PROJECT_USERS = ("drift_mlflow_admin_password_name", "mlflow_metadata_reader_password_name", "pseudonym_key_prefix")
SINGLE_NAME_VARIABLES = (
    *secret_store.ROLE_VARIABLES,
    *secret_store.AWS_POLARIS_VARIABLES,
    *secret_store.OPENMETADATA_VARIABLES,
    *secret_store.LAUNCH_HOLD_VARIABLES,
    *secret_store.FEATURES_PAIR_VARIABLES,
    secret_store.DOCKER_READ_NAME_VARIABLE,
)


def project_names(stack: Path | None = None, project: str = policy_cases.P) -> dict[str, Any]:
    """The names that the project user's policy templates take, by placeholder, from the input variables as Terraform evaluates them in ``stack``.

    ``SHARED_SECRET_NAME`` is the five shared secrets (four API keys and the Docker read token), ``READ_PARAMETER_NAME`` and
    ``MANAGED_PARAMETER_NAME`` the project parameters that the user may read and put, and each other placeholder is one input variable in upper case. A name
    input that this list and ``NOT_THE_PROJECT_USERS`` do not place is a managed name, so ``check_names`` compares it with the approved list.
    """
    variables, folder = stack_values(stack or initialized_iam_stack(), project)["variables"], f"/{project}/"
    strings = {name: value for name, value in variables.items() if isinstance(value, str)}
    named = {
        name: value for name, value in strings.items() if name in SINGLE_NAME_VARIABLES or (value.startswith(folder) and name not in NOT_THE_PROJECT_USERS)
    }
    managed = sorted(
        value
        for name, value in named.items()
        if value.startswith(folder) and name not in (*secret_store.READ_ONLY_VARIABLES, *secret_store.AWS_POLARIS_VARIABLES, *SINGLE_NAME_VARIABLES)
    )
    return {
        "SHARED_SECRET_NAME": sorted(strings[name] for name in secret_store.SHARED_VARIABLES),
        "API_KEY_SECRET_NAME": sorted(strings[name] for name in secret_store.API_KEY_VARIABLES),
        "READ_PARAMETER_NAME": sorted([*(strings[name] for name in secret_store.READ_ONLY_VARIABLES), *managed]),
        "MANAGED_PARAMETER_NAME": managed,
        **{name.upper(): value for name, value in named.items()},
        # The folder that the one parameter grant covers (the project folder of every managed name) and the names with explicit denies.
        "PARAMETER_FOLDER_NAME": folder.removesuffix("/"),
        "PSEUDONYM_KEY_PREFIX": strings[secret_store.PSEUDONYM_PREFIX_VARIABLE],
        "OPENMETADATA_BOT_LINEAGE_TOKEN_NAME": variables[secret_store.BOT_TOKEN_VARIABLE]["lineage"],
        "OPENMETADATA_BOT_INGESTION_TOKEN_NAME": variables[secret_store.BOT_TOKEN_VARIABLE]["ingestion"],
    }


def render_template(text: str, values: dict[str, str], names: dict[str, Any] | None = None, *, check_size: bool = True) -> dict[str, Any]:
    """``render_policy.render_template`` with the names that Terraform evaluates: the boundary names for a boundary template, else the project names."""
    if names is None:
        names = evaluated_names(tuple(sorted(values.items()))) if "${BOUNDARY_" in text else project_names(project=values["PROJECT_NAME"])
    return render_with_names(text, values, names, check_size=check_size)


POLICY_DIRECTORY = REPO_ROOT / "infra" / "iam" / "policies"
OWNER_DIRECTORY = REPO_ROOT / "infra" / "iam" / "owner_policies"
ROLE_DIRECTORY = REPO_ROOT / "infra" / "iam" / "role_policies"
# Outside ``policies/``: the group tooling attaches every file there, and the administrator attaches these at bootstrap.
BOUNDARY_DIRECTORY = REPO_ROOT / "infra" / "iam" / "boundary"
BOUNDARY_FILE = "healthcare_hai_prediction_role_boundary_policy.json"
# The other family boundaries of the project roles, by their key in the documents (infra/iam/project_boundaries.tf).
FAMILY_BOUNDARY_FILES = {
    policy_cases.HOST_BOUNDARY: "healthcare_hai_prediction_host_boundary_policy.json",
    policy_cases.LAUNCH_BOUNDARY: "healthcare_hai_prediction_launch_boundary_policy.json",
    policy_cases.CATALOG_BOUNDARY: "healthcare_hai_prediction_catalog_boundary_policy.json",
    policy_cases.INGEST_BOUNDARY: "healthcare_hai_prediction_ingest_boundary_policy.json",
}
DELIVERY_BOUNDARY_FILE = "healthcare_hai_prediction_delivery_boundary_policy.json"
DEPLOY_BOUNDARY_FILE = "healthcare_hai_prediction_deploy_boundary_policy.json"
CODE_STAGING_BOUNDARY_FILE = "healthcare_hai_prediction_code_staging_boundary_policy.json"
ECS_POLICY_FILE = "healthcare_hai_prediction_ecs_policy.json"
SSM_POLICY_FILE = "healthcare_hai_prediction_ssm_policy.json"
S3_POLICY = "healthcare_hai_prediction_s3_policy"
BRONZE_TABLES = REPO_ROOT / "config" / "lakehouse" / "bronze_tables.json"
PERSON_POLICIES = REPO_ROOT / "config" / "lakehouse" / "person_policies.json"
# The longest values the real deployment can use, to check the managed policy size limit with them.
LONGEST_VALUES = {
    "AWS_REGION": "ap-southeast-2",
    "AWS_ACCOUNT_ID": "111111111111",
    "PROJECT_NAME": "healthcare_hai_prediction",
    "ENVIRONMENT": "prod",
    "DATA_BUCKET_NAME": "healthcare-hai-prediction-data-bucket-0123456789ab",
    "DATA_KEY_ARN": "arn:aws:kms:ap-southeast-2:111111111111:key/00000000-0000-0000-0000-000000000000",
}
ANY_RESOURCE = {item.action for requests in policy_cases.approved_requests().values() for item in requests if item.resource == "*"}


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def code_revision() -> dict[str, Any]:
    """The commit and whether the working tree differs from it, so the report names the code it evaluated."""
    head = run_command("git", ["rev-parse", "--short", "HEAD"], cwd=REPO_ROOT, timeout=30).stdout.strip()
    dirty = run_command("git", ["status", "--porcelain", "--", "infra/iam", "scripts/infrastructure"], cwd=REPO_ROOT, timeout=30).stdout.strip()
    return {"head": head, "uncommitted_changes_in_scope": bool(dirty)}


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


def load_roles(stack: Path | None = None) -> dict[str, dict[str, Any]]:
    """The policies of every role the IAM stack creates, keyed ``role/<role>/<policy>``, with the inputs the stack passes.

    Prepared and unattached role policies (the bronze and qualification deltas) are included, so the boundary covers them before they are attached.
    The qualification collection is the first mapped one, because the variable default is empty until the lead selects one.
    """
    evaluated = stack_values(stack or initialized_iam_stack())
    variables = evaluated["variables"]
    bucket = f"arn:aws:s3:::{policy_cases.B}"
    owner = OWNER_DIRECTORY
    lakehouse_inputs = {"DATA_BUCKET_NAME": policy_cases.B}
    expressions: dict[str, dict[str, list[str]]] = {}
    for kind in ("READ", "WRITE"):
        listed = evaluated[f"{kind.lower()}_prefixes"]
        expressions[kind] = {
            f'${{jsonencode([for prefix in {kind}_PREFIXES : "arn:aws:s3:::${{DATA_BUCKET_NAME}}/${{prefix}}*"])}}': [
                f"{bucket}/{prefix}*" for prefix in listed
            ],
            f'${{jsonencode(flatten([for prefix in {kind}_PREFIXES : [trimsuffix(prefix, "/"), "${{prefix}}*"]]))}}': [
                item for prefix in listed for item in (prefix.removesuffix("/"), f"{prefix}*")
            ],
        }
    namespaces = evaluated["bronze_namespaces"]
    test_namespaces = [f"{name}_e2e" for name in namespaces]
    collections = sorted({str(table["collection"]) for table in json.loads(BRONZE_TABLES.read_text(encoding="utf-8"))["tables"]})
    qualification = collections[0]

    def objects(names: list[str]) -> str:
        return json.dumps([f"{bucket}/lakehouse/{name}/*" for name in names])

    def prefixes(names: list[str]) -> str:
        return json.dumps([f"lakehouse/{name}/*" for name in names])

    def parameters(*names: str) -> str:
        return json.dumps([f"arn:aws:ssm:{policy_cases.R}:{policy_cases.A}:parameter{variables[name]}" for name in names])

    bronze = {"BUCKET_ARN": bucket, "TABLE_OBJECT_ARNS": objects(namespaces), "TABLE_LIST_PREFIXES": prefixes(namespaces)}
    bronze_test = {**bronze, "TABLE_OBJECT_ARNS": objects(test_namespaces), "TABLE_LIST_PREFIXES": prefixes(test_namespaces)}
    # The source reads of the bronze task are managed policies (infra/iam/bronze_writer.tf), one object policy per root; the default has the bucket root only.
    key_version = json.loads(PERSON_POLICIES.read_text(encoding="utf-8"))["key_version"]
    listed_prefixes = [f"{name}/*" for name in (*collections, *INVENTORY_COLLECTIONS, "bronze_objects/sha256")]
    bronze_sources = {
        "source_lists": (
            "bronze_writer_source_lists",
            {"BUCKET_ARN": bucket, "SOURCE_LIST_PREFIXES": json.dumps(listed_prefixes)},
        ),
        "source_objects_root": (
            "bronze_writer_source_objects",
            {
                "SOURCE_OBJECT_ARNS": json.dumps(
                    [
                        *[f"{bucket}/{name}/*" for name in collections],
                        f"{bucket}/bronze_objects/sha256/*",
                        *[f"{bucket}/{name}/manifests/*" for name in INVENTORY_COLLECTIONS],
                    ]
                )
            },
        ),
        "pseudonym_key": (
            "bronze_writer_pseudonym_key",
            {"PSEUDONYM_KEY_ARN": f"arn:aws:ssm:{policy_cases.R}:{policy_cases.A}:parameter{variables['pseudonym_key_prefix']}{key_version}"},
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
        "autoscaling:DescribeInstanceRefreshes", "autoscaling:DescribeLifecycleHooks", "autoscaling:DescribeNotificationConfigurations",
        "autoscaling:DescribePolicies", "autoscaling:DescribeScheduledActions", "autoscaling:DescribeTags", "autoscaling:DescribeTrafficSources",
        "autoscaling:DescribeWarmPool",
        "ssm:DescribeDocument", "ssm:DescribeDocumentPermission", "ssm:GetDocument",
        "iam:GetRole", "iam:GetRolePolicy", "iam:ListRolePolicies", "iam:ListAttachedRolePolicies", "iam:ListRoleTags", "iam:ListInstanceProfilesForRole",
        "iam:GetPolicy", "iam:GetPolicyVersion", "iam:ListPolicyVersions", "iam:ListPolicyTags", "iam:GetInstanceProfile", "iam:ListInstanceProfileTags",
        "iam:GetOpenIDConnectProvider", "iam:ListOpenIDConnectProviderTags",
        "ec2:DescribeInstanceTypeOfferings", "ec2:DescribeLaunchTemplates", "ec2:DescribeLaunchTemplateVersions", "ec2:DescribeNetworkAcls",
        "ec2:DescribeNetworkInterfaceAttribute", "ec2:DescribePrefixLists", "ec2:DescribeVpcEndpointServices", "ec2:DescribeVpcEndpoints",
        "kms:ListAliases",
    }
)  # fmt: skip
# The policies of the project profile as the project's administrator, which the plan role never mirrors (``github_plan_excluded_policies`` in github_oidc.tf).
PLAN_EXCLUDED_POLICIES = frozenset({"budgets", "athena", "glue"})
PLAN_READ_ACTION = re.compile(r"^[a-z0-9]+:(Describe|List|Get|BatchGet)")


def plan_read_statements(documents: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """The statements of the plan role's reads, built the way ``github_plan_read_statements`` in infra/iam/github_oidc.tf builds them.

    Each approved describe, list or get action keeps the resources and conditions of the project policy statement that allows it, less the actions that
    return a secret value, log content, an image layer or a listing of versions and uploads, and with the region condition added.
    """
    statements = []
    for name, document in sorted(documents.items()):
        if not (name.startswith("healthcare_hai_prediction_") and name.endswith("_policy")) or template_service(name) in PLAN_EXCLUDED_POLICIES:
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
            # The plan role describes the four API key secrets, as before the Docker read token: github_oidc.tf leaves the token out of its shared secrets.
            resources = [item for item in as_list(statement["Resource"]) if f"secret:{policy_cases.DOCKER_READ_NAME}-" not in item]
            statements.append(
                {"Sid": f"Read{template_service(name)}{statement['Sid']}", "Effect": "Allow", "Action": actions, "Resource": resources,
                 "Condition": condition}
            )  # fmt: skip
    return statements


def load_delivery(documents: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """The policies of the five GitHub delivery roles, keyed ``delivery/<role>/<policy>``, with the values the IAM stack passes.

    The statements follow ``github_statements`` in infra/iam/github_oidc.tf. The deploy role's service and task role names are the test inputs
    ``policy_cases.DEPLOY_SERVICE`` and ``policy_cases.DEPLOY_STREAMLIT``. No delivery role applies Terraform or holds an attached policy. The plan role
    also saves plans under ``terraform_plans/``.
    """
    state_read = [
        {"Sid": "ReadStateObjects", "Effect": "Allow", "Action": ["s3:GetObject"], "Resource": list(policy_cases.STATE_KEYS)},
        {"Sid": "ListStateKeys", "Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": [policy_cases.BUCKET],
         "Condition": {"StringLike": {"s3:prefix": [f"{policy_cases.STATE_PREFIX}/*"]}}},
    ]  # fmt: skip
    repository = f"arn:aws:ecr:{policy_cases.R}:{policy_cases.A}:repository/{policy_cases.P}_*_{policy_cases.E}"
    plans = f"{policy_cases.BUCKET}/{policy_cases.PLAN_PREFIX}/*"
    families = [
        f"arn:aws:ecs:{policy_cases.R}:{policy_cases.A}:task-definition/{policy_cases.P}_{name}_{policy_cases.E}:*" for name in policy_cases.SERVING_SERVICES
    ]
    statements = {
        "image_push": [
            {"Sid": "GetRegistryToken", "Effect": "Allow", "Action": ["ecr:GetAuthorizationToken"], "Resource": ["*"]},
            {"Sid": "PushProjectImages", "Effect": "Allow", "Resource": [repository], "Action": [
                "ecr:BatchCheckLayerAvailability", "ecr:InitiateLayerUpload", "ecr:UploadLayerPart", "ecr:CompleteLayerUpload", "ecr:PutImage",
                "ecr:BatchGetImage", "ecr:DescribeImages", "ecr:DescribeRepositories"]},
            {"Sid": "ReadDhiToken", "Effect": "Allow", "Action": ["secretsmanager:GetSecretValue"],
             "Resource": [secret_arn(policy_cases.DOCKER_READ_NAME)]},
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
        "ci_image": [
            {"Sid": "ReadDhiToken", "Effect": "Allow", "Action": ["secretsmanager:GetSecretValue"], "Resource": [secret_arn(policy_cases.DOCKER_READ_NAME)]},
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
    """The project user policies by template stem, the policies the IAM stack renders, as ``owner_<name>``, the role boundary, the delivery
    boundary, every role policy as ``role/<role>/<policy>`` and every delivery role policy as ``delivery/<role>/<policy>``."""
    documents = load_policies(POLICY_DIRECTORY, policy_cases.VALUES, names=project_names())
    documents[policy_cases.BOUNDARY] = render_template((BOUNDARY_DIRECTORY / BOUNDARY_FILE).read_text(encoding="utf-8"), policy_cases.VALUES)
    for key, file in FAMILY_BOUNDARY_FILES.items():
        documents[key] = render_template((BOUNDARY_DIRECTORY / file).read_text(encoding="utf-8"), policy_cases.VALUES)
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
        if (
            boundary is not None
            and case.principal not in (policy_cases.WIDE_ROLE, *policy_cases.WIDE_FAMILY_ROLES.values(), *policy_cases.WIDE_PRINCIPALS)
            and not case.allowed
            and not decision.allowed
        ):
            own = decide(held[case.principal], case.request)
            decision = own if own.allowed else decision
        wrong_effect = decision.allowed != case.allowed
        wrong_reason = (case.sid is not None and case.sid not in decision.statements) or (case.implicit and decision.effect != "implicit_deny")
        if wrong_effect or wrong_reason:
            failures.append({"label": case.label, "action": case.request.action, "resource": case.request.resource, "expected_allowed": case.allowed,
                             "expected_statement": case.sid, "effect": decision.effect, "statements": list(decision.statements)})  # fmt: skip
    return failures


# GitHub plans and the owner applies, so no role applies. Project rule 45 added the CI image role. A role that applies, or a policy
# attached beside the inline policy, would hold permissions the coverage cases never see, and the boundary could cap them without anyone noticing.
DELIVERY_ROLES = frozenset({"image_push", "deploy", "terraform_plan", "code_staging", "ci_image"})


def check_delivery_roles(stack: Path | None = None) -> list[str]:
    """The delivery roles are exactly the roles of ``DELIVERY_ROLES``, as Terraform evaluates ``local.github_roles``.

    A policy attached to a delivery role is refused by ``role_boundary_checks``: the plan holds the attachment and project_role_policies lists none for it.
    """
    roles = set(stack_values(stack or initialized_iam_stack())["delivery_roles"])
    if roles == DELIVERY_ROLES:
        return []
    return [f"delivery roles {sorted(roles)} differ from {sorted(DELIVERY_ROLES)}: GitHub plans and the owner applies"]


def exact_wildcard_grant(document: dict[str, Any], action: str) -> bool:
    """The one wildcard action the policies may hold is sns:*, and only where every resource of its statements is one of the project's alert topics or that
    topic's subscriptions (the topic ARN with ``:*``). Another topic, a pattern, a policy variable and a NotResource are each refused."""
    if action != policy_cases.ALERT_WILDCARD_ACTION:
        return False
    known = {f"{topic}{suffix}" for topic in policy_cases.ALERT_TOPICS.values() for suffix in ("", ":*")}
    granting = [statement for statement in document["Statement"] if statement["Effect"] == "Allow" and action in as_list(statement["Action"])]
    return all("NotResource" not in statement and set(as_list(statement["Resource"])) <= known for statement in granting)


# An ARN of no service, region or account of the project. A resource pattern that matches it holds every resource, however it is written.
UNRELATED_RESOURCE = "arn:aws:otherservice:other-region-1::other/resource"


def check_inventory(documents: dict[str, dict[str, Any]], operations: dict[str, list[Request]]) -> list[str]:
    """Policy files, allowed actions, wildcards and sizes against the approved list."""
    problems = policy_cases.tag_policy_problems(documents)
    expected_names = {f"healthcare_hai_prediction_{service}_policy" for service in policy_cases.SERVICES}
    user_names = set(policy_cases.user_documents(documents))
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
            if statement["Effect"] == "Allow" and any(glob_match(pattern, UNRELATED_RESOURCE) for pattern in as_list(statement["Resource"])):
                outside = sorted(set(as_list(statement["Action"])) - ANY_RESOURCE)
                if outside:
                    problems.append(f"{service}: statement {statement['Sid']} allows {outside} on every resource")
                if "Condition" not in statement and service != "s3":
                    problems.append(f"{service}: statement {statement['Sid']} on every resource has no region condition")
    return problems


def check_path_scope(documents: dict[str, dict[str, Any]]) -> list[str]:
    """No Allow of the delegated IAM administrator policy reaches an identity under a path.

    IAM ARN wildcards span the slash, so a name pattern of a role also matches a role under a path whose leaf name is no project name. Each wildcard resource
    of each changing action is sampled with a path in place of the wildcard and every condition value that the statement accepts. The policy must refuse it.
    """
    document = documents.get("healthcare_hai_prediction_iam_policy")
    if document is None:
        return ["path scope: the iam policy is missing"]
    problems = []
    for statement in document["Statement"]:
        if statement["Effect"] != "Allow":
            continue
        for resource in as_list(statement["Resource"]):
            if "*" not in resource and "?" not in resource:
                continue
            sampled = {
                **statement,
                "Resource": resource.replace("*", "team/leaf").replace("?", "/"),
                "Action": [a for a in as_list(statement["Action"]) if not PLAN_READ_ACTION.match(a)],
            }
            if not sampled["Action"]:
                continue
            for item in policy_cases.coverage_requests(sampled, policy_cases.USER_CONTEXT):
                if decide([document], item).allowed:
                    problems.append(f"path scope: {statement['Sid']} lets {item.action} reach {item.resource}")
    return problems


# Everything an Allow of ssm:StartSession may name: the forward documents, each by its exact ARN, and the instances that the host statement narrows by tag.
SESSION_RESOURCES = frozenset({*policy_cases.FORWARD_DOCUMENTS, f"arn:aws:ec2:{policy_cases.R}:{policy_cases.A}:instance/*"})
SESSION_DOCUMENT_CHANGES = (
    "ssm:AddTagsToResource",
    "ssm:CreateDocument",
    "ssm:DeleteDocument",
    "ssm:ModifyDocumentPermission",
    "ssm:RemoveTagsFromResource",
    "ssm:UpdateDocument",
    "ssm:UpdateDocumentDefaultVersion",
)


def patterns_overlap(left: str, right: str) -> bool:
    """True when some string matches both IAM wildcard patterns. A policy variable stands for any text."""
    first, second = POLICY_VARIABLE.sub("*", left), POLICY_VARIABLE.sub("*", right)

    @cache
    def both(i: int, j: int) -> bool:
        if i == len(first) and j == len(second):
            return True
        if i < len(first) and first[i] == "*":
            return both(i + 1, j) or (j < len(second) and both(i, j + 1))
        if j < len(second) and second[j] == "*":
            return both(i, j + 1) or (i < len(first) and both(i + 1, j))
        if i == len(first) or j == len(second):
            return False
        return (first[i] == second[j] or "?" in (first[i], second[j])) and both(i + 1, j + 1)

    return both(0, 0)


def statement_names_action(statement: Mapping[str, Any], action: str) -> bool:
    if "NotAction" in statement:
        return not any(glob_match(pattern, action, ignore_case=True) for pattern in as_list(statement["NotAction"]))
    return any(glob_match(pattern, action, ignore_case=True) for pattern in as_list(statement.get("Action", [])))


def statement_reaches(statement: Mapping[str, Any], resource: str) -> bool:
    """True when the statement's resources can include ``resource``, an exact ARN. Against a pattern in its place the NotResource match would compare text."""
    if "NotResource" in statement:
        return not any(glob_match(pattern, resource) for pattern in as_list(statement["NotResource"]))
    return any(patterns_overlap(pattern, resource) for pattern in as_list(statement.get("Resource", [])))


def check_session_documents(documents: dict[str, dict[str, Any]]) -> list[str]:
    """The project user starts sessions only with known forward documents, and no Allow of its policies reaches a write of one, whatever its condition.

    A forward document fixes the port and the kind of session, so it is what restricts the user's own access to the host. Every Allow that holds
    ``ssm:StartSession`` must name only values of ``SESSION_RESOURCES``: a wildcard, a policy variable or a NotResource is refused rather than compared, because
    a pattern stands for a set of documents. The writes are then judged against those exact ARNs. The check is structural: an Allow whose action and resource
    overlap a write of such a document is refused without evaluating its conditions, because a condition that no sample request meets still holds for some
    request.
    """
    allows = [statement for document in policy_cases.principals(documents)["user"] for statement in document["Statement"] if statement["Effect"] == "Allow"]
    sessions = [statement for statement in allows if statement_names_action(statement, "ssm:StartSession")]
    problems = []
    for statement in sessions:
        named = [f"every resource but {item}" for item in as_list(statement.get("NotResource", []))]
        named += [resource for resource in as_list(statement.get("Resource", [])) if resource not in SESSION_RESOURCES]
        problems += [
            f"session documents: statement {statement.get('Sid')} allows ssm:StartSession on {item}, which is no exact forward document of the project"
            for item in named
        ]
    started = sorted({resource for statement in sessions for resource in as_list(statement.get("Resource", [])) if resource in policy_cases.FORWARD_DOCUMENTS})
    if not started:
        return [*problems, "session documents: no policy of the project user names a document for ssm:StartSession"]
    for statement in allows:
        for action in SESSION_DOCUMENT_CHANGES:
            if not statement_names_action(statement, action):
                continue
            reached = [resource for resource in started if statement_reaches(statement, resource)]
            if reached:
                name = reached[0].rsplit("/", 1)[-1]
                problems.append(
                    f"session documents: statement {statement.get('Sid')} allows {action} on {name}, a document the project user starts sessions with"
                )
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
OPENMETADATA_PLACEHOLDERS = tuple(f"{name.upper()}_NAME" for name in policy_cases.OPENMETADATA_PASSWORDS)
# Each password name comes from its own variable.
CREATE_ONCE_PLACEHOLDERS = (*OPENMETADATA_PLACEHOLDERS, "AIRFLOW_ADMIN_SECRET_NAME")
ADOPTED_TAG_REMOVAL_DENY = ("ssm", policy_cases.ADOPTED_TAG_REMOVAL_DENY)
MLFLOW_READER_PLACEHOLDER = "MLFLOW_METADATA_READER_PASSWORD_NAME"
FOLDER_PLACEHOLDER = "PARAMETER_FOLDER_NAME"
PROJECT_FOLDER_GRANT = ("ssm", policy_cases.PROJECT_FOLDER_STATEMENT)
PROTECTED_DENY = ("ssm", policy_cases.PROTECTED_STATEMENT)
ADOPTED_PLACEHOLDERS = (*CREATE_ONCE_PLACEHOLDERS, MLFLOW_READER_PLACEHOLDER, "OPENMETADATA_BOT_LINEAGE_TOKEN_NAME", "OPENMETADATA_BOT_INGESTION_TOKEN_NAME")
HOST_LAUNCH_HOLD_PLACEHOLDER = "HOST_LAUNCH_HOLD_PARAMETER_NAME"
HOST_LAUNCH_HOLD = ("ssm", policy_cases.HOST_LAUNCH_HOLD_STATEMENT)
SERVICES_APPLY_LOCK_PLACEHOLDER = "SERVICES_APPLY_LOCK_PARAMETER_NAME"
SERVICES_APPLY_LOCK = ("ssm", policy_cases.SERVICES_APPLY_LOCK_STATEMENT)
SECRET_METADATA = ("ssm", policy_cases.OWNED_METADATA_STATEMENT)
UNMANAGED_METADATA_DENY = ("ssm", policy_cases.UNMANAGED_METADATA_DENY)
TASK_EXECUTION = "owner_task_execution"
STS = ("sts", "AssumeLakehouseRolesOnly")
INJECT = (TASK_EXECUTION, "InjectNamedParameters")


def role_arn(name: str) -> str:
    return f"arn:aws:iam::{policy_cases.A}:role/{name}"


def expected_grants(names: dict[str, Any]) -> dict[tuple[str, str], set[str]]:
    """The resources of the statements that carry a name from a variable (secrets, parameters, lakehouse roles), for these names."""
    return {
        ("secretsmanager", "ReadSharedApiKeys"): {secret_arn(name) for name in names["SHARED_SECRET_NAME"]},
        PROJECT_FOLDER_GRANT: {parameter_arn(f"{names[FOLDER_PLACEHOLDER]}/*")},
        PROTECTED_DENY: {
            parameter_arn(names["PSEUDONYM_KEY_PREFIX"] + "*"),
            parameter_arn(f"/{policy_cases.P}/current_code_run"),
        },
        STS: {role_arn(names[key]) for key in ROLE_PLACEHOLDERS},
        INJECT: {parameter_arn(names[key]) for key in EXECUTION_PLACEHOLDERS},
        ADOPTED_TAG_REMOVAL_DENY: {parameter_arn(names[key]) for key in ADOPTED_PLACEHOLDERS},
        HOST_LAUNCH_HOLD: {parameter_arn(names[HOST_LAUNCH_HOLD_PLACEHOLDER])},
        SERVICES_APPLY_LOCK: {parameter_arn(names[SERVICES_APPLY_LOCK_PLACEHOLDER])},
        SECRET_METADATA: {parameter_arn(f"{names[FOLDER_PLACEHOLDER]}/*")},
        UNMANAGED_METADATA_DENY: {parameter_arn(names[key]) for key in (HOST_LAUNCH_HOLD_PLACEHOLDER, SERVICES_APPLY_LOCK_PLACEHOLDER)},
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


def check_names(documents: dict[str, dict[str, Any]], names: dict[str, Any] | None = None) -> list[str]:
    """The names in the statements equal the Terraform variable defaults, and the defaults equal the owner's approved list.

    The parameter read set is the 17 project parameters and the write set the 16 managed ones, the same lists as ``read_parameter_names`` and
    ``managed_parameter_names`` in ``infra/iam/main.tf`` (its tests pin those). The sts policy grants the two lakehouse roles and the task execution
    policy injects eleven of the managed parameters, each from its own variable, checked here with a ``PROJECT_NAME`` that no variable default
    contains. The approved lists are written out in ``policy_cases``, not read from a file.
    """
    names = names or project_names()
    documents = with_task_execution(documents, names)
    problems = check_monitoring_gate()
    for key, expected in expected_grants(names).items():
        problems += difference(f"{key[0]} {key[1]} against the variable defaults", statement_resources(documents, key), expected)
    folder = f"/{policy_cases.PARAMETER_FOLDER}/"
    approved: dict[str, set[str]] = {
        "SHARED_SECRET_NAME": set(policy_cases.SHARED_KEYS),
        "API_KEY_SECRET_NAME": set(policy_cases.API_KEYS),
        "READ_PARAMETER_NAME": {folder + name for name in (*policy_cases.PARAMETERS, *policy_cases.READ_ONLY_PARAMETERS)},
        "MANAGED_PARAMETER_NAME": {folder + name for name in policy_cases.PARAMETERS},
    }
    for placeholder, name in zip(ROLE_PLACEHOLDERS, ("reader", "writer"), strict=True):
        approved[placeholder] = {f"{policy_cases.PARAMETER_FOLDER}_lakehouse_{name}"}
    for placeholder, name in zip(EXECUTION_PLACEHOLDERS, policy_cases.EXECUTION_PARAMETERS, strict=True):
        approved[placeholder] = {folder + name}
    for placeholder, name in zip(AWS_POLARIS_PLACEHOLDERS, policy_cases.AWS_POLARIS_PARAMETERS, strict=True):
        approved[placeholder] = {folder + name}
    for placeholder, name in zip(CREATE_ONCE_PLACEHOLDERS, (*policy_cases.OPENMETADATA_PASSWORDS, *policy_cases.CREATE_ONCE_PARAMETERS), strict=True):
        approved[placeholder] = {folder + name}
    approved[MLFLOW_READER_PLACEHOLDER] = {folder + policy_cases.MLFLOW_READER_PARAMETER}
    approved[FOLDER_PLACEHOLDER] = {f"/{policy_cases.PARAMETER_FOLDER}"}
    approved["PSEUDONYM_KEY_PREFIX"] = {folder + policy_cases.PSEUDONYM_KEY_PREFIX}
    approved["OPENMETADATA_BOT_LINEAGE_TOKEN_NAME"] = {folder + "openmetadata_bot_lineage"}
    approved["OPENMETADATA_BOT_INGESTION_TOKEN_NAME"] = {folder + "openmetadata_bot_ingestion"}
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


def check_name_source(directory: Path = POLICY_DIRECTORY, owner_directory: Path = OWNER_DIRECTORY, names: dict[str, Any] | None = None) -> list[str]:
    """Render the templates with names that are in no file: each name statement must hold exactly those, and no other statement names a parameter or secret.

    A template that lists a name itself, or builds one from ``PROJECT_NAME``, keeps it here, so a second source of names cannot hide behind the right values.
    """
    sentinel = sentinel_names(names or project_names())
    documents = with_task_execution(load_policies(directory, policy_cases.VALUES, names=sentinel), sentinel, owner_directory)
    expected = expected_grants(sentinel)
    problems = []
    for key, wanted in expected.items():
        problems += difference(f"{key[0]} {key[1]} against the injected names", statement_resources(documents, key), wanted)
    public = {f"arn:aws:ssm:{policy_cases.R}::parameter/aws/service/ecs/*", policy_cases.PUBLIC_PARAMETER}
    granted = {
        resource
        for document in documents.values()
        for statement in document["Statement"]
        for resource in as_list(statement.get("Resource", []))
        if ":parameter" in resource
    } - public
    allowed = (
        expected[PROJECT_FOLDER_GRANT]
        | expected[PROTECTED_DENY]
        | expected[INJECT]
        | expected[ADOPTED_TAG_REMOVAL_DENY]
        | expected[HOST_LAUNCH_HOLD]
        | expected[SERVICES_APPLY_LOCK]
        | expected[SECRET_METADATA]
        | expected[UNMANAGED_METADATA_DENY]
    )
    problems += difference("parameter resources of all policies against the injected names", granted, allowed)
    named_secrets = {
        resource
        for document in documents.values()
        for statement in document["Statement"]
        for resource in as_list(statement.get("Resource", []))
        if ":secret:" in resource
    }
    problems += difference("secret resources of all policies against the injected names", named_secrets, expected[("secretsmanager", "ReadSharedApiKeys")])
    return problems


def check_roles(directory: Path = ROLE_DIRECTORY, policies: Path = POLICY_DIRECTORY, names: dict[str, Any] | None = None) -> list[str]:
    """The sts policy grants the two roles that the role-name variables create; the roles hold no S3 action the s3 policy lacks.

    The names are those of the project of the cases, which no committed default holds, so a template that writes a committed name fails.
    """
    names = names or project_names()
    real = load_policies(policies, policy_cases.VALUES, names=names)
    problems = difference("sts AssumeLakehouseRolesOnly against the role name variables", statement_resources(real, STS), expected_grants(names)[STS])
    held = allowed_actions([real[S3_POLICY]])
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
        "the project folder of the parameter grant drifts from the folder of the managed names",
        check_names(drift(documents, "ssm", policy_cases.PROJECT_FOLDER_STATEMENT, f"parameter/{policy_cases.P}/", f"parameter/{policy_cases.P}s/")),
    )
    record(
        "the pseudonym key prefix is missing from the protected names",
        check_names(dropped(documents, "ssm", policy_cases.PROTECTED_STATEMENT, "pseudonym_key_")),
    )
    record(
        "the pseudonym key prefix of the protected names drifts from its variable default",
        check_names(drift(documents, "ssm", policy_cases.PROTECTED_STATEMENT, "pseudonym_key_", "pseudonym_keys_")),
    )
    record(
        "a catalog bot token is missing from the tag removal deny",
        check_names(dropped(documents, "ssm", policy_cases.ADOPTED_TAG_REMOVAL_DENY, "openmetadata_bot_ingestion")),
    )
    record(
        "the code run parameter is missing from the protected names",
        check_names(dropped(documents, "ssm", policy_cases.PROTECTED_STATEMENT, "current_code_run")),
    )
    record(
        "the Airflow administrator password is missing from its tag removal deny",
        check_names(dropped(documents, "ssm", policy_cases.ADOPTED_TAG_REMOVAL_DENY, "airflow_admin")),
    )
    record(
        "the registry reader password is missing from the tag removal deny",
        check_names(dropped(documents, "ssm", policy_cases.ADOPTED_TAG_REMOVAL_DENY, "mlflow_metadata_reader_password")),
    )
    record(
        "the apply lock is missing from the unmanaged metadata deny",
        check_names(dropped(documents, "ssm", policy_cases.UNMANAGED_METADATA_DENY, "services_apply_lock")),
    )
    record(
        "the Airflow administrator password name in the tag removal deny drifts from its variable default",
        check_names(drift(documents, "ssm", policy_cases.ADOPTED_TAG_REMOVAL_DENY, "/airflow_admin", "/airflow_admin_renamed")),
    )
    record(
        "the registry reader password name in the tag removal deny drifts from its variable default",
        check_names(drift(documents, "ssm", policy_cases.ADOPTED_TAG_REMOVAL_DENY, "mlflow_metadata_reader_password", "mlflow_metadata_reader_passwd")),
    )
    record(
        "a catalog password is missing from its tag removal deny",
        check_names(dropped(documents, "ssm", policy_cases.ADOPTED_TAG_REMOVAL_DENY, "openmetadata_db_password")),
    )
    record(
        "a catalog password name in its tag removal deny drifts from its variable default",
        check_names(drift(documents, "ssm", policy_cases.ADOPTED_TAG_REMOVAL_DENY, "openmetadata_admin_password", "openmetadata_admin_passwd")),
    )
    record(
        "the Docker read token is missing from the Secrets Manager grant", check_names(dropped(documents, "secretsmanager", "ReadSharedApiKeys", "dhi_token"))
    )
    record(
        "the Docker read token name drifts from its variable default",
        check_names(drift(documents, "secretsmanager", "ReadSharedApiKeys", "dhi_token", "dhi_tokens")),
    )
    record("a shared API key is missing from the Secrets Manager grant", check_names(dropped(documents, "secretsmanager", "ReadSharedApiKeys", "jev_api_key")))
    record(
        "a shared API key name drifts from its variable default", check_names(drift(documents, "secretsmanager", "ReadSharedApiKeys", "hud_api_key", "hud_key"))
    )
    with temporary_workspace("policy_name_defects_") as root:

        def planted_stack(label: str, file: str, old: str, new: str) -> Path:
            """An initialized copy of the IAM stack with one change in one file, for Terraform to evaluate."""
            copy_stack(REPO_ROOT, root / label, ("infra/iam",))
            stack = root / label / "infra" / "iam"
            (stack / file).write_text(plant((stack / file).read_text(encoding="utf-8"), old, new), encoding="utf-8")
            initialize(stack)
            return stack

        def checked_names(stack: Path) -> list[str]:
            names = project_names(stack)
            return check_names(load_policies(POLICY_DIRECTORY, policy_cases.VALUES, names=names), names)

        parameter_drift = planted_stack(
            "parameter_drift", "variables.tf", '"/healthcare_hai_prediction/redis_password"', '"/healthcare_hai_prediction/redis_passwd"'
        )
        record("a variable default drifts: the policy follows it but the approved list does not", checked_names(parameter_drift))
        admin_drift = planted_stack(
            "admin_drift", "variables.tf", '"/healthcare_hai_prediction/airflow_admin"', '"/healthcare_hai_prediction/airflow_admin_renamed"'
        )
        record("the Airflow administrator password is renamed and written as a managed parameter", checked_names(admin_drift))

        def new_parameter_input(label: str, kind: str, default: str) -> Path:
            """A copy of the stack with one more input that names a parameter under the project folder, in the shape ``kind`` (a string, a map or a list)."""
            block = f'variable "planted_parameter_input" {{\n  type    = {kind}\n  default = {default}\n}}\n\n'
            return planted_stack(label, "variables.tf", 'variable "postgres_password_name" {', block + 'variable "postgres_password_name" {')

        for shape, kind, default in (
            ("a string", "string", '"/healthcare_hai_prediction/planted_scalar"'),
            ("a map value", "map(string)", '{ one = "/healthcare_hai_prediction/planted_in_map" }'),
            ("a map key", "map(string)", '{ "/healthcare_hai_prediction/planted_as_map_key" = "one" }'),
            ("a list item", "list(string)", '["/healthcare_hai_prediction/planted_in_list"]'),
            ("a map of lists", "map(list(string))", '{ one = ["/healthcare_hai_prediction/planted_in_nested_map"] }'),
        ):
            record(
                f"a new input names a parameter under the project folder as {shape}: no approved list or deny decides it",
                check_defined_parameters_are_decided(documents, new_parameter_input(f"parameter_input_{kind.split('(')[0]}_{len(shape)}", kind, default)),
            )
        role_drift = planted_stack(
            "role_drift", "variables.tf", '"healthcare_hai_prediction_lakehouse_writer"', '"healthcare_hai_prediction_lakehouse_writer_two"'
        )
        record("a role-name variable default changes: the sts policy follows it but the approved role does not", checked_names(role_drift))
        escaped_rename = planted_stack(
            "escaped_rename", "variables.tf", '"/healthcare_hai_prediction/redis_password"', '"/healthcare_hai_prediction/redis\\u005fpassword_x"'
        )
        record("a variable default is renamed through a Unicode escape: Terraform evaluates the renamed value", checked_names(escaped_rename))
        escaped_same = planted_stack(
            "escaped_same", "variables.tf", '"/healthcare_hai_prediction/redis_password"', '"/healthcare_hai_prediction/redis\\u005fpassword"'
        )
        escaped_problems = checked_names(escaped_same)
        results.append(
            {
                "defect": "a variable default is written through a Unicode escape and keeps its value: no name check reports it",
                "problems": len(escaped_problems),
                "first_problem": escaped_problems[0] if escaped_problems else "",
                "caught": not escaped_problems,
            }
        )
        escaped_grant = planted_stack(
            "escaped_grant",
            "variables.tf",
            '"/healthcare_hai_prediction/aws_polaris_e2e_client_id"',
            '"/healthcare_hai_prediction/aws_polaris_e2e_client_\\u0069d"',
        )
        results.append(
            {
                "defect": "a parameter that a role is granted is written through a Unicode escape and keeps its value: the modeled grants do not change",
                "problems": 0,
                "first_problem": "",
                "caught": load_roles(escaped_grant) == load_roles(),
            }
        )

        bucket_bound = planted_stack(
            "prod_bucket_bound",
            "variables.tf",
            'can(regex("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", var.data_bucket_name))',
            'can(regex("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", var.data_bucket_name)) && (var.environment != "prod" || length(var.data_bucket_name) <= 40)',
        )
        found_bucket = len(evaluated_name_bounds(bucket_bound)["DATA_BUCKET_NAME"])
        results.append(
            {
                "defect": "only production tightens the bucket name: the size bound is found in production",
                "problems": 0,
                "first_problem": f"bound {found_bucket}, expected 40",
                "caught": found_bucket == 40,
            }
        )
        dev_bucket_bound = planted_stack(
            "dev_bucket_bound",
            "variables.tf",
            'can(regex("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", var.data_bucket_name))',
            'can(regex("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", var.data_bucket_name)) && (var.environment != "dev" || length(var.data_bucket_name) <= 30)',
        )
        found_dev_bucket = len(evaluated_name_bounds(dev_bucket_bound, "dev")["DATA_BUCKET_NAME"])
        results.append(
            {
                "defect": "only development tightens the bucket name: the size bound of the development policy is found in development",
                "problems": 0,
                "first_problem": f"bound {found_dev_bucket}, expected 30",
                "caught": found_dev_bucket == 30 and len(evaluated_name_bounds(dev_bucket_bound)["DATA_BUCKET_NAME"]) == 63,
            }
        )
        region_bound = planted_stack(
            "prod_region_bound", "variables.tf", "length(var.aws_region) <= 14", 'length(var.aws_region) <= (var.environment == "prod" ? 10 : 14)'
        )
        found_region = len(evaluated_name_bounds(region_bound)["AWS_REGION"])
        results.append(
            {
                "defect": "only production tightens the region code: the size bound is found in production",
                "problems": 0,
                "first_problem": f"bound {found_region}, expected 10",
                "caught": found_region == 10,
            }
        )

        def copied(label: str) -> Path:
            target = root / label
            shutil.copytree(POLICY_DIRECTORY, target)
            return target

        literal = copied("literal_names")
        template = literal / "healthcare_hai_prediction_ssm_policy.json"
        # The folder grant's resource, by the statement that follows it: the metadata grant names the folder too.
        following = '"\n    },\n    {\n      "Sid": "DenyProtectedProjectParameters"'
        placeholder = "parameter${PARAMETER_FOLDER_NAME}/*" + following
        listed = f"parameter/{policy_cases.PARAMETER_FOLDER}/*" + following
        template.write_text(plant(template.read_text(encoding="utf-8"), placeholder, listed), encoding="utf-8")
        same_values = check_names(load_policies(literal, policy_cases.VALUES, names=project_names()))
        record("a template writes the parameter folder itself, right today (only the injected names show it)", check_name_source(literal))
        results[-1]["right_values_pass_the_names_check"] = not same_values
        drifted = copied("literal_drift")
        template = drifted / "healthcare_hai_prediction_ssm_policy.json"
        template.write_text(
            template.read_text(encoding="utf-8").replace(placeholder, listed.replace(policy_cases.PARAMETER_FOLDER, f"{policy_cases.P}s")),
            encoding="utf-8",
        )
        record(
            "a template writes the parameter folder itself and it has drifted", check_names(load_policies(drifted, policy_cases.VALUES, names=project_names()))
        )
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
        record("a statement outside the named parameters names one more parameter", check_name_source(extra))
        names_now = project_names(project=DEFAULT_PROJECT)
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
        record("an sts role name is built from PROJECT_NAME, right for the default role names only", check_name_source(hard))
        results[-1]["identical_with_the_real_project_name"] = not difference("sts", real_sts(hard), expected_grants(names_now)[STS])
        owner = root / "owner_policies"
        shutil.copytree(OWNER_DIRECTORY, owner)
        template = owner / "task_execution.json"
        original_owner = template.read_text(encoding="utf-8")
        template.write_text(plant(original_owner, "parameter${POSTGRES_PASSWORD_NAME}", "parameter/${PROJECT_NAME}/postgres_password"), encoding="utf-8")
        record("a task execution parameter is built from PROJECT_NAME, right for the default parameter names only", check_name_source(owner_directory=owner))
        real_owner = render_task_execution(owner, names_now, real_values)
        results[-1]["identical_with_the_real_project_name"] = not difference(
            "exec", statement_resources({TASK_EXECUTION: real_owner}, INJECT), expected_grants(names_now)[INJECT]
        )
        template.write_text(plant(original_owner, "parameter${REDIS_PASSWORD_NAME}", f"parameter/{policy_cases.P}/redis_password"), encoding="utf-8")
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
        # A project user policy that is over the limit only when its names follow the longest project name, not the name of the stand-in project.
        padded_user = root / "padded_user_policy"
        padded_user.mkdir()
        document = json.loads((POLICY_DIRECTORY / SSM_POLICY_FILE).read_text(encoding="utf-8"))
        document["Statement"].append({"Sid": "Padding", "Effect": "Deny", "Action": "sns:Publish", "Resource": ""})
        bound = name_bounds()
        short, longest = (
            non_whitespace_length(render_with_names(json.dumps(document), bound, names, check_size=False))
            for names in (project_names(), project_names(project=bound["PROJECT_NAME"]))
        )
        document["Statement"][-1]["Resource"] = "x" * (MAX_POLICY_CHARACTERS - (short + longest) // 2)
        (padded_user / SSM_POLICY_FILE).write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
        record("a project user policy is over the limit only with names that follow the longest project name", check_sizes(padded_user, padded_user))
        oidc = planted_stack(
            "delivery_apply",
            "github_oidc.tf",
            "    terraform_plan = {\n      subjects",
            '    terraform_apply = {\n      subjects          = []\n      description       = "x"\n'
            "      job_workflow_refs = []\n    }\n    terraform_plan = {\n      subjects",
        )
        record("a Terraform apply role is back among the delivery roles", check_delivery_roles(oidc))
    return results


def check_sizes(boundary_directory: Path = BOUNDARY_DIRECTORY, policy_directory: Path = POLICY_DIRECTORY, values: Mapping[str, str] | None = None) -> list[str]:
    """Each project user policy and the boundary, rendered for each environment with the longest names that environment's variables accept, stay under the
    managed policy limit in each environment.

    ``values`` replaces those names; a planted defect passes ``LONGEST_VALUES``, the one older fixture, to show that it would have missed the defect.
    """
    problems = []
    for environment in supported_environments():
        bound = {**(name_bounds(environment=environment) if values is None else values), "ENVIRONMENT": environment}
        rendered = {
            path.stem: render_template(path.read_text(encoding="utf-8"), bound, check_size=False)
            for directory in (policy_directory, boundary_directory)
            for path in sorted(directory.glob("*.json"))
        }
        problems += [
            f"{name} ({environment}): {non_whitespace_length(document)} characters over the {MAX_POLICY_CHARACTERS} limit"
            for name, document in rendered.items()
            if non_whitespace_length(document) > MAX_POLICY_CHARACTERS
        ]
        # The five shared secret names are at most ``shared_secret_name_max`` characters (infra/iam/variables.tf). The two documents that repeat them stay
        # inside the limit with every one of the five at that length. A run with the names of a fixture (``values``) checks only that fixture.
        if values is None:
            longest = secret_store.shared_secret_name_max(REPO_ROOT / "infra" / "iam" / "variables.tf")
            overrides = {name: chr(97 + index) * longest for index, name in enumerate(secret_store.SHARED_VARIABLES)}
            for path in (policy_directory / "healthcare_hai_prediction_secretsmanager_policy.json", boundary_directory / DELIVERY_BOUNDARY_FILE):
                if path.exists():
                    size = non_whitespace_length(render_with_names(path.read_text(encoding="utf-8"), bound, check_size=False, overrides=overrides))
                    if size > MAX_POLICY_CHARACTERS:
                        problems.append(
                            f"{path.stem} ({environment}): {size} characters over the {MAX_POLICY_CHARACTERS} limit at shared names of {longest} characters"
                        )
    return problems


BASELINE_S3_POLICY = REPO_ROOT / "tests" / "fixtures" / "healthcare_hai_prediction_s3_policy_3852222.json"


def baseline_documents(documents: dict[str, dict[str, Any]], baseline: Path = BASELINE_S3_POLICY) -> dict[str, dict[str, Any]]:
    """The documents with the one S3 policy of commit 3852222 in place of the S3 policy."""
    old = dict(documents)
    old[S3_POLICY] = render_template(baseline.read_text(encoding="utf-8"), policy_cases.VALUES, check_size=False)
    return old


def check_same_decisions_as_baseline(documents: dict[str, dict[str, Any]], cases: list[policy_cases.Case], baseline: Path = BASELINE_S3_POLICY) -> list[str]:
    """The S3 policy gives the same effect (allow, explicit deny or implicit deny) as the one policy of commit 3852222 did, for every project user
    case and for a request built from each action and resource of every statement of either version."""
    old = baseline_documents(documents, baseline)
    probes = [case for case in cases if case.principal == "user"]
    for version, source in (("new", documents), ("old", old)):
        for statement in source[S3_POLICY]["Statement"]:
            probes += [
                Case(f"{version} {statement['Sid']} {item.action} {item.resource}", item, True)
                for item in coverage_requests(statement, policy_cases.USER_CONTEXT)
            ]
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
    """The S3 policy holds the same effect, action, resource and condition rows as the one policy of commit 3852222. The request cases cannot see a
    condition on a key that no case sends, such as one added to a deny with ``BoolIfExists``; the rows can."""
    now = statement_rows([documents[S3_POLICY]])
    before = statement_rows([baseline_documents(documents, baseline)[S3_POLICY]])
    return [f"a row only in the S3 policy: {row}" for row in sorted(now - before)] + [
        f"a row only in the S3 policy of commit 3852222: {row}" for row in sorted(before - now)
    ]


BASELINE_IAM = REPO_ROOT / "tests" / "fixtures" / "healthcare_hai_prediction_iam_policy_before_merge.json"
BASELINE_IAMADMIN = REPO_ROOT / "tests" / "fixtures" / "healthcare_hai_prediction_iamadmin_policy_before_merge.json"
IAM_POLICY = "healthcare_hai_prediction_iam_policy"
IAMADMIN_POLICY = "healthcare_hai_prediction_iamadmin_policy"
# Each of these old rows is an explicit PassRole to ECS tasks of one project role (or a few), which the one statement PassProjectRolesToEcsTasks of the merged
# policy holds for every project role of the environment: the merged policy holds no row for them and every request they allowed is still allowed.
SUBSUMING_STATEMENT = "PassProjectRolesToEcsTasks"


def merge_baseline_documents(
    documents: dict[str, dict[str, Any]], baseline_iam: Path = BASELINE_IAM, baseline_admin: Path = BASELINE_IAMADMIN
) -> dict[str, dict[str, Any]]:
    """The two IAM policies from ea02a40 with the current role tagging and removal changes applied to iamadmin."""
    old = dict(documents)
    old[IAM_POLICY] = render_template(baseline_iam.read_text(encoding="utf-8"), policy_cases.VALUES, check_size=False)
    old[IAMADMIN_POLICY] = render_template(baseline_admin.read_text(encoding="utf-8"), policy_cases.VALUES, check_size=False)
    return old


def check_same_decisions_as_merge_baseline(
    documents: dict[str, dict[str, Any]], cases: list[policy_cases.Case], baseline_iam: Path = BASELINE_IAM, baseline_admin: Path = BASELINE_IAMADMIN
) -> list[str]:
    """The one IAM policy gives the same effect (allow, explicit deny or implicit deny) as the two policies it replaced, for every project user case and for a
    request built from each action and resource of every statement of the old pair and of the merged policy."""
    old = merge_baseline_documents(documents, baseline_iam, baseline_admin)
    probes = [case for case in cases if case.principal == "user"]
    for version, statements in (
        ("new", documents[IAM_POLICY]["Statement"]),
        ("old iam", old[IAM_POLICY]["Statement"]),
        ("old iamadmin", old[IAMADMIN_POLICY]["Statement"]),
    ):
        for statement in statements:
            probes += [
                Case(f"{version} {statement['Sid']} {item.action} {item.resource}", item, True)
                for item in coverage_requests(statement, policy_cases.USER_CONTEXT)
            ]
    held_new, held_old = policy_cases.principals(documents)["user"], policy_cases.principals(old)["user"]
    return [
        f"{case.label}: {decide(held_new, case.request).effect} now, {decide(held_old, case.request).effect} before"
        for case in probes
        if decide(held_new, case.request).effect != decide(held_old, case.request).effect
    ]


def check_same_rows_as_merge_baseline(
    documents: dict[str, dict[str, Any]], baseline_iam: Path = BASELINE_IAM, baseline_admin: Path = BASELINE_IAMADMIN
) -> list[str]:
    """The merged policy holds no row (effect, action, resource, condition) that the old pair did not hold, and the old pair held no row that the merged policy
    lacks except an explicit PassRole to ECS tasks that the statement ``PassProjectRolesToEcsTasks`` covers. The request cases cannot see a condition on a key
    that no case sends; the rows can."""
    old = merge_baseline_documents(documents, baseline_iam, baseline_admin)
    now = statement_rows([documents[IAM_POLICY]])
    before = statement_rows([old[IAM_POLICY], old[IAMADMIN_POLICY]])
    covering = [
        json.loads(row)
        for statement in documents[IAM_POLICY]["Statement"]
        if statement["Sid"] == SUBSUMING_STATEMENT
        for row in statement_rows([{"Version": "2012-10-17", "Statement": [statement]}])
    ]
    problems = [f"a row only in the merged IAM policy: {row}" for row in sorted(now - before)]
    for row in sorted(before - now):
        version, effect, action, resource, condition, _ = json.loads(row)
        covered = (
            effect == "Allow"
            and action == ["Action", "iam:PassRole"]
            and any(cover[2] == action and cover[4] == condition and glob_match(cover[3][1], resource[1]) for cover in covering)
        )
        if not covered:
            problems.append(f"a row only in the old IAM policies and not covered by {SUBSUMING_STATEMENT}: {row}")
    return problems


BASELINE_EC2 = REPO_ROOT / "tests" / "fixtures" / "healthcare_hai_prediction_ec2_policy_before_merge.json"
BASELINE_EC2NETWORK = REPO_ROOT / "tests" / "fixtures" / "healthcare_hai_prediction_ec2network_policy_before_merge.json"
EC2_NOT_LISTED = REPO_ROOT / "tests" / "fixtures" / "ec2_merge_not_listed_pairs.json"
EC2_POLICY = "healthcare_hai_prediction_ec2_policy"
EC2NETWORK_POLICY = "healthcare_hai_prediction_ec2network_policy"
# The EC2 resource types that the merged policy and the old pair name, and the contexts that a request for them carries in the project's policies.
EC2_TYPES = (
    "vpc", "subnet", "internet-gateway", "route-table", "security-group", "security-group-rule", "vpc-endpoint", "network-interface", "launch-template",
    "volume", "elastic-ip", "instance", "snapshot",
)  # fmt: skip


def ec2_merge_baseline_documents(documents: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """The two EC2 policies from ea02a40 with the current tagging and removal changes applied to ec2."""
    old = dict(documents)
    old[EC2_POLICY] = render_template(BASELINE_EC2.read_text(encoding="utf-8"), policy_cases.VALUES, check_size=False)
    old[EC2NETWORK_POLICY] = render_template(BASELINE_EC2NETWORK.read_text(encoding="utf-8"), policy_cases.VALUES, check_size=False)
    return old


def ec2_merge_probes(documents: dict[str, dict[str, Any]], old: dict[str, dict[str, Any]], cases: list[policy_cases.Case]) -> list[Request]:
    """Every project user case, a request from each action and resource of each statement of the old pair, and each allowed action of either version on each
    EC2 resource type with each context that a request for a type can carry (no tag, the project tag on the resource, the project tag in the request, and the
    project tag in the request while one creating action tags). The wildcard statements of the merged policy are probed by the grid, not by a sampled type."""
    probes = [case.request for case in cases if case.principal == "user"]
    users = (("old", old[EC2_POLICY]), ("old", old[EC2NETWORK_POLICY]), ("new", documents[EC2_POLICY]))
    actions: set[str] = set()
    for version, document in users:
        for statement in document["Statement"]:
            if statement["Effect"] == "Allow":
                actions |= set(as_list(statement["Action"]))
            if "Resource" not in statement or (version == "new" and ":*/*" in json.dumps(statement["Resource"])):
                continue
            probes += coverage_requests(statement, policy_cases.USER_CONTEXT)
    tagged: dict[str, tuple[str, ...]] = {"aws:RequestTag/Project": (policy_cases.P,), "aws:TagKeys": ("Project",)}
    contexts: list[dict[str, tuple[str, ...]]] = [
        {},
        {"aws:ResourceTag/Project": (policy_cases.P,)},
        {"aws:ResourceTag/Project": ("other_project",)},
        tagged,
        {**tagged, "ec2:IsLaunchTemplateResource": ("true",)},
        {"ec2:IsLaunchTemplateResource": ("true",)},
        *({**tagged, "ec2:CreateAction": (action,)} for action in json.loads(EC2_NOT_LISTED.read_text(encoding="utf-8"))["create_action_types"]),
        {**tagged, "ec2:CreateAction": ("RunInstances",)},
        {**tagged, "ec2:CreateAction": ("CreateKeyPair",)},
    ]
    for action in sorted(actions):
        # AWS sends ec2:CreateAction only with CreateTags and ec2:IsLaunchTemplateResource only with RunInstances.
        sent = [
            context
            for context in contexts
            if ("ec2:CreateAction" not in context or action == "ec2:CreateTags")
            and ("ec2:IsLaunchTemplateResource" not in context or action == "ec2:RunInstances")
        ]
        for kind in EC2_TYPES:
            resource = policy_cases.arn("ec2", f"{kind}/x")
            probes += [Request(action, resource, merged_context(context, {"aws:username": (policy_cases.USER,)})) for context in sent]
    return probes


def ec2_merge_differences(documents: dict[str, dict[str, Any]], cases: list[policy_cases.Case]) -> list[Request]:
    """The probes on which the merged EC2 policy and the old pair decide differently (allowed or refused)."""
    old = ec2_merge_baseline_documents(documents)
    held_new, held_old = policy_cases.principals(documents)["user"], policy_cases.principals(old)["user"]
    return [probe for probe in ec2_merge_probes(documents, old, cases) if decide(held_new, probe).allowed != decide(held_old, probe).allowed]


def check_ec2_merge_differences(documents: dict[str, dict[str, Any]], cases: list[policy_cases.Case]) -> list[str]:
    """The one EC2 policy decides like the two it replaced except where a request pairs an action with a resource type that AWS never evaluates for it.

    The allowed differences are pinned in ``tests/fixtures/ec2_merge_not_listed_pairs.json``: the pairs of action and resource type that the AWS Service
    Authorization Reference does not list for the action (the lead's check of Dec 15 2026), and a CreateTags request on a network type whose
    ``ec2:CreateAction`` creates another type (the four types in ``closed_tag_types`` are denied, so no exemption covers them). Two grants came after the merge:
    the tags at a launch and a volume from a snapshot with the project tag. A request that the old pair allowed and the merged policy refuses, or a difference
    on any other pair, is a problem.
    """

    pinned = json.loads(EC2_NOT_LISTED.read_text(encoding="utf-8"))
    pairs = {tuple(pair) for pair in pinned["pairs"]}
    created = pinned["create_action_types"]
    old = ec2_merge_baseline_documents(documents)
    held_new, held_old = policy_cases.principals(documents)["user"], policy_cases.principals(old)["user"]
    problems = []
    for probe in ec2_merge_probes(documents, old, cases):
        now, before = decide(held_new, probe).allowed, decide(held_old, probe).allowed
        if now == before:
            continue
        kind = probe.resource.rsplit(":", 1)[-1].split("/", 1)[0]
        action_of_create = probe.sent("ec2:CreateAction", ("",))[0]
        pinned_pair = (probe.action, kind) in pairs
        impossible_tag = (
            probe.action == "ec2:CreateTags"
            and action_of_create in created
            and kind not in created[action_of_create]
            and kind not in pinned["closed_tag_types"]
        )
        launch_tag = (
            probe.action == "ec2:CreateTags"
            and action_of_create == "RunInstances"
            and kind in pinned["launch_tag_types"]
            and probe.sent("aws:RequestTag/Project") == (policy_cases.P,)
            and "Project" in probe.sent("aws:TagKeys")
        )
        snapshot_volume = (
            [probe.action, kind] == pinned["snapshot_volume_pair"]
            and probe.resource.startswith(f"arn:aws:ec2:{policy_cases.R}::snapshot/")
            and probe.sent("aws:ResourceTag/Project") == (policy_cases.P,)
        )
        if before and not now:
            problems.append(f"narrowed: {probe.action} on {kind}: allowed before, refused now")
        elif not (pinned_pair or impossible_tag or launch_tag or snapshot_volume):
            problems.append(
                f"widened: {probe.action} on {kind} with {sorted(probe.context)}: refused before, allowed now, and the pair is not in the pinned list"
            )
    return sorted(set(problems))


SSM_POLICY = "healthcare_hai_prediction_ssm_policy"
# The three Parameter Store policies of commit 53c9b7a (integrate/round11) that the one ssm policy replaced.
BASELINE_SSM_FILES = {
    SSM_POLICY: REPO_ROOT / "tests" / "fixtures" / "healthcare_hai_prediction_ssm_policy_53c9b7a.json",
    "healthcare_hai_prediction_ssmcap_policy": REPO_ROOT / "tests" / "fixtures" / "healthcare_hai_prediction_ssmcap_policy_53c9b7a.json",
    "healthcare_hai_prediction_ssmforward_policy": REPO_ROOT / "tests" / "fixtures" / "healthcare_hai_prediction_ssmforward_policy_53c9b7a.json",
}
PARAMETER_ACTION_NAMES = ("GetParameter", "PutParameter", "GetParameters", "GetParametersByPath", "GetParameterHistory", "DeleteParameter", "DeleteParameters")


def ssm_baseline_documents(documents: dict[str, dict[str, Any]], baseline: Mapping[str, Path] = BASELINE_SSM_FILES) -> dict[str, dict[str, Any]]:
    """The documents with the three Parameter Store policies of commit 53c9b7a in place of the one ssm policy."""
    old = dict(documents)
    for name, path in baseline.items():
        old[name] = render_template(path.read_text(encoding="utf-8"), policy_cases.VALUES, check_size=False)
    return old


def parameter_paths(value: Any) -> set[str]:
    """Every parameter path under the project folder in an input value: a string, or the strings of a list or of a map's keys and values at any depth."""
    if isinstance(value, str):
        return {value} if value.startswith(f"/{policy_cases.P}/") else set()
    if isinstance(value, dict):
        return {path for key, item in value.items() for path in parameter_paths(key) | parameter_paths(item)}
    if isinstance(value, list):
        return {path for item in value for path in parameter_paths(item)}
    return set()


def defined_parameter_names(stack: Path | None = None) -> set[str]:
    """Every parameter name that Terraform defines under the project folder: the paths of every input (a string, a list or a map) and the pseudonym key
    versions."""
    variables = stack_values(stack or initialized_iam_stack())["variables"]
    names = {path for value in variables.values() for path in parameter_paths(value)}
    names |= {f"{variables[secret_store.PSEUDONYM_PREFIX_VARIABLE]}{version}" for version in ("v1", "v2")}
    return names


def ssm_probes(documents: dict[str, dict[str, Any]], old: dict[str, dict[str, Any]], cases: list[policy_cases.Case]) -> list[Case]:
    """Every project user case, a request for each action and resource of every statement of either version, and each parameter action and each tag action
    (without tags, with the project tags and with another tag) on each defined name. ``check_own_session_statements`` judges the own sessions instead."""
    probes = [case for case in cases if case.principal == "user"]
    for version, source, services in (("new", documents, (SSM_POLICY,)), ("old", old, tuple(BASELINE_SSM_FILES))):
        for name in services:
            for statement in source[name]["Statement"]:
                probes += [
                    Case(f"{version} {statement['Sid']} {item.action} {item.resource}", item, True)
                    for item in coverage_requests(statement, policy_cases.USER_CONTEXT)
                ]
    for name in sorted(defined_parameter_names()):
        for action in PARAMETER_ACTION_NAMES:
            for flag in (None, "true", "false"):
                if flag is not None and action != "PutParameter":
                    continue
                request = policy_cases.request(f"ssm:{action}", parameter_arn(name), extra={"ssm:Overwrite": flag} if flag else None, region=None)
                probes.append(Case(f"defined {name} {action} {flag}", request, True))
        for action in policy_cases.SECRET_METADATA_ACTIONS:
            for label, tags in (("no tags", None), ("the project tags", policy_cases.SECRET_METADATA_TAGS), ("another tag", policy_cases.OTHER_TAG)):
                request = policy_cases.request(f"ssm:{action}", parameter_arn(name), tags=tags, region=None)
                probes.append(Case(f"defined {name} {action} with {label}", request, True))
    return [case for case in probes if not policy_cases.covers_own_session(case.request.action)]


def ssm_decision_differences(documents: dict[str, dict[str, Any]], cases: list[policy_cases.Case]) -> list[tuple[Case, bool, bool]]:
    """The probes that the one ssm policy decides otherwise than the three policies of commit 53c9b7a: the case, the old and the new answer (allowed or not)."""
    old = ssm_baseline_documents(documents)
    held_new, held_old = policy_cases.principals(documents)["user"], policy_cases.principals(old)["user"]
    found = []
    for case in ssm_probes(documents, old, cases):
        before, after = decide(held_old, case.request).allowed, decide(held_new, case.request).allowed
        if before != after:
            found.append((case, before, after))
    return found


def is_widening(case: Case, before: bool, after: bool, defined: set[str]) -> bool:
    """Accept the undefined-name widening of Dec 18 and the six adoption names of Dec 19 only."""
    # No role gains access. Removing tags is still denied on all six.
    if case.request.resource in {policy_cases.parameter(name) for name in policy_cases.ADOPTED_PARAMETERS}:
        return (
            case.principal == "user"
            and not before
            and after
            and case.request.action in ("ssm:GetParameter", "ssm:PutParameter", "ssm:ListTagsForResource", "ssm:AddTagsToResource")
            and set(case.request.sent("aws:TagKeys")) <= policy_cases.SECRET_METADATA_TAGS.keys()
        )
    folder = f"parameter/{policy_cases.PARAMETER_FOLDER}/"
    resource = case.request.resource
    name = resource.split(":parameter", 1)[-1]
    return (
        not before
        and after
        and case.request.action in ("ssm:GetParameter", "ssm:PutParameter", *(f"ssm:{action}" for action in policy_cases.SECRET_METADATA_ACTIONS))
        and f"parameter{name}".startswith(folder)
        and name not in defined
        and not name.startswith(f"/{policy_cases.PARAMETER_FOLDER}/{policy_cases.PSEUDONYM_KEY_PREFIX}")
        and name.rsplit("/", 1)[-1] != "current_code_run"
    )


def check_adoption_scope() -> list[str]:
    """Pin the baseline exception independently of the policy, including requests currently denied by both versions."""
    defined = defined_parameter_names()
    problems = []
    adopted = (
        "openmetadata_admin_password",
        "openmetadata_db_password",
        "airflow_admin",
        "mlflow_metadata_reader_password",
        "openmetadata_bot_lineage",
        "openmetadata_bot_ingestion",
    )
    if sorted(adopted) != sorted(policy_cases.ADOPTED_PARAMETERS):
        problems.append("the approved widening must name exactly the six adopted parameters")
    changes = ("GetParameter", "PutParameter", "ListTagsForResource", "AddTagsToResource")
    for name in (*adopted, "host_launch_hold", "services_apply_lock", "pseudonym_key_v1", "current_code_run", "redis_password"):
        for action in (*changes, "RemoveTagsFromResource", "DeleteParameter", "GetParameterHistory"):
            probe = Case(f"{action} {name}", policy_cases.request("ssm:" + action, policy_cases.parameter(name), region=None), True)
            if is_widening(probe, False, True, defined) != (name in adopted and action in changes) or is_widening(probe, True, False, defined):
                problems.append(probe.label)
    for name in adopted:
        resource = policy_cases.parameter(name)
        for action in changes:
            other_principal = Case(
                f"{action} {name} by a role", policy_cases.request("ssm:" + action, resource, region=None), True, principal="lakehouse_reader"
            )
            if is_widening(other_principal, False, True, defined):
                problems.append(other_principal.label)
        other_tag = Case(
            f"AddTagsToResource {name} with another tag key", policy_cases.request("ssm:AddTagsToResource", resource, policy_cases.OTHER_TAG, region=None), True
        )
        if is_widening(other_tag, False, True, defined):
            problems.append(other_tag.label)
    return problems


def check_own_session_statements(documents: dict[str, dict[str, Any]]) -> list[str]:
    """The project user's policies hold each approved statement about own sessions once, word for word, and no other statement that can decide one."""
    held = [
        (name, document["Version"], statement)
        for name, document in policy_cases.user_documents(documents).items()
        for statement in document["Statement"]
        if "NotAction" in statement or any(policy_cases.covers_own_session(action) for action in as_list(statement["Action"]))
    ]
    approved = policy_cases.APPROVED_OWN_SESSION_STATEMENTS
    problems = [f"session statement not approved: {json.dumps(record)}" for record in held if record not in approved]
    return problems + [f"approved session statement held {held.count(record)} times: {json.dumps(record)}" for record in approved if held.count(record) != 1]


def check_same_decisions_as_ssm_baseline(documents: dict[str, dict[str, Any]], cases: list[policy_cases.Case]) -> list[str]:
    """Compare with commit 53c9b7a, except for the undefined names and the six adopted names."""
    defined = defined_parameter_names()
    return [
        f"{case.label}: {'allowed' if after else 'refused'} now, {'allowed' if before else 'refused'} before"
        for case, before, after in ssm_decision_differences(documents, cases)
        if not is_widening(case, before, after, defined)
    ]


def ssm_widening(documents: dict[str, dict[str, Any]], cases: list[policy_cases.Case]) -> list[str]:
    """Report both accepted widenings, one line per action and name."""
    defined = defined_parameter_names()
    return sorted(
        {
            f"{case.request.action} {case.request.resource.split(':parameter', 1)[-1]}"
            for case, before, after in ssm_decision_differences(documents, cases)
            if is_widening(case, before, after, defined)
        }
    )


def check_defined_parameters_are_decided(documents: dict[str, dict[str, Any]], stack: Path | None = None) -> list[str]:
    """Check reads, writes and each tag action for every parameter name defined by a Terraform input.

    A name that the approved lists place nowhere is a problem: the folder grants would carry it by default, so each new name needs a decision here.
    """
    values = stack_values(stack or initialized_iam_stack())
    names = {*values["parameter_names"], *values["parameter_prefixes"], *defined_parameter_names(stack)}
    folder = f"/{policy_cases.PARAMETER_FOLDER}/"
    adopted = {folder + name for name in policy_cases.ADOPTED_PARAMETERS}
    tagged = {folder + name for name in (*policy_cases.PARAMETERS, *policy_cases.AWS_POLARIS_PARAMETERS)}
    read_write = tagged | adopted
    read_write |= {folder + policy_cases.HOST_LAUNCH_HOLD, folder + policy_cases.SERVICES_APPLY_LOCK}
    actions = ("GetParameter", "PutParameter", *policy_cases.SECRET_METADATA_ACTIONS)
    held = policy_cases.principals(documents)["user"]
    problems = []
    for name in sorted(names):
        expected: tuple[bool, ...]
        if name.startswith(f"{folder}{policy_cases.PSEUDONYM_KEY_PREFIX}"):
            expected = (False, False)
        elif name in read_write:
            expected = (True, True)
        else:
            problems.append(f"{name}: a Terraform input defines it and no approved list or deny decides it")
            continue
        expected += (True, True, False) if name in adopted else (name in tagged,) * len(policy_cases.SECRET_METADATA_ACTIONS)
        got = tuple(
            decide(held, policy_cases.request(f"ssm:{action}", parameter_arn(name), tags=policy_cases.SECRET_METADATA_TAGS, region=None)).allowed
            for action in actions
        )
        if got != expected:
            problems.append(f"{name}: {', '.join(actions)} allowed {got}, expected {expected}")
    return problems


def check_cases_repeat(operations: dict[str, list[Any]]) -> list[str]:
    """A second call of the case generators yields the same cases as the first: a module-level generator is spent after one pass."""
    first = [case.label for case in policy_cases.all_cases(operations)]
    second = [case.label for case in policy_cases.all_cases(operations)]
    return [] if first == second else [f"the case generators yield {len(first)} cases on the first call and {len(second)} on the second"]


REFUSED_VALUE = "Invalid value for variable"


def stack_accepts(stack: Path, overrides: dict[str, str], environment: str = "prod") -> bool:
    """Whether the variable validations accept the inputs of the plan tests in ``environment`` with ``overrides``, as ``terraform console`` evaluates them."""
    project = role_boundary_checks.STACK_VARIABLES["project_name"]
    inputs = {**role_boundary_checks.STACK_VARIABLES, "environment": environment, "aws_profile": f"{project}_{environment}", **overrides}
    try:
        console_json(stack, "var.project_name", inputs)
    except TerraformError as error:
        if REFUSED_VALUE in str(error):
            return False
        raise
    return True


def longest_accepted(low: int, high: int, accepts: Callable[[int], bool]) -> int:
    """The largest length from ``low`` to ``high`` that ``accepts``, found by bisection. Shorter lengths than an accepted one are accepted too."""
    if not accepts(low):
        raise TerraformError(f"the variable validations refuse the shortest value, of {low} characters")
    while low < high:
        middle = (low + high + 1) // 2
        if accepts(middle):
            low = middle
        else:
            high = middle - 1
    return low


@functools.cache
def evaluated_name_bounds(stack: Path, environment: str = "prod") -> dict[str, str]:
    """The longest values that the variable validations of the IAM stack accept, as placeholder values of that length, found by asking Terraform.

    A boundary policy grows with the length of these names and with nothing else, so one rendering at the bounds is its largest size. The project name is
    capped so that the longest role name fits the 64 characters of an IAM role name, the bucket name by the S3 limit and the region code by its own
    validation. Each bound is the largest length that ``terraform console`` accepts with the inputs of the plan tests in ``environment``, the environment
    that the size is rendered for: a validation can tighten a bound in one environment only.
    """

    def region(length: int) -> str:
        return "ab-" + "c" * (length - 5) + "-1"

    def project(length: int) -> dict[str, str]:
        return {"project_name": "p" * length, "aws_profile": "p" * length + f"_{environment}"}

    def accepted(length: int, make: Callable[[int], dict[str, str]]) -> bool:
        return stack_accepts(stack, make(length), environment)

    longest_region = region(longest_accepted(8, 40, lambda length: accepted(length, lambda n: {"aws_region": region(n)})))
    return {
        "AWS_REGION": longest_region,
        "AWS_ACCOUNT_ID": "9" * 12,
        "PROJECT_NAME": "p" * longest_accepted(3, 64, lambda length: accepted(length, project)),
        "ENVIRONMENT": environment,
        "DATA_BUCKET_NAME": "b" * longest_accepted(3, 63, lambda length: accepted(length, lambda n: {"data_bucket_name": "b" * n})),
        "DATA_KEY_ARN": f"arn:aws:kms:{longest_region}:{'9' * 12}:key/{'k' * 36}",
    }


def name_bounds(stack: Path | None = None, environment: str = "prod") -> dict[str, str]:
    return evaluated_name_bounds(stack or initialized_iam_stack(), environment)


def supported_environments() -> list[str]:
    """The environments that the IAM stack supports, as Terraform evaluates them: every size bound is held in each."""
    return list(stack_values(initialized_iam_stack())["environments"])


def boundary_sizes(directory: Path = BOUNDARY_DIRECTORY) -> dict[str, dict[str, int]]:
    """The characters of each boundary policy that IAM counts, rendered for each environment with the longest account, region, project and bucket names that
    environment accepts and the names of the reviewed preparation (config/aws/iam_preparation.json).

    Longer preparation names can be valid one by one and still make a family boundary too large; the plan refuses those with the size precondition of the
    output project_boundary_size (infra/iam/project_boundaries.tf), which the plan test project_role_boundaries holds at the longest inputs.
    """
    return {
        environment: {
            path.stem: non_whitespace_length(render_template(path.read_text(encoding="utf-8"), name_bounds(environment=environment), check_size=False))
            for path in sorted(directory.glob("*.json"))
        }
        for environment in supported_environments()
    }


def precondition_sizes() -> dict[str, dict[str, int]]:
    """The count of each family boundary that the plan's size precondition holds (``local.project_boundary_size``), for each environment with the inputs
    that ``boundary_sizes`` renders the administrator's documents from."""
    sizes = {}
    for environment in supported_environments():
        values = name_bounds(environment=environment)
        inputs = stack_inputs(values)
        sizes[environment] = console_json(initialized_iam_stack(), "local.project_boundary_size", inputs)
    return sizes


def check_precondition_sizes() -> list[str]:
    """The plan's size precondition counts each family boundary exactly as IAM counts the document the administrator applies, in each environment."""
    try:
        counted = precondition_sizes()
    except TerraformError as error:
        return [f"the size precondition cannot be evaluated at the supported name bounds: {error}"]
    rendered = boundary_sizes()
    return [
        f"{family} ({environment}): the plan's size precondition counts {size} characters, the administrator's document has {applied}"
        for environment, families in counted.items()
        for family, size in families.items()
        if size != (applied := rendered[environment].get(f"healthcare_hai_prediction_{family}_boundary_policy"))
    ]


def check_boundary_sizes(directory: Path = BOUNDARY_DIRECTORY) -> list[str]:
    """Each boundary policy of the reviewed preparation stays under the managed policy limit at the supported name bounds in each environment."""

    def description(environment: str) -> str:
        return ", ".join(f"{key.lower()} {len(value)}" for key, value in name_bounds(environment=environment).items() if key != "ENVIRONMENT")

    return [
        f"{name} ({environment}): {size} characters over the {MAX_POLICY_CHARACTERS} limit at the supported name bounds ({description(environment)})"
        for environment, sizes in boundary_sizes(directory).items()
        for name, size in sizes.items()
        if size > MAX_POLICY_CHARACTERS
    ]


def ecs_policy_sizes(directory: Path = POLICY_DIRECTORY) -> dict[str, int]:
    """The characters of the project ECS policy that IAM counts, rendered for each environment with the longest names that environment accepts."""
    text = (directory / ECS_POLICY_FILE).read_text(encoding="utf-8")
    return {
        environment: non_whitespace_length(render_template(text, name_bounds(environment=environment), check_size=False))
        for environment in supported_environments()
    }


def check_ecs_policy_size(directory: Path = POLICY_DIRECTORY) -> list[str]:
    """The project ECS policy stays under the managed policy limit at the supported name bounds in each environment, not only for one fixture."""

    def description(environment: str) -> str:
        return ", ".join(f"{key.lower()} {len(value)}" for key, value in name_bounds(environment=environment).items() if key != "ENVIRONMENT")

    return [
        f"{ECS_POLICY_FILE} ({environment}): {size} characters over the {MAX_POLICY_CHARACTERS} limit at the supported name bounds ({description(environment)})"
        for environment, size in ecs_policy_sizes(directory).items()
        if size > MAX_POLICY_CHARACTERS
    ]


def run_planted_defect(
    documents: dict[str, dict[str, Any]],
    cases: list[policy_cases.Case],
    operations: dict[str, list[Request]],
    description: str,
    label_prefix: str,
    mutation: policy_cases.Mutation,
) -> dict[str, Any]:
    """Plant one defect in a copy of the policies and record which cases it fails.

    A plant whose target is not in the policies (a policy, a statement that was renamed or removed, a text that moved) raises ``TargetNotFound`` with the
    defect's name: it changed nothing, so it must not count as an uncaught defect.
    """
    mutated = copy.deepcopy(documents)
    try:
        mutation(mutated)
    except policy_cases.TargetNotFound as error:
        raise policy_cases.TargetNotFound(f"planted defect '{description}': {error}") from error
    except KeyError as error:
        raise policy_cases.TargetNotFound(f"planted defect '{description}': target not found, no policy document {error.args[0]!r}") from error
    if mutated == documents:
        raise policy_cases.TargetNotFound(f"planted defect '{description}': target not found, the plant changed no policy")
    caught = evaluate_cases(mutated, cases)
    inventory = check_inventory(mutated, operations)
    intended = [item["label"] for item in caught if item["label"].startswith(label_prefix)]
    return {
        "defect": description,
        "intended_case_prefix": label_prefix,
        "cases_failed": len(caught),
        "inventory_problems": len(inventory),
        "caught_by_intended_case": bool(intended),
        "intended_failing_cases": intended,
        "first_failing_cases": [item["label"] for item in caught[:3]],
        "caught": bool(intended),
    }


def run_suite(output: Path, script_defects: str = "all", script_workers: int = 1, role_boundaries: str = "all", boundary_workers: int = 1) -> dict[str, Any]:
    """Evaluate the shipped policies, then every planted defect, and return the report.

    ``script_defects`` is ``all`` (the script defects run here, ``script_workers`` at a time) or ``sharded`` (hosted CI runs them in the shard jobs of
    ``policy_script_defects``, so the report records that and they do not count here). ``role_boundaries`` is the same for the role boundary check and its
    planted defects (``boundary_workers`` items at a time; the shard jobs of ``policy_role_boundaries`` run them when ``sharded``). The report lists the wall
    seconds and the CPU seconds of every phase under ``phase_timings``, so a hosted run shows where its time goes.
    """
    started_at = datetime.now(UTC)
    started = time.perf_counter()
    timer = PhaseTimer()
    with timer.phase("approved_requests"):
        operations = policy_cases.approved_requests()
    with timer.phase("load_all"):
        documents = load_all()
    with timer.phase("cases"):
        cases = [*policy_cases.all_cases(operations), *policy_cases.coverage_cases(documents)]
    with timer.phase("evaluate_cases"):
        failures = evaluate_cases(documents, cases)
    with timer.phase("request_context_cases"):
        context_checks = [
            {"label": label, "passed": item.context == merged_context(expected), "expected": expected, "observed": dict(item.context)}
            for label, item, expected in policy_cases.request_context_cases()
        ]
    input_states: dict[str, Any] = {}
    problems: list[str] = []
    for label, check in (
        ("check_inventory", lambda: check_inventory(documents, operations)),
        ("check_sizes", check_sizes),
        ("check_cases_repeat", lambda: check_cases_repeat(operations)),
        ("check_same_decisions_as_baseline", lambda: check_same_decisions_as_baseline(documents, cases)),
        ("check_same_rows_as_baseline", lambda: check_same_rows_as_baseline(documents)),
        ("check_same_decisions_as_merge_baseline", lambda: check_same_decisions_as_merge_baseline(documents, cases)),
        ("check_same_rows_as_merge_baseline", lambda: check_same_rows_as_merge_baseline(documents)),
        ("check_ec2_merge_differences", lambda: check_ec2_merge_differences(documents, cases)),
        ("check_adoption_scope", check_adoption_scope),
        ("check_own_session_statements", lambda: check_own_session_statements(documents)),
        ("check_same_decisions_as_ssm_baseline", lambda: check_same_decisions_as_ssm_baseline(documents, cases)),
        ("check_defined_parameters_are_decided", lambda: check_defined_parameters_are_decided(documents)),
        ("check_boundary_sizes", check_boundary_sizes),
        ("check_precondition_sizes", check_precondition_sizes),
        ("check_ecs_policy_size", check_ecs_policy_size),
        ("check_names", lambda: check_names(documents)),
        ("check_name_source", check_name_source),
        ("check_roles", check_roles),
        ("check_path_scope", lambda: check_path_scope(documents)),
        ("check_session_documents", lambda: check_session_documents(documents)),
        ("check_delivery_roles", check_delivery_roles),
    ):
        with timer.phase(label):
            problems += check()
    boundary_source_defects: list[dict[str, Any]] = []
    if role_boundaries == "sharded":
        boundary_report: dict[str, Any] = {"sharded": True, "where": "the policy_role_boundaries shard jobs and their combine step"}
    else:
        boundary_report = {"sharded": False, "workers": boundary_workers}
        with timer.phase("check_role_boundaries"):
            problems += role_boundary_shards.check_role_boundaries_pool(workers=boundary_workers, report=input_states)
        with timer.phase("role_boundary_defects"):
            boundary_source_defects = role_boundary_shards.role_boundary_defects_pool(workers=boundary_workers)
    with timer.phase("name_defects"):
        name_checks = name_defects(documents)
    # The comparison with the old one-file policy must see a lost deny, a lost allow, a widened resource and a changed condition of the merged policy.
    split_defects = {}
    with timer.phase("baseline_comparison_defects"):
        for description, edit in {
            "the percent sign deny is lost": lambda copy_: policy_cases.drop(copy_, "s3", "DenyPercentSignInSingleCopyKeys"),
            "the single-copy read is lost": lambda copy_: policy_cases.drop(copy_, "s3", "ReadSingleCopyContentObjects"),
            "the percent sign deny applies only with the if-none-match header": lambda copy_: policy_cases.by_sid(
                copy_, "s3", "DenyPercentSignInSingleCopyKeys"
            ).update(Condition={"Null": {"s3:if-none-match": "false"}}),
            "a single-copy read widens to the bucket": lambda copy_: policy_cases.by_sid(copy_, "s3", "ReadSingleCopyContentObjects").update(
                Resource=f"arn:aws:s3:::{policy_cases.B}/*"
            ),
            "the percent sign deny applies only without secure transport": lambda copy_: policy_cases.by_sid(
                copy_, "s3", "DenyPercentSignInSingleCopyKeys"
            ).update(Condition={"BoolIfExists": {"aws:SecureTransport": "false"}}),
        }.items():
            changed = copy.deepcopy(documents)
            edit(changed)
            split_defects[description] = bool(check_same_decisions_as_baseline(changed, cases) or check_same_rows_as_baseline(changed))
    # The comparison with the two IAM policies before the merge must see a lost deny, a lost allow, a widened resource and a changed condition.
    merge_defects = {}
    with timer.phase("merge_comparison_defects"):
        iam = "iam"
        for description, edit in {
            "the self-escalation deny is lost": lambda copy_: policy_cases.drop(copy_, iam, "DenySelfEscalation"),
            "the path denial is lost": lambda copy_: policy_cases.drop(copy_, iam, "DenyPathedIdentities"),
            "the boundary removal deny is lost": lambda copy_: policy_cases.drop(copy_, iam, "DenyBoundaryRemovalAndReplacement"),
            "the delegated administrator statement is lost": lambda copy_: policy_cases.drop(copy_, iam, "ManageProjectRolesInsideTheBoundary"),
            "the snapshot role pass is lost": lambda copy_: policy_cases.drop(copy_, iam, "PassSnapshotRoleToDataLifecycleManager"),
            "a boundary is lost from the boundary condition": lambda copy_: policy_cases.by_sid(copy_, iam, "ManageProjectRolesInsideTheBoundary")["Condition"][
                "StringEquals"
            ]["iam:PermissionsBoundary"].pop(),
            "the ECS pass loses its service condition": lambda copy_: policy_cases.by_sid(copy_, iam, "PassProjectRolesToEcsTasks").pop("Condition"),
            "the ECS pass widens to every role": lambda copy_: policy_cases.by_sid(copy_, iam, "PassProjectRolesToEcsTasks").update(
                Resource=f"arn:aws:iam::{policy_cases.A}:role/*"
            ),
            "the simulation widens to every role": lambda copy_: policy_cases.by_sid(copy_, iam, "SimulateProjectPrincipals").update(Resource="*"),
            "a deny applies only with secure transport": lambda copy_: policy_cases.by_sid(copy_, iam, "DenySelfEscalation").update(
                Condition={"BoolIfExists": {"aws:SecureTransport": "false"}}
            ),
        }.items():
            changed = copy.deepcopy(documents)
            edit(changed)
            merge_defects[description] = bool(check_same_decisions_as_merge_baseline(changed, cases) or check_same_rows_as_merge_baseline(changed))
    # The comparison of the one EC2 policy with the old pair must see a closed pair opened, a new action and a lost action.
    ec2_merge_defects = {}
    with timer.phase("ec2_merge_comparison_defects"):

        def add_change_action(action: str) -> Callable[[dict[str, dict[str, Any]]], None]:
            def edit(copy_: dict[str, dict[str, Any]]) -> None:
                statement = policy_cases.by_sid(copy_, "ec2", "Change")
                statement["Action"] = [*as_list(statement["Action"]), action]

            return edit

        for description, edit in {
            "tags at a launch reach every resource type": lambda copy_: policy_cases.drop(copy_, "ec2", "DenyLaunchTags"),
            "the denial of the instance and snapshot pairs is lost": lambda copy_: policy_cases.drop(copy_, "ec2", "DenyInstances"),
            "the denial of network tags on volumes and addresses is lost": lambda copy_: policy_cases.drop(copy_, "ec2", "DenyNetTags"),
            "the change statement gains RunInstances": add_change_action("ec2:RunInstances"),
            "the change statement gains DeleteSnapshot": add_change_action("ec2:DeleteSnapshot"),
            "the create statement gains CreateKeyPair": lambda copy_: policy_cases.by_sid(copy_, "ec2", "CreateAndTag")["Action"].append("ec2:CreateKeyPair"),
            "the change statement loses ModifyVpcAttribute": lambda copy_: policy_cases.by_sid(copy_, "ec2", "Change").update(
                Action=[a for a in as_list(policy_cases.by_sid(copy_, "ec2", "Change")["Action"]) if a != "ec2:ModifyVpcAttribute"]
            ),
        }.items():
            changed = copy.deepcopy(documents)
            edit(changed)
            ec2_merge_defects[description] = bool(check_ec2_merge_differences(changed, cases))
    ssm_defects: dict[str, bool] = {}
    with timer.phase("ssm_baseline_comparison_defects"):
        for description, edit in {
            "the folder grant is lost": lambda copy_: policy_cases.drop(copy_, "ssm", policy_cases.PROJECT_FOLDER_STATEMENT),
            "the folder grant reaches every project": lambda copy_: policy_cases.by_sid(copy_, "ssm", policy_cases.PROJECT_FOLDER_STATEMENT).update(
                Resource=f"arn:aws:ssm:{policy_cases.R}:{policy_cases.A}:parameter/*"
            ),
            "the pseudonym key deny is lost": lambda copy_: policy_cases.drop(copy_, "ssm", policy_cases.PROTECTED_STATEMENT),
            "the adopted tag removal deny is lost": lambda copy_: policy_cases.drop(copy_, "ssm", policy_cases.ADOPTED_TAG_REMOVAL_DENY),
            "the apply lock loses its delete": lambda copy_: policy_cases.by_sid(copy_, "ssm", policy_cases.SERVICES_APPLY_LOCK_STATEMENT).update(
                Action=["ssm:PutParameter", "ssm:GetParameter"]
            ),
            "a forward document is lost": lambda copy_: policy_cases.by_sid(copy_, "ssm", "PortForwardDocumentsOnly").update(
                Resource=as_list(policy_cases.by_sid(copy_, "ssm", "PortForwardDocumentsOnly")["Resource"])[1:]
            ),
            "the session policy loses a condition": lambda copy_: policy_cases.by_sid(copy_, "ssm", "PortForwardToProjectHost").pop("Condition"),
            "the host image read is lost": lambda copy_: policy_cases.drop(copy_, "ssm", "ReadHostImage"),
            "the metadata listing loses its region condition": lambda copy_: policy_cases.by_sid(copy_, "ssm", policy_cases.DESCRIBE_STATEMENT).pop(
                "Condition"
            ),
            "the secret metadata grant loses its tag condition": lambda copy_: policy_cases.by_sid(copy_, "ssm", policy_cases.OWNED_METADATA_STATEMENT).pop(
                "Condition"
            ),
            "the secret metadata grant reaches every folder": lambda copy_: policy_cases.by_sid(copy_, "ssm", policy_cases.OWNED_METADATA_STATEMENT).update(
                Resource=f"arn:aws:ssm:{policy_cases.R}:{policy_cases.A}:parameter/*"
            ),
            "the unmanaged metadata deny is lost": lambda copy_: policy_cases.drop(copy_, "ssm", policy_cases.UNMANAGED_METADATA_DENY),
            "the protected deny loses the tag actions": lambda copy_: policy_cases.by_sid(copy_, "ssm", policy_cases.PROTECTED_STATEMENT).update(
                Action=["ssm:GetParameter", "ssm:PutParameter"]
            ),
            "the forward document read is lost": lambda copy_: policy_cases.drop(copy_, "ssm", "ReadProjectForwardDocuments"),
        }.items():
            changed = copy.deepcopy(documents)
            edit(changed)
            ssm_defects[description] = bool(check_same_decisions_as_ssm_baseline(changed, cases) or check_defined_parameters_are_decided(changed))
    ssm_widened = ssm_widening(documents, cases)
    defects = []
    with timer.phase("planted_defects"):
        for description, (label_prefix, mutation) in policy_cases.planted_defects().items():
            defects.append(run_planted_defect(documents, cases, operations, description, label_prefix, mutation))
    if script_defects == "sharded":
        script_report: dict[str, Any] = {"sharded": True, "where": "the policy_script_defects shard jobs and their combine step"}
        scripts_ok = True
    else:
        with timer.phase("script_defects"), temporary_workspace("policy_script_defects_") as scratch:
            script_report = run_script_defects(scratch, workers=script_workers)
        scripts_ok = script_defects_passed(script_report)
    names_ok = all(item["caught"] for item in name_checks) and all(
        item.get("right_values_pass_the_names_check", True)
        and item.get("identical_with_the_real_project_name", True)
        and item.get("missed_by_the_longest_fixture", True)
        for item in name_checks
    )
    passed = (
        all(split_defects.values())
        and all(merge_defects.values())
        and all(ec2_merge_defects.values())
        and all(ssm_defects.values())
        and not failures
        and not problems
        and all(item["caught"] for item in defects)
        and names_ok
        and scripts_ok
        and all(item["caught"] for item in boundary_source_defects)
        and all(item["passed"] for item in context_checks)
    )
    status = "passed" if passed else "failed"
    with timer.phase("report_sizes"):
        sizes_report = {
            "limit": MAX_POLICY_CHARACTERS,
            "names": {
                environment: {key: len(value) for key, value in name_bounds(environment=environment).items()} for environment in supported_environments()
            },
            "characters": boundary_sizes(),
            "size_precondition_characters": precondition_sizes(),
        }
        ecs_sizes_report = {"limit": MAX_POLICY_CHARACTERS, "characters": ecs_policy_sizes()}
    report = {
        "schema_version": 1,
        "scope": "per_service_iam_policies_offline",
        "status": status,
        "live_aws_tested": False,
        "started_at_utc": started_at.isoformat(),
        "code": code_revision(),
        "repeat_command": [
            ".venv/bin/python",
            "-m",
            "scripts.infrastructure.run_policy_e2e",
            "--output-directory",
            "<NEW_EVIDENCE_DIRECTORY>",
            "--script-defects",
            script_defects,
            "--script-workers",
            str(script_workers),
            "--role-boundaries",
            role_boundaries,
            "--boundary-workers",
            str(boundary_workers),
        ],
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
        "boundary_sizes_at_the_name_bounds": sizes_report,
        "ecs_policy_sizes_at_the_name_bounds": ecs_sizes_report,
        "planted_defects": defects,
        "planted_name_defects": name_checks,
        "baseline_comparison_defects_caught": split_defects,
        "merge_comparison_defects_caught": merge_defects,
        "ec2_merge_comparison_defects_caught": ec2_merge_defects,
        "ssm_baseline_comparison_defects_caught": ssm_defects,
        "ssm_intended_widening": ssm_widened,
        "role_boundary_activation_cases": input_states.get("activation_cases", {}),
        "planted_role_boundary_defects": boundary_source_defects,
        "role_boundary_tests": boundary_report,
        "script_tests": script_report,
        "phase_timings": timer.report(),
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
    parser.add_argument(
        "--script-defects", action=Once, choices=("all", "sharded"), default="all", help="sharded: the script defects run in their own CI shard jobs, not here"
    )
    parser.add_argument("--script-workers", type=int, default=default_workers(), help="script defects run at once (default half the processors)")
    parser.add_argument(
        "--role-boundaries",
        action=Once,
        choices=("all", "sharded"),
        default="all",
        help="sharded: the role boundary check and its defects run in their own CI shard jobs, not here",
    )
    parser.add_argument("--boundary-workers", type=int, default=default_workers(), help="role boundary items run at once (default half the processors)")
    arguments = parser.parse_args()
    if arguments.script_workers < 1 or arguments.boundary_workers < 1:
        parser.error("--script-workers and --boundary-workers must be at least 1")
    output = arguments.output_directory.expanduser().absolute()
    try:
        output.mkdir(mode=0o700, parents=True, exist_ok=False)
    except FileExistsError:
        parser.error("Output directory already exists; choose a new directory.")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    logger = logging.getLogger(__name__)
    try:
        report = run_suite(output, arguments.script_defects, arguments.script_workers, arguments.role_boundaries, arguments.boundary_workers)
    except policy_cases.TargetNotFound as error:
        logger.error("event=policy_e2e status=failed %s", error)
        raise SystemExit(1) from error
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
    for item in report["planted_role_boundary_defects"]:
        if not item["caught"]:
            logger.error("planted role boundary defect not caught: %s %s", item["defect"], item["found"])
    for item in report["planted_name_defects"]:
        if not item["caught"]:
            logger.error("planted name defect not caught: %s", item["defect"])
    for row in report["phase_timings"]["phases"]:
        logger.info("event=policy_phase phase=%s wall_seconds=%s cpu_seconds=%s", row["phase"], row["wall_seconds"], row["cpu_seconds"])
    if report["role_boundary_tests"].get("sharded"):
        logger.info("event=policy_role_boundary_tests sharded=True where=%s", report["role_boundary_tests"]["where"])
    scripts = report["script_tests"]
    if scripts.get("sharded"):
        logger.info("event=policy_script_tests sharded=True where=%s", scripts["where"])
    else:
        logger.info(
            "event=policy_script_tests baseline_passed=%s defects_caught=%s/%s",
            scripts["baseline_passed"],
            sum(item["caught"] for item in scripts["defects"]),
            len(scripts["defects"]),
        )
    for item in scripts.get("defects", []):
        if not item["caught"]:
            logger.error("planted script defect not caught: %s %s", item["defect"], item.get("problem", ""))
    if report["status"] != "passed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
