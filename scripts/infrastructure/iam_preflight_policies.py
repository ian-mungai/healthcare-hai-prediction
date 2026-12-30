"""Load the IAM preflight table and decide each of its rows offline against the policy files that the IAM stack attaches.

The table ``config/aws/iam_preflight_checks.json`` lists, for each project role, the policies it holds and the actions and resources it needs. This module
renders those policies from ``infra/iam`` with the Terraform defaults and evaluates every row with the offline policy evaluator, so a policy change that
removes a listed grant is found without AWS. ``python -m scripts.infrastructure.iam_preflight_policies`` runs the check.
"""

from __future__ import annotations

import argparse
import ast
import json
import re
import sys
from collections.abc import Collection, Mapping
from pathlib import Path
from typing import Any

from infra.iam.scripts.render_policy import PolicyRenderError, load_documents, render_template, terraform_names
from scripts.command_flags import Once
from scripts.infrastructure.policy_cases import DATA_KEY
from scripts.infrastructure.policy_evaluator import Request, UnsupportedPolicyElement, decide, merged_context, statement_matches
from scripts.infrastructure.render_project_config import REPO_ROOT

INFRA = REPO_ROOT / "infra" / "iam"
TABLE = REPO_ROOT / "config" / "aws" / "iam_preflight_checks.json"
BRONZE_TABLES = REPO_ROOT / "config" / "lakehouse" / "bronze_tables.json"
SILVER_CONTRACT = REPO_ROOT / "data_contracts" / "lakehouse" / "silver_publish.json"
# The publish contract of each layer: its real namespace names the layer's publish lease object (job_writer.tf job_layer_run_lease_keys).
PUBLISH_CONTRACTS = {
    "silver": SILVER_CONTRACT,
    "gold": REPO_ROOT / "data_contracts" / "lakehouse" / "gold_contract.json",
    "features": REPO_ROOT / "data_contracts" / "lakehouse" / "features_publish.json",
}
# The values of the offline run. The project name is the real one because the parameter name defaults start with it.
OFFLINE_VALUES = {
    "DATA_KEY_ARN": DATA_KEY.replace("eu-west-1", "us-west-2"),
    "AWS_REGION": "us-west-2",
    "AWS_ACCOUNT_ID": "111111111111",
    "PROJECT_NAME": "healthcare_hai_prediction",
    "ENVIRONMENT": "dev",
    "DATA_BUCKET_NAME": "example-hai-data-bucket",
    "AWS_PROFILE": "offline_preflight",
}
RELEASE_RECORDS = (
    "online_hold.json",
    "online_release.json",
    "feast_materialize.json",
)  # the records of a features run that its release phase reads (job_writer.tf)
READBACK_RECORDS = ("feast_apply.json",)  # the record the Feast phase reads back on a retry: a read and no list (job_writer.tf)
PLACEHOLDER = re.compile(r"\$\{([A-Z][A-Z0-9_]*)\}")
ROW_KEYS = {"role", "action", "resource", "context", "scope", "granted_by"}
ROLE_KEYS = {"name", "terraform", "policies", "layer", "attachments", "kind"}
EVIDENCE_SOURCES = (
    "layer_acceptance.py",
    "layer_run.py",
    "silver_publish.py",
    "gold_publish.py",
    "gold_publish_record.py",
    "silver_export.py",
    "pipeline_build.py",
    "pipeline_quality.py",
    "pins.py",
    "silver_carry.py",
)
SCOPES = ("silver", "features")
KINDS = ("role", "user")
# The project user holds every policy file of ``infra/iam/policies``: the owner attaches them with ``manage_policies``, not Terraform.
USER_POLICIES = "policies/*.json"
ATTACHMENT_KEYS = {"policy", "resource", "flag"}
SAMPLE_USER_ID = "AROAEXAMPLE:task"
ARN_NAME = re.compile(r"\$\{[A-Za-z0-9]+\}")  # a name of an ARN template, as AWS writes it
# The ARN form of each resource type of the rows, as the AWS service authorization reference publishes it (https://docs.aws.amazon.com/service-authorization/).
ARN_FORMS = (
    "arn:${Partition}:s3:::${BucketName}/${ObjectName}",
    "arn:${Partition}:s3:::${BucketName}",
    "arn:${Partition}:ssm:${Region}:${Account}:parameter/${ParameterNameWithoutLeadingSlash}",
    "arn:${Partition}:ecs:${Region}:${Account}:cluster/${ClusterName}",
    "arn:${Partition}:ecs:${Region}:${Account}:container-instance/${ClusterName}/${ContainerInstanceId}",
    "arn:${Partition}:ecs:${Region}:${Account}:task/${ClusterName}/${TaskId}",
    "arn:${Partition}:ecs:${Region}:${Account}:task-definition/${TaskDefinitionFamilyName}:${TaskDefinitionRevisionNumber}",
    "arn:${Partition}:kms:${Region}:${Account}:key/${KeyId}",
    "arn:${Partition}:logs:${Region}:${Account}:log-group:${LogGroupName}:log-stream:${LogStreamName}",
    "arn:${Partition}:ecr:${Region}:${Account}:repository/${RepositoryName}",
    "arn:${Partition}:iam::${Account}:role/${RoleNameWithPath}",
    "arn:${Partition}:iam::${Account}:user/${UserNameWithPath}",
)


class TableError(ValueError):
    """The table, a policy or a Terraform input is not in the form this check models."""


def load_table(path: Path = TABLE) -> dict[str, Any]:
    """Read and shape-check the table: each row names a known role, an action and a resource, and no row repeats."""
    try:
        table = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise TableError(f"The preflight table {path.name} is missing or is not JSON.") from None
    if not isinstance(table, dict) or set(table) != {"roles", "checks"} or not isinstance(table["roles"], dict) or not isinstance(table["checks"], list):
        raise TableError("The preflight table must hold exactly the keys roles and checks.")
    for key, role in table["roles"].items():
        if not isinstance(role, dict) or not {"name", "terraform", "policies"} <= set(role) or set(role) - ROLE_KEYS:
            raise TableError(f"Role {key} needs name, terraform and policies, and may add layer, attachments and kind.")
        if role.get("kind", "role") not in KINDS or (role.get("kind") == "user") != (role["policies"] == [USER_POLICIES]):
            raise TableError(f"Role {key}: kind is role or user, and only a user holds {USER_POLICIES}.")
        for attachment in role.get("attachments", []):
            if not isinstance(attachment, dict) or set(attachment) != ATTACHMENT_KEYS or attachment["policy"] not in role["policies"]:
                raise TableError(f"Role {key} has an attachment without a policy of the role, a resource and a flag.")
    seen: set[str] = set()
    for row in table["checks"]:
        if not isinstance(row, dict) or not {"role", "action", "resource"} <= set(row) or set(row) - ROW_KEYS:
            raise TableError("Each check needs role, action and resource, and may add context and scope.")
        if not isinstance(row.get("granted_by", []), list) or not all(isinstance(sid, str) for sid in row.get("granted_by", [])):
            raise TableError("A check lists granted_by as a list of statement names.")
        if row.get("scope", SCOPES[0]) not in SCOPES:
            raise TableError(f"A check names the unknown scope {row['scope']}.")
        if row["role"] not in table["roles"]:
            raise TableError(f"A check names the unknown role {row['role']}.")
        identity = json.dumps(row, sort_keys=True)
        if identity in seen:
            raise TableError(f"A check is listed twice: {row['role']} {row['action']} {row['resource']}.")
        seen.add(identity)
    return table


def terraform_default(infra: Path, file: str, variable: str) -> str:
    """The string default of one Terraform variable."""
    text = (infra / file).read_text(encoding="utf-8")
    match = re.search(rf'variable "{variable}" \{{.*?default\s*=\s*"([^"]*)"', text, re.DOTALL)
    if match is None:
        raise TableError(f"{file} has no string default for {variable}.")
    return match.group(1)


def terraform_list(infra: Path, file: str, variable: str) -> list[str]:
    """The string list default of one Terraform variable."""
    text = (infra / file).read_text(encoding="utf-8")
    match = re.search(rf'variable "{variable}" \{{.*?default\s*=\s*\[(.*?)\]', text, re.DOTALL)
    if match is None:
        raise TableError(f"{file} has no list default for {variable}.")
    return re.findall(r'"([^"]*)"', match.group(1))


def infra_names(infra: Path = INFRA) -> dict[str, str]:
    """The single names a table row or policy may use: the Terraform variable defaults, the features parameters and one real table each
    of the bronze map and of the silver publish contract."""
    names = {key: value for key, value in terraform_names(infra / "variables.tf").items() if isinstance(value, str)}
    names["AIRFLOW_LAUNCH_RECORD_PREFIX"] = terraform_default(infra, "airflow_launch.tf", "airflow_launch_record_prefix")
    names["HOST_LAUNCH_HOLD_PARAMETER_NAME"] = terraform_default(infra, "airflow_launch.tf", "host_launch_hold_parameter_name")
    names["SERVICES_APPLY_LOCK_PARAMETER_NAME"] = terraform_default(infra, "airflow_launch.tf", "services_apply_lock_parameter_name")
    for part in ("id", "secret"):
        names[f"AWS_POLARIS_FEATURES_CLIENT_{part.upper()}_NAME"] = terraform_default(
            infra, "job_writer_variables.tf", f"aws_polaris_features_client_{part}_name"
        )
    names["BRONZE_TABLE"] = json.loads(BRONZE_TABLES.read_text(encoding="utf-8"))["tables"][0]["table"]
    names["SILVER_TABLE"] = sorted(json.loads(SILVER_CONTRACT.read_text(encoding="utf-8"))["publish"]["tables"])[0]
    return names


def scoped_checks(table: Mapping[str, Any], scope: str | None) -> list[dict[str, Any]]:
    """The rows of one scope, or every row when no scope is named."""
    return [row for row in table["checks"] if scope is None or row.get("scope") == scope]


def principal_arn(role: Mapping[str, Any], account: str, values: Mapping[str, str]) -> str:
    """The ARN of the role or user that a simulation starts from."""
    return f"arn:aws:iam::{account}:{role.get('kind', 'role')}/{expand(role['name'], values)}"


def published_form(resource: str) -> str | None:
    """The published ARN form of the type of a resource of a row. Only the last name of a form may hold a colon, and an S3 name with a slash is an object."""
    return next((form for form in ARN_FORMS if re.fullmatch("[^:]+".join(map(re.escape, ARN_NAME.split(form)[:-1])) + ".+", resource)), None)


def expand(text: str, values: Mapping[str, str]) -> str:
    """Replace every placeholder in a table text; an unknown placeholder stops the run instead of passing through."""

    def lookup(match: re.Match[str]) -> str:
        if match.group(1) not in values:
            raise TableError(f"The table uses the unknown placeholder {match.group(1)}.")
        return values[match.group(1)]

    return PLACEHOLDER.sub(lookup, text)


def string_list(text: str) -> list[str]:
    return re.findall(r'"([^"]*)"', text)


def layer_prefixes(infra: Path, layer: str) -> list[str]:
    match = re.search(rf"\b{layer}\s*=\s*\{{\s*prefixes\s*=\s*\[(.*?)\]", (infra / "job_writer.tf").read_text(encoding="utf-8"), re.DOTALL)
    if match is None:
        raise TableError(f"job_writer.tf lists no prefixes for the {layer} layer.")
    return string_list(match.group(1))


def lakehouse_role_policy(text: str, infra: Path, values: Mapping[str, str]) -> dict[str, Any]:
    """Render reader.json or writer.json: the two jsonencode forms that they use, over the prefix lists in roles.tf."""
    roles_text = (infra / "roles.tf").read_text(encoding="utf-8")

    def prefixes(name: str) -> list[str]:
        match = re.search(rf"lakehouse_{name.lower()}\s*=\s*\[(.*?)\]", roles_text, re.DOTALL)
        if match is None:
            raise TableError(f"roles.tf lists no lakehouse_{name.lower()}.")
        return string_list(match.group(1))

    objects = re.compile(r'\$\{jsonencode\(\[for prefix in (\w+) : "arn:aws:s3:::\$\{DATA_BUCKET_NAME\}/\$\{prefix\}\*"\]\)\}')
    listing = re.compile(r'\$\{jsonencode\(flatten\(\[for prefix in (\w+) : \[trimsuffix\(prefix, "/"\), "\$\{prefix\}\*"\]\]\)\)\}')
    text = objects.sub(lambda m: json.dumps([f"arn:aws:s3:::{values['DATA_BUCKET_NAME']}/{p}*" for p in prefixes(m.group(1))]), text)
    text = listing.sub(lambda m: json.dumps([item for p in prefixes(m.group(1)) for item in (p.rstrip("/"), f"{p}*")]), text)
    if "jsonencode" in text:
        raise TableError("A lakehouse role policy uses a jsonencode form that the preflight check does not model.")
    return json.loads(expand(text, values))


def layer_run_inputs(infra: Path) -> dict[str, str]:
    """The input layer of each layer task, as ``job_writer.tf`` lists it in ``job_layer_run_inputs``."""
    text = (infra / "job_writer.tf").read_text(encoding="utf-8")
    match = re.search(r"job_layer_run_inputs\s*=\s*\{(.*?)\}", text, re.DOTALL)
    if match is None:
        raise TableError("job_writer.tf lists no job_layer_run_inputs.")
    return dict(re.findall(r'(\w+)\s*=\s*"([^"]*)"', match.group(1)))


def layer_registry_key(infra: Path) -> str:
    match = re.search(r'job_layer_run_registry_key\s*=\s*"([^"]*)"', (infra / "job_writer.tf").read_text(encoding="utf-8"))
    if match is None:
        raise TableError("job_writer.tf names no Feast registry key.")
    return match.group(1)


def policy_inputs(policy: str, role: Mapping[str, Any], infra: Path, values: Mapping[str, str], names: Mapping[str, str]) -> dict[str, str]:
    """The Terraform-computed placeholders of one owner policy, built the way the IAM stack builds them."""
    bucket, account, region = values["DATA_BUCKET_NAME"], values["AWS_ACCOUNT_ID"], values["AWS_REGION"]
    if policy.endswith("job_stage_read.json"):
        return {"TASK_USER_ID": "${aws:userid}"}
    if policy.endswith("job_writer_layer_storage.json"):
        layer_prefix = layer_prefixes(infra, role["layer"])
        return {
            "BUCKET_ARN": f"arn:aws:s3:::{bucket}",
            "TABLE_OBJECT_ARNS": json.dumps([f"arn:aws:s3:::{bucket}/lakehouse/{p}/*" for p in layer_prefix]),
            "TABLE_LIST_PREFIXES": json.dumps([f"lakehouse/{p}/*" for p in layer_prefix]),
        }
    if policy.endswith("job_writer_layer_input.json"):
        source = layer_run_inputs(infra)[role["layer"]]
        return {
            "BUCKET_ARN": f"arn:aws:s3:::{bucket}",
            "INPUT_OBJECT_ARNS": json.dumps([f"arn:aws:s3:::{bucket}/lakehouse/{source}/*"]),
            "INPUT_LIST_PREFIXES": json.dumps([f"lakehouse/{source}/*"]),
            "INPUT_VERSION_PREFIXES": json.dumps([f"lakehouse/{source}/*", *(["lakehouse/features/*"] if role["layer"] == "features" else [])]),
        }
    if policy.endswith("job_writer_layer_upload.json"):
        # Silver and gold upload their run folder. Features attaches the same template for its run claim object only.
        rest = "*/state/*" if role["layer"] == "features" else "*"
        return {"UPLOAD_OBJECT_ARNS": json.dumps([f"arn:aws:s3:::{bucket}/lakehouse/layer_runs/{role['layer']}/{rest}"])}
    if policy.endswith("job_writer_features_activation.json"):
        return {"BUCKET_ARN": f"arn:aws:s3:::{bucket}", "RUN_OBJECT_ARNS": json.dumps([f"arn:aws:s3:::{bucket}/lakehouse/layer_runs/features/*"])}
    if policy.endswith("job_writer_layer_lease.json"):
        namespace = json.loads(PUBLISH_CONTRACTS[role["layer"]].read_text(encoding="utf-8"))["publish"]["namespaces"]["real"]
        return {"LEASE_OBJECT_ARNS": json.dumps([f"arn:aws:s3:::{bucket}/lakehouse/publish_locks/{namespace}.json"])}
    if policy.endswith("job_writer_layer_dbt.json"):
        return {"DBT_OBJECT_ARNS": json.dumps([f"arn:aws:s3:::{bucket}/metadata/dbt/{role['layer']}/*"])}
    if policy.endswith("job_writer_features_feast.json"):
        return {
            "REGISTRY_OBJECT_ARNS": json.dumps([f"arn:aws:s3:::{bucket}/{layer_registry_key(infra)}"]),
            "REDIS_PARAMETER_ARNS": json.dumps([f"arn:aws:ssm:{region}:{account}:parameter{names['REDIS_PASSWORD_NAME']}"]),
            "BUCKET_ARN": f"arn:aws:s3:::{bucket}",
            "PRODUCTION_OBJECT_ARNS": json.dumps([f"arn:aws:s3:::{bucket}/promote/production/*"]),
            "PRODUCTION_LIST_PREFIXES": json.dumps(["promote/production/*"]),
            "LEASE_LIST_PREFIXES": json.dumps(["promote/models/*/"]),
            "RUN_RECORD_OBJECT_ARNS": json.dumps(
                [f"arn:aws:s3:::{bucket}/lakehouse/layer_runs/features/*/{name}" for name in (*RELEASE_RECORDS, *READBACK_RECORDS)]
            ),
            "RUN_RECORD_LIST_PREFIXES": json.dumps([f"lakehouse/layer_runs/features/*/{name}" for name in RELEASE_RECORDS]),
        }
    if policy.endswith("job_writer_execution.json"):
        pairs = [names[f"AWS_POLARIS_{layer}_CLIENT_{part}_NAME"] for layer in ("SILVER", "GOLD", "FEATURES") for part in ("ID", "SECRET")]
        return {"WRITER_PARAMETER_ARNS": json.dumps([f"arn:aws:ssm:{region}:{account}:parameter{name}" for name in pairs])}
    if Path(policy).name.startswith("airflow_launch_"):
        return airflow_launch_inputs(infra, values, names)
    if policy.endswith(("job_writer_glue_mirror.json", "openmetadata_glue_read.json")):
        return glue_mirror_inputs(policy, role, infra, values)
    return {}


def glue_mirror_inputs(policy: str, role: Mapping[str, Any], infra: Path, values: Mapping[str, str]) -> dict[str, str]:
    """The Glue mirror placeholders, built the way ``athena_mirror.tf`` builds them from ``config/lakehouse/athena_mirror.json``: a layer writer
    reaches its own layer's database, the catalog task role reads every mirror database."""
    layers = json.loads((infra.parent.parent / "config/lakehouse/athena_mirror.json").read_text(encoding="utf-8"))["layers"]
    glue = f"arn:aws:glue:{values['AWS_REGION']}:{values['AWS_ACCOUNT_ID']}"
    if policy.endswith("openmetadata_glue_read.json"):
        arns = [f"{glue}:catalog"] + [arn for spec in layers.values() for arn in (f"{glue}:database/{spec['database']}", f"{glue}:table/{spec['database']}/*")]
        return {"MIRROR_ARNS": json.dumps(arns)}
    database = layers[role["layer"]]["database"]
    return {
        "CATALOG_ARN": f"{glue}:catalog",
        "DATABASE_ARN": f"{glue}:database/{database}",
        "REGISTRATION_ARNS": json.dumps([f"{glue}:catalog", f"{glue}:database/{database}", f"{glue}:table/{database}/*"]),
    }


def granted_launch_families(infra: Path, named: Collection[str]) -> list[str]:
    """The families a launch role named for ``named`` may start: those and the families the host table makes like one of them (the model sets of features and
    the training families beside train), as ``airflow_launch.tf`` adds them."""
    rows = json.loads((infra.parent.parent / "config/orchestration/host_jobs.json").read_text(encoding="utf-8"))["jobs"]
    return sorted({*named, *(family for family, row in rows.items() if row.get("like") in named)})


def airflow_launch_inputs(infra: Path, values: Mapping[str, str], names: Mapping[str, str]) -> dict[str, str]:
    """The Terraform-computed placeholders of the Airflow launch policies, built the way ``airflow_launch.tf`` builds them from the family default."""
    account, region, project, environment = values["AWS_ACCOUNT_ID"], values["AWS_REGION"], values["PROJECT_NAME"], values["ENVIRONMENT"]
    families = granted_launch_families(infra, terraform_list(infra, "airflow_launch.tf", "airflow_launch_families"))
    cluster = f"{project}_cluster_{environment}"
    return {
        "CLUSTER_ARN": f"arn:aws:ecs:{region}:{account}:cluster/{cluster}",
        "CONTAINER_INSTANCE_ARN_PATTERN": f"arn:aws:ecs:{region}:{account}:container-instance/{cluster}/*",
        "TASK_ARN_PATTERN": f"arn:aws:ecs:{region}:{account}:task/{cluster}/*",
        "LOG_GROUP_NAME": f"{project}_jobs_{environment}",
        "PROJECT_TAG": project,
        "RECORD_PREFIX": names["AIRFLOW_LAUNCH_RECORD_PREFIX"],
        "FAMILIES": json.dumps(families),
        "TASK_DEFINITION_ARNS": json.dumps([f"arn:aws:ecs:{region}:{account}:task-definition/{project}_job_{f}_host_{environment}:*" for f in families]),
        "ROLE_ARNS": json.dumps([f"arn:aws:iam::{account}:role/{project}_job_{kind}_{environment}" for kind in ("execution", "train_task")]),
    }


def role_documents(role: Mapping[str, Any], infra: Path, values: Mapping[str, str], names: Mapping[str, str]) -> list[dict[str, Any]]:
    """The policy documents of one role, rendered from the files in the IAM stack."""
    documents: list[dict[str, Any]] = []
    for policy in role["policies"]:
        try:
            if policy == USER_POLICIES:
                documents += load_documents(values, directory=infra / "policies", names=terraform_names(infra / "variables.tf")).values()
                continue
            text = (infra / policy).read_text(encoding="utf-8")
            if policy.startswith("role_policies/"):
                documents.append(lakehouse_role_policy(text, infra, {**names, **values}))
            else:
                documents.append(render_template(text, values, {**names, **policy_inputs(policy, role, infra, values, names)}))
        except (OSError, PolicyRenderError) as error:
            raise TableError(f"{policy}: {error}") from None
    return documents


def request_context(row: Mapping[str, Any], values: Mapping[str, str]) -> dict[str, tuple[str, ...]]:
    """The condition keys of a row: a string value is one value, a list is a list of values."""
    context = {}
    for key, item in row.get("context", {}).items():
        items = item if isinstance(item, list) else [item]
        context[key] = tuple(expand(value, values) for value in items)
    return context


def without_comments(text: str) -> str:
    """Terraform text without full-line ``#`` and ``//`` comments, so that a resource in a comment does not count. A ``/*`` in a string is not a comment."""
    return re.sub(r"(?m)^\s*(#|//).*$", "", text)


def resource_block(text: str, kind: str, name: str) -> str | None:
    """The body of one ``resource`` block, found by matching braces."""
    match = re.search(rf'resource\s+"{kind}"\s+"{name}"\s*\{{', text)
    if match is None:
        return None
    depth, index = 1, match.end()
    while depth and index < len(text):
        depth += {"{": 1, "}": -1}.get(text[index], 0)
        index += 1
    return text[match.end() : index - 1]


def depends_on_flag(block: str, text: str, flag: str, seen: frozenset[str] = frozenset()) -> bool:
    """Whether the block, or a local value that it reads, mentions ``var.<flag>``: the grant exists only while its preparation flag is on."""
    if f"var.{flag}" in block:
        return True
    for name in re.findall(r"local\.(\w+)", block):
        if name in seen:
            continue
        definition = re.search(rf"(?m)^\s*{name}\s*=\s*(.*?)(?=^\s*\w+\s*=|^\}}|\Z)", text, re.DOTALL | re.MULTILINE)
        if definition and depends_on_flag(definition.group(1), text, flag, seen | {name}):
            return True
    return False


def attachment_problems(key: str, role: Mapping[str, Any], infra: Path) -> list[str]:
    """Each declared attachment must use the policy and exist only while its flag is on. It is a real ``aws_iam_role_policy`` resource, or an
    ``aws_iam_policy`` with the ``aws_iam_role_policy_attachment`` of the same name that attaches it."""
    text = without_comments(" \n".join((infra / file).read_text(encoding="utf-8") for file in role["terraform"]))
    found = []
    for attachment in role.get("attachments", []):
        name, kind = attachment["resource"], "aws_iam_role_policy"
        block = resource_block(text, kind, name)
        managed = None if block is not None else resource_block(text, "aws_iam_policy", name)
        if managed is not None:
            kind, block = "aws_iam_policy", managed
            link = resource_block(text, "aws_iam_role_policy_attachment", name)
            if link is None or not re.search(rf"policy_arn\s*=\s*aws_iam_policy\.{re.escape(name)}\[0\]\.arn", link):
                found.append(f"role {key}: Terraform has no aws_iam_role_policy_attachment.{name} that attaches aws_iam_policy.{name}")
                continue
            if not depends_on_flag(link, text, attachment["flag"]):
                found.append(f"role {key}: aws_iam_role_policy_attachment.{name} no longer depends on {attachment['flag']}")
                continue
        stem = Path(attachment["policy"]).stem
        if block is None:
            found.append(f"role {key}: Terraform has no resource aws_iam_role_policy.{name} for {attachment['policy']}")
        elif stem not in block and stem not in text:
            found.append(f"role {key}: {kind}.{name} no longer uses {attachment['policy']}")
        elif not depends_on_flag(block, text, attachment["flag"]):
            found.append(f"role {key}: {kind}.{name} no longer depends on {attachment['flag']}")
    return found


def grant_problems(documents: list[dict[str, Any]], request: Request, shared: list[str]) -> list[str]:
    """Remove the granting statements of an allowed row: the row must then fail. A row has one grant, so that a policy mutant that denies its own call fails
    it. A row that two statements grant lists them in ``granted_by``, and any other set of grants is a problem."""
    grants = [
        (index, position, str(statement.get("Sid")))
        for index, document in enumerate(documents)
        for position, statement in enumerate(document["Statement"])
        if statement["Effect"] == "Allow" and statement_matches(statement, request)
    ]
    found = []
    named = sorted(sid for _, _, sid in grants)
    if named != sorted(shared) and (shared or len(grants) != 1):
        found.append(f"granted by {', '.join(named)} but the row declares {', '.join(shared) if shared else 'one grant'}")
    kept = [
        {**document, "Statement": [item for number, item in enumerate(document["Statement"]) if (i, number) not in {(a, b) for a, b, _ in grants}]}
        for i, document in enumerate(documents)
    ]
    if decide(kept, request).allowed:
        found.append("still allowed after its grants are removed")
    return found


LAKEHOUSE = REPO_ROOT / "scripts" / "lakehouse"
RUN_PREFIX = "lakehouse/layer_runs/silver/example_run/"
FEATURES_RUN_PREFIX = "lakehouse/layer_runs/features/example_run/"
# The files of a features run beside the evidence list that every layer has: what the owner's report reads and what shows the build and the checks passed.
FEATURES_RUN_FILES = (
    "gold_pins.json",
    "base_pins.json",
    "online_hold.json",
    "features_snapshot.json",
    "feast_apply.json",
    "feast_materialize.json",
    "state/pinned.json",
    "build_receipt.json",
    "quality_features/result.json",
)
# Every JSON name that the publish code and the build and quality steps put in a string, and where the upload sends it: the path under the run's upload
# prefix, or the reason it is not part of a silver upload. ``layer_acceptance`` is the list of what the owner reads. Every uploaded file needs a writer row
# and an owner row.
RUN_FILES = {
    "layer_run.json": "layer_run.json",
    "pins.json": "pins.json",
    "build_receipt.json": "build_receipt.json",
    "validate_memory.json": "validate_memory.json",
    "silver_snapshot.json": "silver_snapshot.json",
    "state/pinned.json": "state/pinned.json",
    "target/run_results.json": "target/run_results.json",
    "result.json": "quality_silver/result.json",
    "quality_silver/result.json": "quality_silver/result.json",
    "candidates.json": "publish/candidates.json",
    "reconcile.json": "publish/reconcile.json",
    "backup.json": "publish/backup.json",
    "commit.json": "publish/commit.json",
    "consumer_result.json": "publish/consumer_result.json",
    "dictionary.json": "publish/dictionary.json",
    "export/manifest.json": "publish/export/manifest.json",
    "silver_carry.json": "silver_carry.json",
    "previous_head.json": "previous_head.json",
    "lineage_times.json": "lineage_times.json",
}
SILVER_ONLY = ("pins.json", "silver_snapshot.json", "silver_carry.json")  # the silver records layer_acceptance reads that a features run does not write
NOT_UPLOADED = {
    "publish/dry_run_plan.json": "a dry run uploads nothing",
    "publish/catalog_state.json": "a dry run uploads nothing",
    "catalog_state.json": "a dry run uploads nothing",
    "tfvars.json": "an input the task reads",
    "manifest.json": "the gold dbt copy, the gold export and the silver_input folder, which the upload skips",
    "catalog.json": "the gold dbt copy to metadata/dbt",
    "run_results.json": "the gold dbt copy to metadata/dbt",
    "table_inputs.json": "the per-run dbt copy to metadata/dbt/<layer>/<run>, beside manifest.json",
    "silver_pins.json": "gold layer",
    "gold_pins.json": "features layer",
    "base_pins.json": "features layer (the pin of a model set run)",
    "online_hold.json": "features layer (the held online load of a model set run)",
    "features_snapshot.json": "features layer",
    "feast_apply.json": "features layer",
    "feast_materialize.json": "features layer",
    "baselines.json": "a quality input the task reads",
    "fixture_baselines.json": "a quality input the task reads",
    "run_manifest.json": "read from the staged code root, outside the run folder that the upload traverses",
    "mirror.json": "the Glue mirror covers gold only",
    "workspace/out/silver_snapshot.json": "the default of an option that layer_run replaces with the run folder",
}


def string_constants(tree: ast.AST) -> dict[str, int]:
    """Every string in the code that holds a JSON file name, with its line. Documentation strings are skipped."""
    docs = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.ClassDef)) and node.body and isinstance(node.body[0], ast.Expr)
    }
    found: dict[str, int] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docs:
            for name in re.findall(r"[A-Za-z_]+(?:/[A-Za-z_]+)*\.json", node.value):
                if not name.startswith(("config/", "data_contracts/", "infra/")):
                    found.setdefault(name, node.lineno)
    return found


def acceptance_reads(path: Path) -> set[str]:
    """The run files that ``layer_acceptance`` reads for a silver run: its evidence lists of a built and a carried run, its pin file and every file it loads
    by name."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names = {node.targets[0].id: node.value for node in tree.body if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)}
    text = {key: value.value for key, value in names.items() if isinstance(value, ast.Constant) and isinstance(value.value, str)}
    reads: set[str] = set()
    evidence, carried, pins = names["EVIDENCE_FILES"], names["CARRY_EVIDENCE_FILES"], names["PIN_FILE"]
    if not isinstance(evidence, ast.Tuple) or not isinstance(carried, ast.Tuple) or not isinstance(pins, ast.Dict):
        raise KeyError("EVIDENCE_FILES, CARRY_EVIDENCE_FILES or PIN_FILE has another form")
    for item in [*evidence.elts, *carried.elts]:
        reads.add(str(item.value if isinstance(item, ast.Constant) else text[item.id if isinstance(item, ast.Name) else ""]))
    for key, value in zip(pins.keys, pins.values, strict=True):
        if isinstance(key, ast.Constant) and key.value == "silver" and isinstance(value, ast.Constant):
            reads.add(str(value.value))
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "load_in" and len(node.args) > 1:
            name = node.args[1]
            if isinstance(name, ast.Constant) and isinstance(name.value, str):
                reads.add(name.value)
    return reads


def evidence_problems(table: Mapping[str, Any], lakehouse: Path = LAKEHOUSE) -> list[str]:
    """Each file the silver run uploads and each file the owner reads has a writer row (``PutObject`` by the task role) and an owner row (``GetObject``)."""
    try:
        reads = acceptance_reads(lakehouse / "layer_acceptance.py")
        named: dict[str, str] = {}
        for source in EVIDENCE_SOURCES[1:]:
            for name in string_constants(ast.parse((lakehouse / source).read_text(encoding="utf-8"))):
                named.setdefault(name, source)
    except (OSError, SyntaxError, KeyError, AttributeError, StopIteration) as error:
        return [f"the evidence sources cannot be read ({type(error).__name__})"]
    found = [
        f"{name} ({source}) is named by the publish code and is not classified in RUN_FILES or NOT_UPLOADED"
        for name, source in sorted(named.items())
        if name not in RUN_FILES and name not in NOT_UPLOADED
    ]
    found += [f"{name} is classified but no publish code names it any more" for name in sorted((RUN_FILES.keys() | NOT_UPLOADED.keys()) - named.keys())]
    uploaded = set(RUN_FILES.values())
    found += [f"layer_acceptance reads {name}, which no writer in RUN_FILES produces" for name in sorted(reads - uploaded)]
    bucket = "arn:aws:s3:::${DATA_BUCKET_NAME}/"
    features = {*(path for path in reads if path not in SILVER_ONLY), *FEATURES_RUN_FILES}
    for scope, writer, prefix, files in (
        ("silver", "write_silver", RUN_PREFIX, uploaded | reads),
        ("features", "write_features", FEATURES_RUN_PREFIX, features),
    ):
        rows = {(row["role"], row["action"], row["resource"]) for row in table["checks"] if row.get("scope") == scope}
        for name in sorted(files):
            for role, action, who in ((writer, "s3:PutObject", "no writer row"), ("project_user", "s3:GetObject", "no owner row")):
                if (role, action, bucket + prefix + name) not in rows:
                    found.append(f"{name}: {who} ({role} {action} {prefix}{name})")
    return found


def problems(table: Mapping[str, Any], infra: Path = INFRA, values: Mapping[str, str] = OFFLINE_VALUES, lakehouse: Path = LAKEHOUSE) -> list[str]:
    """Every row that the policy files do not support, and every policy that Terraform does not attach to its role."""
    names = infra_names(infra)
    found = []
    documents: dict[str, list[dict[str, Any]]] = {}
    for key, role in table["roles"].items():
        terraform = " ".join((infra / file).read_text(encoding="utf-8") for file in role["terraform"])
        for policy in [] if role.get("kind") == "user" else role["policies"]:
            if Path(policy).stem not in terraform:
                found.append(f"role {key}: Terraform {', '.join(role['terraform'])} no longer names {policy}")
        found += attachment_problems(key, role, infra)
        documents[key] = role_documents(role, infra, values, names)
    expanded = {**names, **values}
    for row in table["checks"]:
        label = f"{row['role']} {row['action']} {row['resource']}"
        context = merged_context({"aws:userid": (SAMPLE_USER_ID,)}, request_context(row, expanded))
        try:
            decision = decide(documents[row["role"]], Request(row["action"], expand(row["resource"], expanded), context))
        except UnsupportedPolicyElement as error:
            found.append(f"{label}: the policy uses an element the evaluator does not model ({error})")
            continue
        if not decision.allowed:
            found.append(f"{label}: not granted by the policies of role {row['role']} ({decision.effect})")
            continue
        request = Request(row["action"], expand(row["resource"], expanded), context)
        found += [f"{label}: {message}" for message in grant_problems(documents[row["role"]], request, row.get("granted_by", []))]
    return found + evidence_problems(table, lakehouse)


def main(argv: list[str] | None = None) -> int:
    """Print the offline problems; exit non-zero when there is one. ``--infra`` names a copy of the IAM stack to check."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--infra", type=Path, default=INFRA, help="The IAM stack folder to check.")
    parser.add_argument("--table", action=Once, type=Path, default=TABLE, help="The table of role, action and resource rows.")
    parser.add_argument(
        "--lakehouse", type=Path, default=LAKEHOUSE, help="The folder with layer_acceptance and the publish code, the sources of the evidence files."
    )
    arguments = parser.parse_args(argv)
    try:
        found = problems(load_table(arguments.table), arguments.infra, lakehouse=arguments.lakehouse)
    except TableError as error:
        sys.stderr.write(f"ERROR {error}\n")
        return 2
    for line in found:
        sys.stdout.write(f"FAIL {line}\n")
    sys.stdout.write(f"{len(found)} problem(s)\n" if found else "OK every listed grant is in the policy files\n")
    return 1 if found else 0


if __name__ == "__main__":
    raise SystemExit(main())
