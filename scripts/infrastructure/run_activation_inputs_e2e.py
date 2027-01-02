"""Walk every activation input of the deployment stacks through the real renderers and the real wrapper, with synthetic files and inert executables.

A flag that a Terraform stack declares is useless to the owner when the wrapper refuses to render it. Each row of the table below names one input of one stack
with a reviewed value and a value of the wrong type. For every row the renderer must accept the reviewed value from a file bound to its digest and write it,
must refuse the wrong type and an unreviewed name, and must leave the input out of a default render. For every boolean row the saved-plan check must accept a
plan that carries the reviewed value and refuse a plan that enables it without the reviewed file. Committed-default rows keep the preparation contract closed.
Their cases accept either reviewed code default and reject saved-plan overrides through the renderer and wrapper. Real Terraform cases in run_e2e also plan both
fixture defaults. A completeness check reads the variables of the stacks, so a new flag that no row covers fails the run. Run from the repository root:
``.venv/bin/python -m scripts.infrastructure.run_activation_inputs_e2e --out <new folder>``.
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import importlib
import json
import os
import re
import shlex
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any, NamedTuple

from scripts.infrastructure import data_key_cutover
from scripts.infrastructure.data_key_policy import GOLDEN_FILES
from scripts.infrastructure.github_stand_in import ANSWER, ORIGIN, REPOSITORY, write_gh
from scripts.infrastructure.run_e2e import SERVICES_FOUNDATION, iam_names
from scripts.infrastructure.state_migration_s3_stand_in import StateBucket
from scripts.infrastructure.state_protection import deployment_digest
from scripts.infrastructure.synthetic_workspace import add_repository_files
from scripts.process import run_command

ROOT = Path(__file__).resolve().parents[2]
SOURCES = (
    "scripts/__init__.py",
    "scripts/command_flags.py",
    "scripts/process.py",
    "orchestration/__init__.py",
    "orchestration/interface.py",
    "scripts/project_names.py",
    "scripts/data_key.py",
    "scripts/sdk_logs.py",
    "scripts/infrastructure/__init__.py",
    "scripts/infrastructure/terraform.sh",
    "scripts/infrastructure/render_project_config.py",
    "scripts/infrastructure/github_code_staging_bootstrap.py",
    "scripts/infrastructure/aws_answers.py",
    "scripts/infrastructure/state_protection.py",
    "scripts/infrastructure/access_logging.py",
    "scripts/infrastructure/data_key_cutover.py",
    "scripts/infrastructure/data_key_policy.py",
    "scripts/infrastructure/policy_form.py",
    "scripts/infrastructure/state_migration.py",
    "scripts/infrastructure/capture_reader.py",
    "scripts/infrastructure/stack_settings.py",
    "scripts/infrastructure/synthetic_workspace.py",
    "scripts/infrastructure/render_jobs_config.py",
    "scripts/infrastructure/render_platform_config.py",
    "data_contracts/infrastructure/jobs_preparation.schema.json",
    "data_contracts/infrastructure/services_preparation.schema.json",
    "config/aws/iam_preparation.json",
    "config/lakehouse/bronze_tables.json",
    "infra/kms_key_policy.json",
    "infra/kms_key_roles.json",
    "infra/iam/variables.tf",
)
# The default inputs in the shape the renderer reads, for cases that need all-off flags; the committed config/aws/iam_preparation.json holds the live flags.
DEFAULT_PREPARATION = "tests/fixtures/iam_preparation_default.json"
ACCOUNT = "111111111111"
BUCKET = "example-project-data-dev"
ADMIN = "example_admin"
# The platform output the alerts root renders its topic from (a synthetic ARN of the stand-in account).
ALERTS_TOPIC = f"arn:aws:sns:us-west-2:{ACCOUNT}:example_project_alerts_dev"
DATA_KEY_ARN = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
STACKS = {"iam": "infra/iam", "platform": "infra/platform", "services": "infra/services", "jobs": "infra/jobs"}
OUTPUTS = {
    "iam": "infra/iam/preparation.auto.tfvars.json",
    "platform": "infra/platform/deployment.auto.tfvars.json",
    "services": "infra/services/deployment.auto.tfvars.json",
    "jobs": "infra/jobs/deployment.auto.tfvars.json",
}
IMAGE = f"{ACCOUNT}.dkr.ecr.us-west-2.amazonaws.com/example_project_%s_dev@sha256:" + "a" * 64
ROLE = f"arn:aws:iam::{ACCOUNT}:role/example_project_%s_dev"
# The launch role may also start the Run 3 publisher host task (infra/iam/airflow_launch.tf lists publisher among the families).
LAUNCH_FAMILIES = ["publisher", "serve", "train"]
# The nine job families of the host_jobs default in infra/jobs/host.tf.
HOST_FAMILIES = ["bronze", "drift", "features", "gold", "metadata", "promote", "serve", "silver", "train"]


class Row(NamedTuple):
    """One activation input: the stack that declares it, a reviewed value and a value of the wrong type.

    A row with a default also gets the saved-plan cases. Each value in refuse is well typed and the contract must still refuse it.
    """

    stack: str
    name: str
    good: Any
    bad: Any
    default: Any = None
    refuse: tuple[Any, ...] = ()
    with_: tuple[tuple[str, Any], ...] = ()


def committed_default(row: Row) -> Any:
    """The committed Terraform default of the row's input: a switch reads it from the stack source, any other input keeps the row's own default."""
    if not isinstance(row.good, bool):
        return row.default
    for path in sorted((ROOT / STACKS[row.stack]).glob("*.tf")):
        block = re.search(rf'^variable "{row.name}" \{{\n(.*?)^\}}\n', path.read_text(), re.S | re.M)
        if block is not None:
            default = re.search(r"^\s+default\s*=\s*(true|false)\b", block.group(1), re.M)
            return default is not None and default.group(1) == "true"
    return False


def row_variables(row: Row, value: Any) -> dict[str, Any]:
    """The reviewed file of one row: its value and the inputs the contract requires beside it."""
    return {row.name: value, **dict(row.with_)}


def flags(stack: str, *names: str) -> list[Row]:
    return [Row(stack, name, True, "true") for name in names]


ROWS: list[Row] = [
    *flags(
        "iam",
        "airflow_launch_prepared",
        "airflow_lineage_prepared",
        "job_lineage_prepared",
        "athena_mirror_prepared",
        "drift_prepared",
        "job_endpoints_enabled",
        "job_features_image_prepared",
        "job_writer_layers_prepared",
        "job_layer_runs_prepared",
        "model_api_prepared",
        "model_api_prediction_writes",
        "openmetadata_prepared",
        "openmetadata_persistent_prepared",
        "serve_prepared",
        "training_prepared",
        "monitoring_enabled",
        "host_code_fetch_prepared",
        "evidently_ui_prepared",
        "host_catalog_setup_prepared",
        "prometheus_history_prepared",
        "restore_after_teardown_prepared",
        "source_raw_root_enabled",
        "publisher_job_enabled",
        "publisher_keys_enabled",
    ),
    Row(
        "iam",
        "publisher_secret_arns",
        {name: f"arn:aws:secretsmanager:us-west-2:{'1' * 12}:secret:{name}-??????" for name in ("census_api_key", "bls_api_key", "hud_api_key")},
        {"census_api_key": f"arn:aws:secretsmanager:us-west-2:{'1' * 12}:secret:census_api_key-*"},
    ),
    Row("iam", "athena_owner_user", "example_owner", 5),
    Row(
        "iam",
        "alerts_topic_arn",
        f"arn:aws:sns:us-west-2:{'1' * 12}:example_project_alerts_dev",
        5,
        refuse=("", f"arn:aws:sns:us-west-2:{'1' * 12}:*", f"arn:aws:sqs:us-west-2:{'1' * 12}:example_project_alerts_dev"),
    ),
    Row("iam", "model_api_registry_key", "lakehouse/feast/registry.pb", "/rooted/registry.pb"),
    Row("iam", "model_api_manifest_prefix", "serving/deployments", "serving/deployments/"),
    Row(
        "iam",
        "airflow_launch_families",
        LAUNCH_FAMILIES,
        "serve",
        None,
        (["write_gold"], ["train", "train"], ["Train"], [1], ["train", None], ["publish"], ["publisher", "publisher"], ["publisher", "unknown"]),
    ),
    Row(
        "iam",
        "airflow_launch_record_prefix",
        "example/records/",
        5,
        "lakehouse/launch_records/",
        (
            "/lakehouse/launch_records/",
            "lakehouse/launch_records",
            "lakehouse/*/",
            "lakehouse/../",
            "lakehouse/a..b/",
            "",
            "/",
            "lakehouse//records/",
            "lakehouse/launch records/",
            "records/${aws:username}/",
            "lakehouse/.hidden/",
            "a" * 257 + "/",
        ),
    ),
    *flags(
        "services",
        "model_api_enabled",
        "streamlit_enabled",
        "streamlit_operations_enabled",
        "mlflow_enabled",
        "monitoring_enabled",
        "openmetadata_persistent_enabled",
        "evidently_ui_enabled",
        "postgres_backup_enabled",
        "postgres_restore_enabled",
    ),
    Row("services", "evidently_ui_task_role_arn", ROLE % "evidently_ui_task", "arn:aws:iam::1:role/x", refuse=(ROLE % "streamlit_task",)),
    Row("services", "evidently_ui_bucket_name", "example-project-data-dev", "s3://example-project-data-dev"),
    Row("services", "postgres_backup_task_role_arn", ROLE % "postgres_backup_task", "arn:aws:iam::1:role/x", refuse=(ROLE % "postgres_restore_task",)),
    Row("services", "postgres_restore_task_role_arn", ROLE % "postgres_restore_task", "arn:aws:iam::1:role/x", refuse=(ROLE % "postgres_backup_task",)),
    Row(
        "services",
        "mlflow_user_task_role_arn",
        ROLE % "mlflow_user_task",
        "arn:aws:iam::1:role/x",
        refuse=(ROLE % "postgres_backup_task",),
        with_=(("mlflow_enabled", True),),
    ),
    Row("services", "postgres_backup_bucket_name", "example-project-data-dev", 5, refuse=("Example_Bucket",)),
    Row("services", "postgres_backup_interval_seconds", 3600, "3600", 21600, (0, -1, 899, 86401, 1.5, True, None)),
    Row("services", "openmetadata_task_role_arn", ROLE % "openmetadata_host_task", "arn:aws:iam::1:role/x"),
    Row("services", "code_fetch_task_role_arn", ROLE % "host_code_fetch_task", "arn:aws:iam::1:role/x", refuse=(ROLE % "openmetadata_host_task",)),
    Row("services", "code_bucket_name", "example-project-data-dev", 5, refuse=("Example_Bucket",)),
    Row("services", "catalog_setup_task_role_arn", ROLE % "host_catalog_setup_task", "arn:aws:iam::1:role/x", refuse=(ROLE % "host_code_fetch_task",)),
    Row("services", "model_api_task_role_arn", ROLE % "model_api_task", "arn:aws:iam::1:role/x"),
    Row("services", "streamlit_task_role_arn", ROLE % "streamlit_task", "arn:aws:iam::1:role/x"),
    Row("services", "serving_execution_role_arn", ROLE % "serving_execution", "arn:aws:iam::1:role/x"),
    Row("services", "airflow_launch_task_role_arn", ROLE % "airflow_launch_task", "arn:aws:iam::1:role/x"),
    Row("services", "airflow_launch_bucket_name", "example-project-data-dev", "s3://example-project-data-dev"),
    Row("services", "airflow_lineage_http_enabled", True, "true", False, (None, 1, "false")),
    Row(
        "services",
        "airflow_lineage_url",
        "http://10.0.1.20:8585",
        "http://10.0.1.20",
        "http://127.0.0.1:8585",
        (
            "http://example.invalid:8585",
            "http://10.0.1.20:8585/api",
            "https://10.0.1.20:8585",
            "http://10.0.1.20:9999",
            "http://user@10.0.1.20:8585",
            "http://8.8.8.8:8585",
        ),
    ),
    Row("services", "model_api_hai_types", "HAI_1,HAI_2", "HAI_9"),
    Row("services", "streamlit_hai_types", "HAI_1", "HAI_9"),
    Row("services", "model_api_manifest_uri", "s3://example-project-data-dev/serving/deployments", "/serving/deployments"),
    Row("services", "model_api_registry_uri", "s3://example-project-data-dev/lakehouse/feast/registry.pb", "registry.pb"),
    Row("services", "model_api_mlflow_uri", "http://127.0.0.1:5100", "https://mlflow.example.invalid"),
    Row("services", "host_job_cap_mib", 22528, "22528", 26816, (0, 1023, 32768, 22528.5, True, None)),
    Row("services", "model_api_rate_per_minute", 120, "120"),
    Row("services", "model_api_burst", 40, "40"),
    Row("services", "prometheus_retention_days", 10, "10"),
    Row("services", "prometheus_retention_size_mb", 1024, "1024"),
    Row(
        "services",
        "monitoring_memory_mib",
        {name: {"limit": 512, "reservation": 256} for name in ("prometheus", "grafana", "statsd_exporter")},
        [],
    ),
    *flags(
        "jobs",
        "train_enabled",
        "layer_jobs_enabled",
        "extended_schema_load_enabled",
        "job_lineage_enabled",
        "drift_enabled",
        "bronze_job_enabled",
        "publisher_job_enabled",
        "publisher_keys_enabled",
        "promote_enabled",
        "serve_enabled",
    ),
    # The contract requires host_jobs beside host_jobs_enabled, so the host families are listed explicitly and never defaulted.
    Row("jobs", "host_jobs_enabled", True, "true", with_=(("host_jobs", ["silver"]),)),
    Row("jobs", "layer_jobs", ["silver", "gold"], "silver"),
    Row("jobs", "images", {name: IMAGE % name for name in ("analytics", "quality", "spark")}, {"spark": "latest"}),
    Row("jobs", "train_images", {name: IMAGE % name for name in ("training", "feature_store")}, {"training": "latest"}),
    Row(
        "jobs",
        "job_role_arns",
        {"execution": ROLE % "job_execution", "write_silver_task": ROLE % "job_write_silver_task", "publisher_task": ROLE % "job_publisher_task"},
        {"write_silver_task": "x"},
    ),
    Row(
        "jobs",
        "writer_parameter_names",
        {"write_silver_task": ["/example_project/aws_polaris_silver_client_id", "/example_project/aws_polaris_silver_client_secret"]},
        {"write_silver_task": ["/example_project/aws_polaris_silver_client_id"]},
    ),
    Row("jobs", "log_group_name", "example_project_jobs_dev", 5),
    Row("jobs", "drift_images", {name: IMAGE % name for name in ("training", "feature_store", "drift")}, {"drift": "latest"}),
    Row("jobs", "drift_roles", {"execution": ROLE % "job_execution", "drift_task": ROLE % "job_drift_task"}, {"drift_task": "x"}),
    Row("jobs", "serve_roles", {"serve_task": ROLE % "job_serve_task"}, {"serve_task": "x"}),
    Row("jobs", "serve_manifest_prefix", "serving/deployments", "serving/deployments/"),
    Row(
        "jobs",
        "openmetadata_images",
        {"ingestion": IMAGE % "openmetadata_ingestion"},
        {"ingestion": "latest"},
    ),
    Row("jobs", "openmetadata_roles", {"execution": ROLE % "job_execution", "openmetadata_task": ROLE % "job_openmetadata_task"}, {"openmetadata_task": "x"}),
    Row(
        "jobs",
        "host_jobs",
        ["metadata", "silver"],
        "metadata",
        HOST_FAMILIES,
        (["unreviewed_family"], ["silver", "Metadata"], ["unlisted"]),
    ),
    Row(
        "jobs",
        "host_scratch_root",
        "/data/job_scratch/spill",
        5,
        "/data/job_scratch",
        (
            "data/job_scratch",
            "/data/job_scratch/",
            "/data/../etc",
            "/data/a..b",
            "/data//job_scratch",
            "/",
            "/a",
            "/data/job scratch",
            "/data/job_scratch.",
            "/data/scratch_a",
            "/data",
            "/mnt/job_scratch",
            "/data/job_scratch_other",
            "/data/job_scratch/../postgres",
        ),
    ),
    Row(
        "jobs",
        "host_repo_path",
        "/opt/hai/repo",
        5,
        None,
        ("opt/hai/repo", "/opt/hai/repo/", "/opt/../repo", "/opt/hai..repo", "/opt//hai", "/", "/opt/hai repo"),
    ),
    Row(
        "jobs",
        "openmetadata_ingestion_token_name",
        "/example_project/openmetadata_bot_ingestion",
        5,
        "/healthcare_hai_prediction/openmetadata_bot_ingestion",
        (
            "openmetadata_bot_ingestion",
            "/example_project/openmetadata_bot_other",
            "/example_project/nested/openmetadata_bot_ingestion",
            "/Example_Project/openmetadata_bot_ingestion",
            "/example_project/openmetadata_bot_ingestion/",
        ),
    ),
    Row(
        "jobs",
        "openmetadata_lineage_token_name",
        "/example_project/openmetadata_bot_lineage",
        5,
        "/healthcare_hai_prediction/openmetadata_bot_lineage",
        (
            "openmetadata_bot_lineage",
            "/example_project/openmetadata_bot_other",
            "/example_project/nested/openmetadata_bot_lineage",
            "/Example_Project/openmetadata_bot_lineage",
            "/example_project/openmetadata_bot_lineage/",
        ),
    ),
]
COMMITTED_DEFAULTS = [
    Row("iam", "github_oidc_enabled", False, "false", True),
    Row("iam", "github_oidc_plan_role_enabled", True, "true", False),
    Row("iam", "github_oidc_deploy_serving_enabled", False, "false", True),
]
# Inputs the renderers build from .env, the stack outputs and the recorded image digests: a render with no overrides holds them, and an overrides file
# may still replace them. Every other row input is a committed Terraform default, so a render with no overrides leaves it out.
RENDERED_INPUTS = {
    "services": {
        "airflow_launch_bucket_name",
        "airflow_launch_task_role_arn",
        "code_bucket_name",
        "code_fetch_task_role_arn",
        "mlflow_artifact_bucket",
        "mlflow_task_role_arn",
        "model_api_manifest_uri",
        "model_api_registry_uri",
        "model_api_task_role_arn",
        "openmetadata_task_role_arn",
        "serving_execution_role_arn",
        "streamlit_task_role_arn",
    },
    "jobs": {
        "aws_polaris_reader_client_id_name",
        "aws_polaris_reader_client_secret_name",
        "drift_mlflow_password_name",
        "mlflow_admin_password_name",
        "mlflow_metadata_reader_password_name",
        "openmetadata_ingestion_token_name",
        "openmetadata_lineage_token_name",
        "drift_images",
        "drift_roles",
        "images",
        "job_role_arns",
        "log_group_name",
        "openmetadata_images",
        "openmetadata_roles",
        "serve_roles",
        "train_images",
        "train_roles",
        "writer_parameter_names",
    },
}
IMAGE_REPOSITORIES = ("analytics", "quality", "spark", "training", "feature_store", "drift", "openmetadata_ingestion")
# Inputs that no row needs, with the reason. The storage retention flags have their own wrapper options and cases in run_e2e.
EXEMPT = {
    "mlflow_retention_enabled": "wrapper option --mlflow-retention, covered by run_e2e",
    "athena_retention_enabled": "wrapper option --athena-retention, covered by run_e2e",
    "prometheus_history_retention_enabled": "wrapper option --prometheus-history-retention, covered by run_e2e",
    "allow_destructive_teardown": "teardown guard of the platform stack, never an activation",
    "bronze_writer_prepared": "required key of the committed IAM preparation file",
    "job_writer_e2e_prepared": "required key of the committed IAM preparation file",
    "raw_without_history_enabled": "rendered from BRONZE_RAW_WITHOUT_HISTORY of .env, covered by tests/test_project_config.py",
    "host_job_memory_mib": "rendered by render_jobs_config from the job memory of the services stack output host_capacity_binding",
    "host_capacity_binding": "rendered by render_jobs_config from the services stack output host_capacity_binding",
}
# The platform stack takes no preparation file: its settings are the committed defaults, so its flags have no row.
PLATFORM_FLAGS = ("monitoring_enabled", "serving_enabled")
PLATFORM_LOG_GROUPS = ["airflow", "jobs", "openmetadata", "mlflow", "polaris", "postgres", "redis"]
PLATFORM_ENVIRONMENT_KEYS = ["aws_profile", "aws_region", "environment", "expected_account_id", "project_name"]
TOOL = (
    f"#!{sys.executable}\nimport json, os, sys\n"
    "args = sys.argv[1:]\n"
    "with open(os.environ['STANDIN_CALLS'], 'a') as log:\n    log.write(json.dumps(args) + '\\n')\n"
    "if 'output' in args:\n    outputs = json.load(open(os.environ['STANDIN_OUTPUTS']))\n"
    "    named = args[-1] if args[-1] not in ('output', '-json') else None\n"
    "    sys.stdout.write(json.dumps(outputs[named]['value'] if named else outputs))\n"
    "elif 'show' in args:\n    sys.stdout.write(open(os.environ['STANDIN_PLAN']).read())\n"
    # The state of an applied storage stack that holds no data key, for the renders with --before-data-key.
    "elif args[-2:] == ['state', 'pull']:\n"
    "    sys.stdout.write(json.dumps({'outputs': {'bucket_name': {'value': 'example-project-data-dev'}}, 'resources': []}))\n"
)


def variables_of(stack_directory: str) -> dict[str, str]:
    """The variables a stack declares, with the type word of each."""
    found: dict[str, str] = {}
    for path in sorted((ROOT / stack_directory).glob("*.tf")):
        for match in re.finditer(r'^variable "([a-z0-9_]+)" \{(.*?)\n\}\n', path.read_text(), re.S | re.M):
            kind = re.search(r"type\s*=\s*([^\n]+)", match.group(2))
            found[match.group(1)] = kind.group(1).strip() if kind else ""
    return found


def completeness() -> dict[str, bool]:
    """Every activation has preparation-file coverage, committed-default coverage or a stated reason for exemption."""
    covered = {(row.stack, row.name) for row in (*ROWS, *COMMITTED_DEFAULTS)}
    declared = {stack: variables_of(directory) for stack, directory in STACKS.items()}
    checks: dict[str, bool] = {}
    for stack, names in declared.items():
        exempt = {*EXEMPT, *(PLATFORM_FLAGS if stack == "platform" else ())}
        missing = sorted(name for name, kind in names.items() if kind == "bool" and (stack, name) not in covered and name not in exempt)
        checks[f"every boolean input of {stack} has preparation or committed-default coverage ({missing})"] = not missing
    checks["the owner-set host job cap host_job_cap_mib has preparation coverage"] = ("services", "host_job_cap_mib") in covered
    cap = re.search(r'variable "host_job_cap_mib" \{.*?default\s*=\s*(\d+)', (ROOT / "infra/services/variables.tf").read_text(), re.S)
    cap_contract = json.loads((ROOT / "data_contracts/infrastructure/services_preparation.schema.json").read_text())["properties"]["variables"]["properties"]
    checks["the services contract admits a whole-number host job cap below the nominal host memory"] = (
        cap is not None
        and int(cap.group(1)) == 21616
        and cap_contract.get("host_job_cap_mib", {}).get("type") == "integer"
        and cap_contract["host_job_cap_mib"].get("maximum", 32768) < 32768
    )
    platform = (ROOT / "infra/platform/variables.tf").read_text()
    for flag in PLATFORM_FLAGS:
        block = re.search(rf'variable "{flag}" \{{.*?default\s*=\s*(\w+)', platform, re.S)
        checks[f"the committed {flag} default of the platform stack is the live true"] = block is not None and block.group(1) == "true"
    block = re.search(r'variable "log_groups" \{.*?default\s*=\s*\[(.*?)\]', platform, re.S)
    found = re.findall(r'"([a-z0-9_]+)"', block.group(1)) if block else []
    checks[f"the committed log_groups default of the platform stack is the live set ({found})"] = found == PLATFORM_LOG_GROUPS
    checks["the platform stack declares no repository list: its repositories come from images.json"] = 'variable "ecr_repositories"' not in platform
    checks["the platform stack has no preparation contract"] = not list((ROOT / "data_contracts/infrastructure").glob("platform_prep*"))
    return checks


class Workspace:
    """A copy of the renderers and wrapper in a scratch folder, with a stand-in terraform and a synthetic environment file. A ``bucket`` gets the record of
    the data key cutover at the stage whose key policy names the roles, which an apply that carries the data key reads. Without one, S3 is a closed port."""

    def __init__(self, folder: Path, bucket: StateBucket | None = None) -> None:
        self.root = folder.resolve()
        self.endpoint = bucket.endpoint if bucket else "http://127.0.0.1:1"
        if bucket:
            held = data_key_cutover.Record(data_key_cutover.ROLES_NAMED, DATA_KEY_ARN)
            bucket.objects[data_key_cutover.RECORD_KEY] = data_key_cutover.encoded(held, deployment_digest(BUCKET, ACCOUNT))
        for name in SOURCES:
            source = ROOT / name
            if source.exists():
                target = self.root / name
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, target)
        add_repository_files(self.root)
        origin = ["-C", str(self.root), "remote", "add", "origin", ORIGIN]
        if run_command("git", origin, timeout=60).returncode:
            raise RuntimeError("the synthetic workspace took no origin")
        self.environment_file = self.root / "synthetic_environment.txt"
        self.environment_file.write_text(
            "AWS_REGION=us-west-2\nAWS_PROFILE=example_project_dev\nAWS_ACCOUNT_ID=111111111111\n"
            "PROJECT_NAME=example_project\nENVIRONMENT=dev\nS3_BUCKET=example-project-data-dev\n"
            f"GITHUB_REPOSITORY={REPOSITORY}\n"
        )
        self.tools = self.root / "tools"
        self.tools.mkdir()
        (self.tools / "terraform").write_text(TOOL)
        (self.tools / "terraform").chmod(0o700)
        (self.tools / "aws").write_text(
            f"#!{sys.executable}\nimport json, sys\n"
            'sys.stdout.write(json.dumps({"Account": "111111111111", "Arn": "arn:aws:iam::111111111111:user/example_project_dev"}))\n'
        )
        (self.tools / "aws").chmod(0o700)
        (self.tools / "git").symlink_to(shutil.which("git") or "/usr/bin/git")
        write_gh(self.tools)
        (self.tools / "dirname").symlink_to("/usr/bin/dirname")
        (self.tools / "bash").symlink_to("/bin/bash")
        (self.root / "aws_credentials").write_text("[example_project_dev]\naws_access_key_id=AKIAPROJECTSTANDIN\naws_secret_access_key=stand-in\n")
        (self.root / "aws_config").write_text("[profile example_project_dev]\nregion=us-west-2\n")
        self.plan = self.root / "standin_plan.json"
        self.calls = self.root / "terraform_calls.jsonl"
        self.outputs = self.root / "standin_outputs.json"
        # The platform outputs the services renderer reads, and the services output host_capacity_binding the jobs renderer reads for host jobs
        # (TEST FIXTURE ONLY, not measured values).
        binding = "job_memory_mib=23552 usable_memory_mib=30720 system_reserve_mib=2048 service_reservations_mib=5120"
        self.outputs.write_text(
            json.dumps(
                {
                    name: {"value": value}
                    for name, value in {
                        **SERVICES_FOUNDATION,
                        "host_capacity_binding": binding,
                        "alerts_topic_arn": ALERTS_TOPIC,
                        "data_key_arn": DATA_KEY_ARN,
                    }.items()
                }
            )
        )
        record = self.root / STACKS["services"] / "images.auto.tfvars.json"
        record.parent.mkdir(parents=True, exist_ok=True)
        record.write_text(json.dumps({"image_digests": {name: "sha256:" + "a" * 64 for name in IMAGE_REPOSITORIES}}))
        shutil.copy2(ROOT / DEFAULT_PREPARATION, self.root / "config/aws/iam_preparation.json")
        self.default_iam = (self.root / "config/aws/iam_preparation.json").read_text()

    def environment(self) -> dict[str, str]:
        base = {key: value for key, value in os.environ.items() if not key.startswith(("AWS_", "TF_"))}
        return {
            **base,
            "PATH": str(self.tools),
            "STANDIN_PLAN": str(self.plan),
            "STANDIN_OUTPUTS": str(self.outputs),
            "STANDIN_CALLS": str(self.calls),
            "PYTHON_BIN": sys.executable,
            "AWS_SHARED_CREDENTIALS_FILE": str(self.root / "aws_credentials"),
            "AWS_CONFIG_FILE": str(self.root / "aws_config"),
            "AWS_ENDPOINT_URL_S3": self.endpoint,
            "AWS_EC2_METADATA_DISABLED": "true",
        }

    def reviewed(self, stack: str, variables: dict[str, Any], digest: str | None = None) -> list[str]:
        """Write the reviewed file for a stack and return the renderer arguments that name it and its digest."""
        if stack == "iam":
            return []
        path = self.root / f"reviewed_{stack}.json"
        path.write_text(json.dumps({"schema_version": 1, "root": "jobs" if stack == "jobs" else stack, "variables": variables}, sort_keys=True) + "\n")
        return ["--preparation-inputs", str(path), "--preparation-sha256", digest or hashlib.sha256(path.read_bytes()).hexdigest()]

    def command(self, stack: str, variables: dict[str, Any] | None, *extra: str, digest: str | None = None) -> tuple[str, list[str]]:
        """The renderer (iam, jobs or platform, which also renders services) and its arguments, with no reviewed variables meaning the committed defaults."""
        if stack == "iam":
            document = json.loads(self.default_iam)
            (self.root / "config/aws/iam_preparation.json").write_text(json.dumps({**document, **(variables or {})}, indent=2) + "\n")
            return "iam", [
                "--stack",
                "iam",
                "--env-file",
                str(self.environment_file),
                "--admin-profile",
                ADMIN,
                *extra,
            ]
        module = "jobs" if stack == "jobs" else "platform"
        arguments = ["--env-file", str(self.environment_file)] if stack == "jobs" else ["--stack", stack, "--env-file", str(self.environment_file)]
        prepared = self.reviewed(stack, variables, digest) if variables is not None else []
        return module, [*arguments, *prepared, *extra]

    def run(self, stack: str, variables: dict[str, Any] | None, *extra: str, digest: str | None = None) -> Any:
        module, arguments = self.command(stack, variables, *extra, digest=digest)
        environment = self.environment()
        if module == "iam":
            return run_command(sys.executable, ["-m", "scripts.infrastructure.render_project_config", *arguments], cwd=self.root, env=environment, timeout=60)
        if module == "jobs":
            return run_command(sys.executable, ["-m", "scripts.infrastructure.render_jobs_config", *arguments], cwd=self.root, env=environment, timeout=60)
        return run_command(sys.executable, ["-m", "scripts.infrastructure.render_platform_config", *arguments], cwd=self.root, env=environment, timeout=60)

    def wrapper(self, stack: str, variables: dict[str, Any] | None, *arguments: str) -> Any:
        """Run the wrapper with an inert identity command and Terraform command log. The default action is plan."""
        options = {"iam": ["--iam", "--admin-profile", ADMIN], "platform": ["--platform"], "services": ["--services"], "jobs": ["--jobs"]}[stack]
        if stack == "iam":
            self.command(stack, variables)
        elif variables is not None:
            options += self.reviewed(stack, variables)
        (self.root / ".env").write_text(self.environment_file.read_text())
        line = " ".join(shlex.quote(item) for item in ["scripts/infrastructure/terraform.sh", *options, *(arguments or ("plan",))])
        (self.root / "call_wrapper.sh").write_text(f"#!/bin/bash\nexec bash {line}\n")
        return run_command("bash", ["call_wrapper.sh"], cwd=self.root, env=self.environment() | {"PYTHON_BIN": sys.executable}, timeout=60)

    def image_digests(self) -> dict[str, str]:
        """The recorded digests the services stack reads and the jobs renderer pins its images by."""
        return dict(json.loads((self.root / STACKS["services"] / "images.auto.tfvars.json").read_text())["image_digests"])

    def written(self, stack: str) -> dict[str, Any] | None:
        path = self.root / OUTPUTS[stack]
        return json.loads(path.read_text()) if path.is_file() else None

    def clear(self, stack: str) -> None:
        (self.root / OUTPUTS[stack]).unlink(missing_ok=True)

    def called(self) -> list[list[str]]:
        return [json.loads(line) for line in self.calls.read_text().splitlines()] if self.calls.exists() else []


def plan_document(rendered: dict[str, Any], flags_off: dict[str, Any], extra: dict[str, Any] | None = None) -> dict[str, Any]:
    """A synthetic saved plan whose variables are the rendered inputs, the extra changes and the other inputs at their defaults."""
    values = {**flags_off, **rendered, **(extra or {})}
    declared = {name: ({"default": flags_off[name]} if name in flags_off else {}) for name in values}
    return {
        "complete": True,
        "errored": False,
        "variables": {name: {"value": value} for name, value in values.items()},
        "configuration": {"root_module": {"variables": declared}},
    }


def row_cases(workspace: Workspace, row: Row) -> dict[str, bool]:
    """Accept, refuse and default cases of one row through the renderer."""
    stack, name = row.stack, row.name
    label = f"{stack} {name}"
    checks: dict[str, bool] = {}
    workspace.clear(stack)
    accepted = workspace.run(stack, row_variables(row, row.good))
    written = workspace.written(stack) or {}
    checks[f"{label}: the reviewed value renders exactly"] = accepted.returncode == 0 and written.get(name) == row.good
    workspace.clear(stack)
    refused = workspace.run(stack, row_variables(row, row.bad))
    checks[f"{label}: a value of the wrong type is refused and nothing is written"] = refused.returncode == 2 and workspace.written(stack) is None
    workspace.clear(stack)
    unknown = workspace.run(stack, {f"{name}_unreviewed": row.good, **dict(row.with_)})
    checks[f"{label}: an unreviewed name is refused and nothing is written"] = unknown.returncode == 2 and workspace.written(stack) is None
    for index, value in enumerate(row.refuse):
        workspace.clear(stack)
        stray = workspace.run(stack, row_variables(row, value))
        checks[f"{label}: a constrained value {index} is refused and nothing is written"] = stray.returncode == 2 and workspace.written(stack) is None
    workspace.clear(stack)
    default = workspace.run(stack, None)
    rendered_by_default = name in RENDERED_INPUTS.get(stack, set())
    checks[f"{label}: a default render {'builds it from .env and the stack outputs' if rendered_by_default else 'leaves it out'}"] = (
        default.returncode == 0 and ((name in (workspace.written(stack) or {})) == rendered_by_default)
    )
    return checks


def plan_cases(workspace: Workspace, row: Row, siblings: list[Row]) -> dict[str, bool]:
    """The saved-plan check of one row: a plan with the overriding value passes, and the same plan without the overrides file is refused.

    A switch that is on by default is overridden with false. An input the renderer builds is refused when the plan holds another value than the built one.
    """
    stack, name = row.stack, row.name
    label = f"{stack} {name} plan"
    built = name in RENDERED_INPUTS.get(stack, set())
    switched_off = isinstance(row.good, bool) and committed_default(row)
    override = not row.good if switched_off else row.good
    other = row.bad if built else override
    off = {sibling.name: committed_default(sibling) for sibling in siblings if isinstance(sibling.good, bool) or sibling.default is not None}
    checks: dict[str, bool] = {}
    workspace.clear(stack)
    workspace.run(stack, row_variables(row, override))
    rendered = dict(workspace.written(stack) or {})
    extra: dict[str, Any] = {}
    if stack == "iam":
        deployment = {
            "aws_profile": "example_project_dev",
            "aws_region": "us-west-2",
            "data_bucket_name": "example-project-data-dev",
            "environment": "dev",
            "expected_account_id": ACCOUNT,
            "project_name": "example_project",
            **iam_names("example_project"),
            "github_oidc_subject_prefix": ANSWER["sub_claim_prefix"],
        }
        rendered = {**deployment, **rendered}
        extra = {"admin_profile": ADMIN}
    elif stack == "services":
        rendered["image_digests"] = workspace.image_digests()
    workspace.plan.write_text(json.dumps(plan_document(rendered, off, extra)))
    good = workspace.run(stack, row_variables(row, override), "--check-plan", str(workspace.plan))
    checks[f"{label}: a plan that carries the overriding value is accepted"] = good.returncode == 0
    without = {key: value for key, value in rendered.items() if key != name}
    workspace.plan.write_text(json.dumps(plan_document(without, off, {**row_variables(row, other), **extra})))
    refused = workspace.run(stack, None if stack != "iam" else {}, "--check-plan", str(workspace.plan))
    action = "holds another value than the built one" if built else ("turns it off" if switched_off else "enables it")
    checks[f"{label}: a plan that {action} without the overrides file is refused"] = refused.returncode == 2
    return checks


def digest_cases(workspace: Workspace) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for stack, name in (("jobs", "serve_enabled"), ("services", "model_api_enabled")):
        workspace.clear(stack)
        wrong = workspace.run(stack, {name: True}, digest="0" * 64)
        checks[f"{stack}: a file that differs from its digest is refused and nothing is written"] = wrong.returncode == 2 and workspace.written(stack) is None
    return checks


def committed_default_cases(workspace: Workspace, row: Row) -> dict[str, bool]:
    """Check a committed-default route through the real renderer and wrapper with synthetic saved plans and inert commands."""
    stack, name = row.stack, row.name
    label = f"{stack} {name} committed default"
    checks: dict[str, bool] = {}
    workspace.clear(stack)
    result = workspace.run(stack, None)
    deployment_path = workspace.root / STACKS[stack] / "deployment.auto.tfvars.json"
    deployment = json.loads(deployment_path.read_text())
    preparation = workspace.written(stack) or {}
    checks[f"{label}: rendering leaves activation to the committed default"] = result.returncode == 0 and name not in deployment and name not in preparation
    workspace.calls.unlink(missing_ok=True)
    result = workspace.wrapper(stack, None)
    directory = f"-chdir={workspace.root / STACKS[stack]}"
    checks[f"{label}: wrapper plan reaches terraform without an activation override"] = result.returncode == 0 and workspace.called() == [
        [directory, "plan", "-input=false", f"-var=admin_profile={ADMIN}"]
    ]
    for default in (False, True):
        prefix = f"{label} {str(default).lower()}"
        plan = plan_document({**deployment, **preparation}, {name: default}, {"admin_profile": ADMIN})
        workspace.plan.write_text(json.dumps(plan))
        result = workspace.run(stack, None, "--check-plan", str(workspace.plan))
        checks[f"{prefix}: the renderer accepts the matching saved plan"] = result.returncode == 0 and "Rendered private Terraform inputs" in result.stdout
        workspace.calls.unlink(missing_ok=True)
        result = workspace.wrapper(stack, None, "apply", str(workspace.plan))
        show = [directory, "show", "-json", str(workspace.plan)]
        checks[f"{prefix}: wrapper apply checks the plan before reaching terraform apply"] = result.returncode == 0 and workspace.called() == [
            show,
            [directory, "apply", "-input=false", str(workspace.plan)],
        ]
        checks[f"{prefix}: wrapper rendering keeps the activation out of both input files"] = name not in json.loads(
            deployment_path.read_text()
        ) and name not in (workspace.written(stack) or {})
        plan["variables"][name]["value"] = not default
        workspace.plan.write_text(json.dumps(plan))
        message = f"Saved plan input {name} is not its committed default"
        result = workspace.run(stack, None, "--check-plan", str(workspace.plan))
        checks[f"{prefix}: the renderer refuses an override of the committed default"] = (
            result.returncode == 2 and message in result.stderr and not result.stdout
        )
        workspace.calls.unlink(missing_ok=True)
        result = workspace.wrapper(stack, None, "apply", str(workspace.plan))
        checks[f"{prefix}: wrapper refuses the override before terraform apply"] = (
            result.returncode == 2 and message in result.stderr and not result.stdout and workspace.called() == [show]
        )
    for value in (row.default, row.good, row.bad):
        workspace.clear(stack)
        result = workspace.run(stack, {name: value})
        message = "The IAM preparation file must hold the four inputs"
        checks[f"{label}: preparation input {value!r} is refused by the closed contract"] = (
            result.returncode == 2 and message in result.stderr and workspace.written(stack) is None
        )
        workspace.calls.unlink(missing_ok=True)
        result = workspace.wrapper(stack, {name: value})
        checks[f"{label}: wrapper refuses preparation input {value!r} before terraform"] = (
            result.returncode == 2 and message in result.stderr and workspace.written(stack) is None and not workspace.called()
        )
    workspace.command(stack, None)
    return checks


def wrapper_cases(workspace: Workspace) -> dict[str, bool]:
    """One activation per stack through terraform.sh itself: it renders the reviewed value and then reaches the stand-in terraform."""
    checks: dict[str, bool] = {}
    for stack, name in (
        ("iam", "serve_prepared"),
        ("iam", "airflow_launch_prepared"),
        ("services", "model_api_enabled"),
        ("jobs", "serve_enabled"),
    ):
        workspace.clear(stack)
        result = workspace.wrapper(stack, {name: True})
        written = workspace.written(stack) or {}
        checks[f"wrapper {stack}: {name} set to true is rendered and plan runs"] = result.returncode == 0 and written.get(name) is True
        workspace.clear(stack)
        refused = workspace.wrapper(stack, {name: "true"})
        checks[f"wrapper {stack}: {name} set to a string is refused before terraform"] = refused.returncode == 2 and workspace.written(stack) is None
    return checks | launch_wrapper_cases(workspace) | launch_refusal_cases(workspace)


def launch_refusal_cases(workspace: Workspace) -> dict[str, bool]:
    """Each refused launch value fails for its own reason: the message says to set that input, not that the name is unknown."""
    checks: dict[str, bool] = {}
    for row in (item for item in ROWS if item.name.startswith("airflow_launch_") and item.refuse):
        for index, value in enumerate(row.refuse):
            workspace.clear("iam")
            result = workspace.run("iam", {row.name: value})
            checks[f"{row.name}: constrained value {index} is refused by the rule of that input"] = (
                result.returncode == 2 and f"Set {row.name} " in (result.stderr + result.stdout) and workspace.written("iam") is None
            )
    workspace.clear("iam")
    result = workspace.run("iam", {"airflow_launch_prepared": True, "airflow_launch_families": []})
    checks["airflow_launch_families: an empty list is refused while the launch role is prepared"] = (
        result.returncode == 2 and "Set airflow_launch_families " in (result.stderr + result.stdout) and workspace.written("iam") is None
    )
    workspace.clear("iam")
    result = workspace.run("iam", {"airflow_launch_families": []})
    checks["airflow_launch_families: an empty list is accepted while the launch role is not prepared"] = result.returncode == 0
    return checks


def launch_wrapper_cases(workspace: Workspace) -> dict[str, bool]:
    """The Airflow launch role through terraform.sh: an enabled plan with its families and prefix, a disabled plan, and the refusal of a -var override."""
    checks: dict[str, bool] = {}
    enabled = {"airflow_launch_prepared": True, "airflow_launch_families": ["serve", "train"], "airflow_launch_record_prefix": "example/records/"}
    workspace.clear("iam")
    result = workspace.wrapper("iam", enabled)
    checks["wrapper iam: an enabled launch role with its families and prefix is rendered whole and plan runs"] = result.returncode == 0 and all(
        (workspace.written("iam") or {}).get(key) == value for key, value in enabled.items()
    )
    workspace.clear("iam")
    result = workspace.wrapper("iam", {"airflow_launch_prepared": False})
    checks["wrapper iam: a disabled launch role is rendered as false and plan runs"] = (
        result.returncode == 0 and (workspace.written("iam") or {}).get("airflow_launch_prepared") is False
    )
    workspace.clear("iam")
    result = workspace.wrapper("iam", {"airflow_launch_prepared": True, "airflow_launch_families": []})
    checks["wrapper iam: an enabled launch role with no family is refused before terraform"] = result.returncode == 2 and workspace.written("iam") is None
    workspace.clear("iam")
    result = workspace.wrapper("iam", None, "plan", "-var=airflow_launch_prepared=true")
    checks["wrapper iam: a -var override of the launch flag is refused"] = result.returncode == 2 and workspace.written("iam") is None
    return checks


def platform_cases(workspace: Workspace) -> dict[str, bool]:
    """The platform stack takes only the .env values: a preparation file is refused, and a saved plan must carry the committed defaults."""
    checks: dict[str, bool] = {}
    stack = "platform"
    workspace.clear(stack)
    result = workspace.run(stack, None)
    checks["platform: a default render writes only the five .env values"] = (
        result.returncode == 0 and sorted(workspace.written(stack) or {}) == PLATFORM_ENVIRONMENT_KEYS
    )
    rendered = dict(workspace.written(stack) or {})
    for name, value in (("serving_enabled", True), ("monitoring_enabled", False), ("scratch_volume_gb", 120), ("ecr_repositories", ["airflow"])):
        workspace.clear(stack)
        refused = workspace.run(stack, {name: value})
        checks[f"platform: a reviewed {name} file is refused and nothing is written"] = (
            refused.returncode == 2 and "takes no preparation inputs" in refused.stderr and workspace.written(stack) is None
        )
        workspace.calls.unlink(missing_ok=True)
        refused = workspace.wrapper(stack, {name: value})
        checks[f"wrapper platform: a reviewed {name} file is refused before terraform"] = (
            refused.returncode == 2
            and "Preparation inputs are allowed only with --jobs or --services." in refused.stderr
            and workspace.written(stack) is None
            and not workspace.called()
        )
    defaults = {"monitoring_enabled": True, "serving_enabled": True, "scratch_volume_gb": 60}
    directory, storage = f"-chdir={workspace.root / STACKS[stack]}", f"-chdir={workspace.root / 'infra'}"
    # The wrapper keeps the services that the applied platform state holds on the data key, so it reads that state and the key before the saved plan.
    reads = [[directory, "state", "list"], [directory, "state", "pull"], [storage, "output", "-json", "data_key_arn"]]
    for override, accepted in (({}, True), ({"serving_enabled": False}, False), ({"scratch_volume_gb": 120}, False)):
        workspace.clear(stack)
        workspace.run(stack, None)
        workspace.plan.write_text(json.dumps(plan_document(rendered, defaults, override)))
        result = workspace.run(stack, None, "--check-plan", str(workspace.plan))
        label = f"platform plan {override or 'with the committed defaults'}"
        checks[f"{label}: the renderer {'accepts' if accepted else 'refuses'} it"] = (
            result.returncode == 0 if accepted else result.returncode == 2 and "Saved plan inputs differ" in result.stderr
        )
        workspace.calls.unlink(missing_ok=True)
        result = workspace.wrapper(stack, None, "apply", str(workspace.plan))
        show = [directory, "show", "-json", str(workspace.plan)]
        expected = [*reads, show, *([[directory, "apply", "-input=false", str(workspace.plan)]] if accepted else [])]
        checks[f"{label}: the wrapper {'applies' if accepted else 'stops before apply for'} it"] = (
            result.returncode == (0 if accepted else 2) and workspace.called() == expected
        )
    return checks


def host_job_cap_cases(workspace: Workspace) -> dict[str, bool]:
    """The reviewed host job cap through the renderer and the wrapper: its bounds, and a saved plan that must carry exactly the reviewed cap."""
    checks: dict[str, bool] = {}
    stack, name = "services", "host_job_cap_mib"
    directory = f"-chdir={workspace.root / STACKS[stack]}"
    siblings = [row for row in ROWS if row.stack == stack]
    off = {row.name: committed_default(row) for row in siblings if isinstance(row.good, bool) or row.default is not None}
    for cap in (1024, 22528, 26816, 32767):
        workspace.clear(stack)
        result = workspace.run(stack, {name: cap})
        checks[f"host job cap {cap} MiB: the bounded whole number renders exactly"] = (
            result.returncode == 0 and (workspace.written(stack) or {}).get(name) == cap
        )
    workspace.clear(stack)
    result = workspace.wrapper(stack, {name: 22528})
    checks["wrapper services: a reviewed 22528 MiB cap is rendered and plan runs"] = (
        result.returncode == 0 and (workspace.written(stack) or {}).get(name) == 22528
    )
    for refused_cap in (0, 1023, 32768, 22528.5, "22528"):
        workspace.clear(stack)
        workspace.calls.unlink(missing_ok=True)
        result = workspace.wrapper(stack, {name: refused_cap})
        checks[f"wrapper services: host job cap {refused_cap!r} is refused before terraform"] = (
            result.returncode == 2 and workspace.written(stack) is None and not any(call[0] == directory for call in workspace.called())
        )
    workspace.clear(stack)
    workspace.run(stack, {name: 22528})
    rendered = {**(workspace.written(stack) or {}), "image_digests": workspace.image_digests()}
    for planned, accepted in ((22528, True), (26816, False), (21000, False)):
        workspace.plan.write_text(json.dumps(plan_document({**rendered, name: planned}, off)))
        result = workspace.run(stack, {name: 22528}, "--check-plan", str(workspace.plan))
        checks[f"host job cap plan {planned} against reviewed 22528: the renderer {'accepts' if accepted else 'refuses'} it"] = (
            result.returncode == 0 if accepted else result.returncode == 2 and "Saved plan inputs differ" in result.stderr
        )
    workspace.plan.write_text(json.dumps(plan_document({**{key: value for key, value in rendered.items() if key != name}, name: 22528}, off)))
    result = workspace.run(stack, None, "--check-plan", str(workspace.plan))
    checks["host job cap plan 22528 with no reviewed file: the renderer refuses it against the committed default"] = (
        result.returncode == 2 and "Saved plan inputs differ" in result.stderr
    )
    workspace.plan.write_text(json.dumps(plan_document({**rendered, name: 26816}, off)))
    workspace.calls.unlink(missing_ok=True)
    result = workspace.wrapper(stack, {name: 22528}, "apply", str(workspace.plan))
    calls = workspace.called()
    checks["wrapper services: a plan with another cap than the reviewed one stops before the apply"] = (
        result.returncode == 2 and bool(calls) and calls[-1] == [directory, "show", "-json", str(workspace.plan)] and not any("apply" in call for call in calls)
    )
    return checks


PROCEDURE_LOCK = "standin-host:1:20261110T220000Z:0123abcd"  # an apply lock token in its shape, not a credential
PROCEDURE_STUB = (
    "import json, sys\nfrom pathlib import Path\n"
    "with Path('services_apply_calls.jsonl').open('a') as calls:\n    calls.write(json.dumps(sys.argv[1:]) + '\\n')\n"
    f"if sys.argv[1] == 'lock':\n    print('{PROCEDURE_LOCK}')\n"
)


# The contract requires the host families beside host_jobs_enabled. A family other than metadata keeps the platform address out of these cases.
PROCEDURE_JOBS_VARIABLES = {"host_jobs_enabled": True, "host_jobs": ["silver"]}


def procedure_lines() -> list[str]:
    """The command lines of the owner procedure in the docstring of services_apply.py: the indented lines between its first sentence and the next section."""
    document = ast.get_docstring(ast.parse((ROOT / "scripts/infrastructure/services_apply.py").read_text())) or ""
    section = document[document.index("Changing the host job cap") : document.index("Run from the repository root")]
    return [line[4:] for line in section.splitlines() if line.startswith("    ")]


def procedure_commands(lines: list[str]) -> dict[str, list[str]]:
    """The lines of the procedure by kind: assignments, the wrapper commands, the services_apply commands and the policy commands."""
    kinds: dict[str, list[str]] = {"assignments": [], "wrapper": [], "services_apply": [], "policies": [], "other": []}
    for line in lines:
        if line.startswith(("bash ", "bash\t")):
            kinds["wrapper"].append(line)
        elif "scripts.infrastructure.services_apply" in line:
            kinds["services_apply"].append(line)
        elif "infra.iam.scripts.manage_policies" in line:
            kinds["policies"].append(line)
        elif re.match(r"(export )?[A-Z_]+=", line):
            kinds["assignments"].append(line)
        else:
            kinds["other"].append(line)
    return kinds


def procedure_arguments(line: str, module: str, environment: dict[str, str]) -> list[str]:
    """The arguments the line gives the module, with the shell variables of the procedure filled in."""
    inner = re.search(r"\$\((.*?) \| sed ", line)
    text = re.sub(r"\$\{?([A-Z_]+)\}?", lambda match: environment.get(match[1], match[0]), inner.group(1) if inner else line)
    words = shlex.split(text.removeprefix("export "))
    return words[words.index(module) + 1 :]


def procedure_cases(workspace: Workspace) -> dict[str, bool]:
    """Run each command shape of the owner procedure as written, for the default cap and for a reviewed lower cap: the wrapper commands through
    terraform.sh with inert tools, the services_apply and policy commands through their real argument parsers."""
    checks: dict[str, bool] = {}
    lines = procedure_lines()
    kinds = procedure_commands(lines)
    checks["the procedure has no placeholder in angle brackets"] = not any(re.search(r"<[A-Za-z]", line) for line in lines)
    checks["the procedure lists wrapper, services_apply and policy commands"] = bool(kinds["wrapper"] and kinds["services_apply"] and kinds["policies"])
    services_apply = importlib.import_module("scripts.infrastructure.services_apply")
    policies = importlib.import_module("infra.iam.scripts.manage_policies")
    literals = {match[2]: match[3] for line in kinds["assignments"] if (match := re.match(r"(export )?([A-Z_]+)=([^\s\"$()]+)$", line)) is not None}
    checks["the procedure names the inputs files, the interpreter and the wrapper as literals"] = {
        "SERVICES_INPUTS",
        "JOBS_INPUTS",
        "PY",
        "TF",
    } <= literals.keys()
    for stack, name in (("services", "SERVICES"), ("jobs", "JOBS")):
        derived = [line for line in kinds["assignments"] if line.startswith(f"{name}_SHA=")]
        checks[f"the {stack} digest is the SHA-256 of the inputs file"] = (
            len(derived) == 1 and "shasum -a 256" in derived[0] and f'"${name}_INPUTS"' in derived[0]
        )
    (workspace.root / "scripts/infrastructure/services_apply.py").write_text(PROCEDURE_STUB)
    (workspace.root / ".env").write_text(workspace.environment_file.read_text())
    environment_base = {
        "DATA_KEY_ARN": DATA_KEY_ARN,
        "PY": sys.executable,
        "TF": literals["TF"],
        "TOKEN": PROCEDURE_LOCK,
        "ADMIN_PROFILE": ADMIN,
        "DIGEST": "0" * 64,
    }
    for label, cap in (("default cap", None), ("reviewed cap 22528", 22528)):
        variables: dict[str, Any] = {} if cap is None else {"host_job_cap_mib": cap}
        for stack, key in (("services", "SERVICES_INPUTS"), ("jobs", "JOBS_INPUTS")):
            path = workspace.root / literals[key]
            path.parent.mkdir(parents=True, exist_ok=True)
            document = {"schema_version": 1, "root": stack, "variables": variables if stack == "services" else PROCEDURE_JOBS_VARIABLES}
            path.write_text(json.dumps(document, sort_keys=True) + "\n")
        environment = {
            **environment_base,
            "SERVICES_SHA": hashlib.sha256((workspace.root / literals["SERVICES_INPUTS"]).read_bytes()).hexdigest(),
            "JOBS_SHA": hashlib.sha256((workspace.root / literals["JOBS_INPUTS"]).read_bytes()).hexdigest(),
            "SERVICES_INPUTS": literals["SERVICES_INPUTS"],
            "JOBS_INPUTS": literals["JOBS_INPUTS"],
        }
        binding = f"job_memory_mib={cap or 23552} usable_memory_mib=30720 system_reserve_mib=2048 service_reservations_mib=5120"
        workspace.outputs.write_text(
            json.dumps(
                {
                    name: {"value": value}
                    for name, value in {
                        **SERVICES_FOUNDATION,
                        "host_capacity_binding": binding,
                        "alerts_topic_arn": ALERTS_TOPIC,
                        "data_key_arn": DATA_KEY_ARN,
                    }.items()
                }
            )
        )
        arrays = [line for line in kinds["assignments"] if "=(" in line]
        for line in kinds["wrapper"]:
            stack = next(item for item in ("services", "jobs", "iam") if f"--{item}" in line or f"{item.upper()}_FLAGS" in line)
            applying = " apply " in f" {line} "
            cap_variables = variables if stack == "services" else (PROCEDURE_JOBS_VARIABLES if stack == "jobs" else None)
            siblings = [row for row in ROWS if row.stack == stack]
            off = {row.name: committed_default(row) for row in siblings if isinstance(row.good, bool) or row.default is not None}
            workspace.clear(stack)
            workspace.run(stack, cap_variables)
            rendered = dict(workspace.written(stack) or {})
            extra: dict[str, Any] = {}
            if stack == "iam":
                rendered = {
                    "aws_profile": "example_project_dev",
                    "aws_region": "us-west-2",
                    "data_bucket_name": "example-project-data-dev",
                    "environment": "dev",
                    "expected_account_id": ACCOUNT,
                    "project_name": "example_project",
                    **iam_names("example_project"),
                    "github_oidc_subject_prefix": ANSWER["sub_claim_prefix"],
                    **rendered,
                }
                # The project profile plans and applies the IAM stack: its saved plan names no administrator.
                checks[f"{label}: runs as the project profile: {line[:90]}"] = "--admin-profile" not in line
            elif stack == "services":
                rendered["image_digests"] = workspace.image_digests()
            workspace.plan.write_text(json.dumps(plan_document(rendered, off, extra)))
            workspace.clear(stack)
            workspace.calls.unlink(missing_ok=True)
            (workspace.root / "services_apply_calls.jsonl").unlink(missing_ok=True)
            (workspace.root / "procedure_step.sh").write_text("set -euo pipefail\n" + "\n".join([*arrays, line]) + "\n")
            result = run_command(
                "bash", ["procedure_step.sh"], cwd=workspace.root, env=workspace.environment() | environment | {"PYTHON_BIN": sys.executable}, timeout=60
            )
            written = workspace.written(stack) or {}
            ok = result.returncode == 0 and (stack != "services" or written.get("host_job_cap_mib") == cap)
            if applying and stack == "services":
                holds = [json.loads(item) for item in (workspace.root / "services_apply_calls.jsonl").read_text().splitlines()]
                ok = ok and [item[0] for item in holds] == ["lock", "hold", "settle"] and "--migration" in holds[1] and holds[-1][-1] == "--keep-hold"
                frozen_inputs = ["--jobs-inputs", literals["JOBS_INPUTS"], "--jobs-sha256", environment["JOBS_SHA"]]
                ok = ok and (holds[1][-4:] == frozen_inputs if "--continue-launch-hold" not in line else "--jobs-inputs" not in holds[1])
            if "--continue-launch-hold" in line:
                holds = [json.loads(item) for item in (workspace.root / "services_apply_calls.jsonl").read_text().splitlines()]
                ok = ok and holds[0][-2:] == ["--continue-token", PROCEDURE_LOCK]
            checks[f"{label}: {line[:100]}"] = ok
        for line in kinds["services_apply"]:
            try:
                parsed = services_apply.build_parser().parse_args(procedure_arguments(line, "scripts.infrastructure.services_apply", environment))
                ok = parsed.command in {"status", "finish"} and (
                    parsed.command != "finish" or parsed.token == PROCEDURE_LOCK and bool(parsed.statement.strip())
                )
            except SystemExit:
                ok = False
            checks[f"{label}: parsed by services_apply: {line[:90]}"] = ok
        for line in kinds["policies"]:
            try:
                parsed = policies.build_parser().parse_args(procedure_arguments(line, "infra.iam.scripts.manage_policies", environment))
                ok = (
                    parsed.action in {"plan", "apply"}
                    and parsed.admin_profile == ADMIN
                    and parsed.data_key_arn == DATA_KEY_ARN
                    and (parsed.action != "apply" or parsed.digest == "0" * 64)
                )
            except SystemExit:
                ok = False
            checks[f"{label}: parsed by manage_policies: {line[:90]}"] = ok
    return checks


def scratch_root_cases(workspace: Workspace) -> dict[str, bool]:
    """The jobs scratch root through the renderer and the wrapper: only the scratch mount boot creates, or a folder inside it, is admitted."""
    checks: dict[str, bool] = {}
    stack, name = "jobs", "host_scratch_root"
    for root in ("/data/job_scratch", "/data/job_scratch/spill"):
        workspace.clear(stack)
        result = workspace.run(stack, {name: root})
        checks[f"scratch root {root}: the scratch mount and a folder in it render exactly"] = (
            result.returncode == 0 and (workspace.written(stack) or {}).get(name) == root
        )
    for root in ("/data/scratch_a", "/data"):
        workspace.clear(stack)
        result = workspace.run(stack, {name: root})
        checks[f"scratch root {root}: the renderer refuses a folder of the data volume and writes nothing"] = (
            result.returncode == 2 and workspace.written(stack) is None
        )
        workspace.clear(stack)
        workspace.calls.unlink(missing_ok=True)
        result = workspace.wrapper(stack, {name: root})
        checks[f"wrapper jobs: scratch root {root} is refused before terraform"] = (
            result.returncode == 2 and workspace.written(stack) is None and not workspace.called()
        )
    workspace.clear(stack)
    result = workspace.wrapper(stack, {name: "/data/job_scratch"})
    checks["wrapper jobs: the default scratch root is rendered and plan runs"] = (
        result.returncode == 0 and (workspace.written(stack) or {}).get(name) == "/data/job_scratch"
    )
    return checks


def copied_table_cases(workspace: Workspace) -> dict[str, bool]:
    """The key policy renderer that the workspace holds, over the workspace's own two tables: a table that SOURCES leaves out is refused (exit 2)."""
    for name in GOLDEN_FILES:
        (workspace.root / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / name, workspace.root / name)
    command = ["-m", "scripts.infrastructure.data_key_policy", "golden"]
    result = run_command(sys.executable, command, cwd=workspace.root, env=workspace.environment(), timeout=60)
    return {"the copied key policy renderer renders the committed golden files from the copied tables": result.returncode == 0 and not result.stdout}


def run(output: Path) -> dict[str, dict[str, bool]]:
    results: dict[str, dict[str, bool]] = {"completeness": completeness()}
    with (
        tempfile.TemporaryDirectory(prefix="activation_inputs_") as folder,
        StateBucket({"AKIAPROJECTSTANDIN": "project"}, name=BUCKET) as bucket,
    ):
        workspace = Workspace(Path(folder), bucket)
        rows: dict[str, bool] = {}
        for row in ROWS:
            rows |= row_cases(workspace, row)
        results["rows"] = rows
        plans: dict[str, bool] = {}
        for row in ROWS:
            if isinstance(row.good, bool) or row.default is not None:
                plans |= plan_cases(workspace, row, [item for item in ROWS if item.stack == row.stack])
        results["plans"] = plans
        results["digests"] = digest_cases(workspace)
        results["wrapper"] = wrapper_cases(workspace)
        results["platform"] = platform_cases(workspace)
        results["host_job_cap"] = host_job_cap_cases(workspace)
        results["procedure"] = procedure_cases(workspace)
        results["scratch_root"] = scratch_root_cases(workspace)
        results["copied_tables"] = copied_table_cases(workspace)
        results["committed_defaults"] = {name: ok for row in COMMITTED_DEFAULTS for name, ok in committed_default_cases(workspace, row).items()}
    output.mkdir(parents=True)
    (output / "report.json").write_text(json.dumps(results, indent=2, sort_keys=True) + "\n")
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, required=True, help="a new folder for the report")
    arguments = parser.parse_args()
    results = run(arguments.out)
    failed = [f"{group}: {name}" for group, checks in results.items() for name, ok in checks.items() if not ok]
    total = sum(len(checks) for checks in results.values())
    for line in failed:
        sys.stdout.write(f"FAIL {line}\n")
    sys.stdout.write(f"activation inputs E2E: {total - len(failed)} of {total} checks passed\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
