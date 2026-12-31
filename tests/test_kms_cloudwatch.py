"""CloudWatch Logs and SNS topics KMS encryption: real offline Terraform plans proving in-place updates, rollback and unchanged alerts subscriptions, and the
commands of the owner guide."""

from __future__ import annotations

import argparse
import itertools
import json
import os
import re
import shlex
import shutil
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from scripts.infrastructure import aws_tasks, host_session
from scripts.infrastructure.render_platform_config import ConfigurationError, platform_selection
from scripts.process import run_command
from tests.support import check

REPO_ROOT = Path(__file__).resolve().parents[1]
PLATFORM_STACK = REPO_ROOT / "infra" / "platform"
IAM_STACK = REPO_ROOT / "infra" / "iam"
ALERTS_STACK = REPO_ROOT / "infra" / "alerts"
GUIDE_PATH = REPO_ROOT / "docs" / "terraform_state_migration.md"
ACCOUNT = "111111111111"
REGION = "eu-west-1"
PROJECT = "example_project"
ENVIRONMENT = "dev"
PROFILE = f"{PROJECT}_{ENVIRONMENT}"
KEY = f"arn:aws:kms:{REGION}:{ACCOUNT}:key/00000000-0000-0000-0000-000000000000"
OTHER_KEY = f"arn:aws:kms:{REGION}:{ACCOUNT}:key/11111111-2222-3333-4444-555555555555"
PROVIDER_ID = 'provider["registry.terraform.io/hashicorp/aws"]'
LOG_GROUPS = ("airflow", "jobs", "mlflow", "monitoring", "openmetadata", "polaris", "postgres", "redis")
ALERTS_TOPIC_ARN = f"arn:aws:sns:{REGION}:{ACCOUNT}:{PROJECT}_alerts_{ENVIRONMENT}"
BUDGET_TOPIC_ARN = f"arn:aws:sns:{REGION}:{ACCOUNT}:{PROJECT}_budget_alerts_{ENVIRONMENT}"
BUDGET_SERVICES = [
    "Amazon Elastic Compute Cloud - Compute",
    "EC2 - Other",
    "Amazon Virtual Private Cloud",
    "Amazon Elastic Container Service",
    "Amazon Elastic Load Balancing",
    "AmazonCloudWatch",
    "Amazon EC2 Container Registry (ECR)",
]
KEY_SECTIONS = ("CloudWatch Logs", "Amazon SNS alerts")
MODULE_START = ".venv/bin/python -m scripts.infrastructure."
OWNER_PARSERS: dict[str, Callable[[], argparse.ArgumentParser]] = {"aws_tasks": aws_tasks.build_parser, "host_session": host_session.build_parser}
AFTER = "2026-01-31T23:59:59Z"
TOPIC_KEY = '--query "Attributes.KmsMasterKeyId" --output text'
# The live reads that end each step of the guide, in the order of the text. A step without its read would call a change done that nobody saw.
LIVE_READS = {
    ("CloudWatch Logs", 3): (
        "confirm every project log group reports the recorded key ARN with `aws logs describe-log-groups --log-group-name-prefix <project>_",
        '--query "logGroups[].[logGroupName,kmsKeyId]"',
    ),
    ("CloudWatch Logs", 4): ("Wait up to five minutes and confirm `kmsKeyId` is absent in `aws logs describe-log-groups`", "If the rollback is interrupted"),
    ("Amazon SNS alerts", 2): ("interrupted before finishing, check `aws sns get-topic-attributes", TOPIC_KEY, "rerun step 1 and step 2"),
    ("Amazon SNS alerts", 3): (
        "confirm `KmsMasterKeyId` equals the recorded key ARN with `aws sns get-topic-attributes",
        TOPIC_KEY,
        "email subscription remains active with `aws sns list-subscriptions-by-topic",
        "`aws sns publish",
        "confirm it arrives in the subscribed inbox",
    ),
    ("Amazon SNS alerts", 4): ("Confirm `KmsMasterKeyId` is absent in `aws sns get-topic-attributes`", "If the rollback is interrupted"),
    ("Budget alerts", 2): (
        "Confirm `aws sns get-topic-attributes",
        TOPIC_KEY,
        "prints the recorded key ARN",
        "`aws sns list-subscriptions-by-topic",
        "shows the email subscription unchanged",
        "interrupted before completion, check `KmsMasterKeyId` and rerun step 1 and step 2",
    ),
    ("Budget alerts", 3): ("until that real AWS Budgets email arrives in the subscribed inbox",),
    ("Budget alerts", 4): ("Confirm `KmsMasterKeyId` is empty in `aws sns get-topic-attributes`", "until `KmsMasterKeyId` is cleared"),
}
LIVE_CHECK_ITEMS = ["`task_execution`", "Services", "`job_execution`", "`airflow_launch_task` read"]
OFFLINE_PROVIDER = f"""provider "aws" {{
  profile                     = null
  allowed_account_ids         = null
  region                      = "{REGION}"
  access_key                  = "synthetic"
  secret_key                  = "synthetic"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  skip_region_validation      = true
}}
"""


def plugin_directory_for(stack_source: Path) -> Path | None:
    """Return a local provider directory when present in the checkout, else None so clean exports fall back to -lockfile=readonly."""
    for candidate in (stack_source / ".terraform" / "providers", REPO_ROOT / "infra" / ".terraform" / "providers"):
        if candidate.is_dir():
            return candidate
    return None


def init_arguments(destination: Path, plugin_directory: Path | None) -> list[str]:
    """Build terraform init arguments following scripts/infrastructure/run_serving_release_real_e2e.py."""
    arguments = ["init", "-backend=false", "-input=false", "-no-color"]
    if plugin_directory is not None:
        arguments.append(f"-plugin-dir={plugin_directory}")
    elif (destination / ".terraform.lock.hcl").is_file():
        arguments.append("-lockfile=readonly")
    return arguments


def run_terraform(arguments: list[str], cwd: Path, extra_environment: Mapping[str, str] | None = None) -> tuple[int, str]:
    kept = {name: os.environ[name] for name in ("PATH", "HOME", "TMPDIR", "TF_PLUGIN_CACHE_DIR", "TF_CLI_CONFIG_FILE") if name in os.environ}
    environment = {
        **kept,
        "TF_IN_AUTOMATION": "1",
        "TF_INPUT": "0",
        "AWS_CONFIG_FILE": "/dev/null",
        "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
        "AWS_EC2_METADATA_DISABLED": "true",
        **(extra_environment or {}),
    }
    result = run_command("terraform", arguments, cwd=cwd, env=environment, timeout=180)
    return result.returncode, result.stdout + result.stderr


def prepare_platform_stack(
    work: Path,
    extra_vars: Mapping[str, Any] | None = None,
    *,
    plugin_directory: Path | None = None,
    use_detected_plugins: bool = True,
    extra_environment: Mapping[str, str] | None = None,
) -> Path:
    stack = work / "infra" / "platform"
    shutil.copytree(PLATFORM_STACK, stack, ignore=shutil.ignore_patterns(".terraform", "backend.tf", "tests", "*.tfstate*", "*.tfplan", "*.auto.tfvars.json"))
    services_dir = work / "infra" / "services"
    services_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(REPO_ROOT / "infra" / "services" / "images.json", services_dir / "images.json")
    (stack / "provider_override.tf").write_text(OFFLINE_PROVIDER, encoding="utf-8")
    values: dict[str, Any] = {
        "aws_profile": PROFILE,
        "aws_region": REGION,
        "environment": ENVIRONMENT,
        "expected_account_id": ACCOUNT,
        "project_name": PROJECT,
        **(extra_vars or {}),
    }
    (stack / "inputs.auto.tfvars.json").write_text(json.dumps(values, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    resolved_plugins = plugin_directory_for(PLATFORM_STACK) if use_detected_plugins else plugin_directory
    code, text = run_terraform(init_arguments(stack, resolved_plugins), stack, extra_environment=extra_environment)
    check(code == 0, f"platform terraform init failed:\n{text[-1200:]}")
    return stack


def prepare_iam_stack(work: Path, extra_vars: Mapping[str, Any] | None = None) -> Path:
    stack = work / "infra" / "iam"
    shutil.copytree(IAM_STACK, stack, ignore=shutil.ignore_patterns(".terraform", "backend.tf", "tests", "*.tfstate*", "*.tfplan", "*.auto.tfvars.json"))
    shutil.copy2(REPO_ROOT / "infra" / "kms_key_roles.json", work / "infra" / "kms_key_roles.json")
    for folder in ("config", "data_contracts"):
        (work / folder).symlink_to(REPO_ROOT / folder, target_is_directory=True)
    (stack / "provider_override.tf").write_text(OFFLINE_PROVIDER, encoding="utf-8")
    values: dict[str, Any] = {
        "aws_profile": PROFILE,
        "environment": ENVIRONMENT,
        "admin_profile": "example_admin",
        "aws_region": REGION,
        "expected_account_id": ACCOUNT,
        "data_bucket_name": "example-project-ci-bucket",
        "project_name": PROJECT,
        "owner_ip_cidrs": ["192.0.2.10/32"],
        "host_ingress_ports": [8443],
        "data_bucket_kms_key_arn": KEY,
        "github_oidc_subject_prefix": "repo:example-owner@111/example-repository@222",
        **(extra_vars or {}),
    }
    (stack / "inputs.auto.tfvars.json").write_text(json.dumps(values, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    code, text = run_terraform(init_arguments(stack, plugin_directory_for(IAM_STACK)), stack)
    check(code == 0, f"iam terraform init failed:\n{text[-1200:]}")
    return stack


def prepare_alerts_stack(work: Path, alerts_topic_arn: str, alert_email: str = "owner@example.org") -> Path:
    stack = work / "infra" / "alerts"
    shutil.copytree(ALERTS_STACK, stack, ignore=shutil.ignore_patterns(".terraform", "backend.tf", "tests", "*.tfstate*", "*.tfplan", "*.auto.tfvars.json"))
    (stack / "provider_override.tf").write_text(OFFLINE_PROVIDER, encoding="utf-8")
    values = {
        "aws_profile": PROFILE,
        "environment": ENVIRONMENT,
        "project_name": PROJECT,
        "aws_region": REGION,
        "expected_account_id": ACCOUNT,
        "alerts_topic_arn": alerts_topic_arn,
        "alert_email": alert_email,
        "run_alert_email": True,
    }
    (stack / "inputs.auto.tfvars.json").write_text(json.dumps(values, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    code, text = run_terraform(init_arguments(stack, plugin_directory_for(ALERTS_STACK)), stack)
    check(code == 0, f"alerts terraform init failed:\n{text[-1200:]}")
    return stack


def plan_stack(
    stack: Path,
    state_path: Path,
    targets: list[str] | None = None,
    extra_vars: Mapping[str, Any] | None = None,
    *,
    extra_environment: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    if extra_vars is not None:
        current = json.loads((stack / "inputs.auto.tfvars.json").read_text(encoding="utf-8"))
        current.update(extra_vars)
        (stack / "inputs.auto.tfvars.json").write_text(json.dumps(current, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    arguments = ["plan", "-refresh=false", "-input=false", "-no-color", f"-state={state_path}", "-out=plan.bin"]
    for target in targets or []:
        arguments.append(f"-target={target}")
    code, text = run_terraform(arguments, stack, extra_environment=extra_environment)
    check(code == 0, f"terraform plan failed:\n{text[-1200:]}")
    show_code, shown = run_terraform(["show", "-json", "plan.bin"], stack, extra_environment=extra_environment)
    check(show_code == 0, f"terraform show failed:\n{shown[-1200:]}")
    return json.loads(shown)


def changes_by_address(plan: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {item["address"]: item["change"] for item in plan.get("resource_changes", [])}


def platform_monitoring_state(*, logs_key: str = "", alerts_key: str = "") -> dict[str, Any]:
    default_tags = {"Environment": ENVIRONMENT, "Project": PROJECT}
    log_instances = []
    for name in LOG_GROUPS:
        group_name = f"{PROJECT}_{name}_{ENVIRONMENT}"
        log_instances.append(
            {
                "index_key": name,
                "schema_version": 0,
                "attributes": {
                    "arn": f"arn:aws:logs:{REGION}:{ACCOUNT}:log-group:{group_name}",
                    "deletion_protection_enabled": False,
                    "id": group_name,
                    "kms_key_id": logs_key,
                    "log_group_class": "STANDARD",
                    "name": group_name,
                    "region": REGION,
                    "retention_in_days": 7,
                    "skip_destroy": False,
                    "tags": None,
                    "tags_all": default_tags,
                },
            }
        )
    alerts_topic_instance = {
        "schema_version": 0,
        "attributes": {
            "application_failure_feedback_role_arn": "",
            "application_success_feedback_role_arn": "",
            "application_success_feedback_sample_rate": 0,
            "archive_policy": "",
            "arn": ALERTS_TOPIC_ARN,
            "beginning_archive_time": "",
            "content_based_deduplication": False,
            "delivery_policy": "",
            "display_name": "",
            "fifo_throughput_scope": "",
            "fifo_topic": False,
            "firehose_failure_feedback_role_arn": "",
            "firehose_success_feedback_role_arn": "",
            "firehose_success_feedback_sample_rate": 0,
            "http_failure_feedback_role_arn": "",
            "http_success_feedback_role_arn": "",
            "http_success_feedback_sample_rate": 0,
            "id": ALERTS_TOPIC_ARN,
            "kms_master_key_id": alerts_key,
            "lambda_failure_feedback_role_arn": "",
            "lambda_success_feedback_role_arn": "",
            "lambda_success_feedback_sample_rate": 0,
            "name": f"{PROJECT}_alerts_{ENVIRONMENT}",
            "owner": ACCOUNT,
            "policy": "",
            "region": REGION,
            "signature_version": 0,
            "sqs_failure_feedback_role_arn": "",
            "sqs_success_feedback_role_arn": "",
            "sqs_success_feedback_sample_rate": 0,
            "tags": None,
            "tags_all": default_tags,
            "tracing_config": "",
        },
    }
    return {
        "version": 4,
        "terraform_version": "1.16.4",
        "serial": 1,
        "lineage": "00000000-0000-0000-0000-000000000011",
        "outputs": {},
        "resources": [
            {"mode": "managed", "type": "aws_cloudwatch_log_group", "name": "platform", "provider": PROVIDER_ID, "instances": log_instances},
            {"mode": "managed", "type": "aws_sns_topic", "name": "alerts", "provider": PROVIDER_ID, "instances": [alerts_topic_instance]},
        ],
    }


def iam_budget_state(*, budget_key: str = "") -> dict[str, Any]:
    default_tags = {"Environment": ENVIRONMENT, "Project": PROJECT}
    policy_document = json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Sid": "BudgetAlerts",
                    "Effect": "Allow",
                    "Principal": {"Service": "budgets.amazonaws.com"},
                    "Action": "SNS:Publish",
                    "Resource": BUDGET_TOPIC_ARN,
                    "Condition": {
                        "StringEquals": {"aws:SourceAccount": ACCOUNT},
                        "ArnLike": {"aws:SourceArn": f"arn:aws:budgets::{ACCOUNT}:*"},
                    },
                }
            ],
        },
        separators=(",", ":"),
    )
    return {
        "version": 4,
        "terraform_version": "1.16.4",
        "serial": 1,
        "lineage": "00000000-0000-0000-0000-000000000012",
        "outputs": {},
        "resources": [
            {
                "mode": "managed",
                "type": "aws_sns_topic",
                "name": "budget_alerts",
                "provider": PROVIDER_ID,
                "instances": [
                    {
                        "schema_version": 0,
                        "attributes": {
                            "application_failure_feedback_role_arn": "",
                            "application_success_feedback_role_arn": "",
                            "application_success_feedback_sample_rate": 0,
                            "archive_policy": "",
                            "arn": BUDGET_TOPIC_ARN,
                            "beginning_archive_time": "",
                            "content_based_deduplication": False,
                            "delivery_policy": "",
                            "display_name": "",
                            "fifo_throughput_scope": "",
                            "fifo_topic": False,
                            "firehose_failure_feedback_role_arn": "",
                            "firehose_success_feedback_role_arn": "",
                            "firehose_success_feedback_sample_rate": 0,
                            "http_failure_feedback_role_arn": "",
                            "http_success_feedback_role_arn": "",
                            "http_success_feedback_sample_rate": 0,
                            "id": BUDGET_TOPIC_ARN,
                            "kms_master_key_id": budget_key,
                            "lambda_failure_feedback_role_arn": "",
                            "lambda_success_feedback_role_arn": "",
                            "lambda_success_feedback_sample_rate": 0,
                            "name": f"{PROJECT}_budget_alerts_{ENVIRONMENT}",
                            "owner": ACCOUNT,
                            "policy": "",
                            "region": REGION,
                            "signature_version": 0,
                            "sqs_failure_feedback_role_arn": "",
                            "sqs_success_feedback_role_arn": "",
                            "sqs_success_feedback_sample_rate": 0,
                            "tags": None,
                            "tags_all": default_tags,
                            "tracing_config": "",
                        },
                    }
                ],
            },
            {
                "mode": "managed",
                "type": "aws_sns_topic_policy",
                "name": "budget_alerts",
                "provider": PROVIDER_ID,
                "instances": [
                    {
                        "schema_version": 0,
                        "attributes": {
                            "arn": BUDGET_TOPIC_ARN,
                            "id": BUDGET_TOPIC_ARN,
                            "owner": ACCOUNT,
                            "policy": policy_document,
                            "region": REGION,
                        },
                    }
                ],
            },
            {
                "mode": "managed",
                "type": "aws_budgets_budget",
                "name": "platform",
                "provider": PROVIDER_ID,
                "instances": [
                    {
                        "schema_version": 0,
                        "attributes": {
                            "account_id": ACCOUNT,
                            "arn": f"arn:aws:budgets::{ACCOUNT}:budget/{PROJECT}_platform_{ENVIRONMENT}",
                            "auto_adjust_data": [],
                            "billing_view_arn": "",
                            "budget_type": "COST",
                            "cost_filter": [
                                {"name": "Service", "values": BUDGET_SERVICES},
                                {"name": "TagKeyValue", "values": [f"user:Project${PROJECT}"]},
                            ],
                            "cost_types": [],
                            "filter_expression": [],
                            "id": f"{ACCOUNT}:{PROJECT}_platform_{ENVIRONMENT}",
                            "limit_amount": "150.00",
                            "limit_unit": "USD",
                            "metrics": [],
                            "name": f"{PROJECT}_platform_{ENVIRONMENT}",
                            "notification": [
                                {
                                    "comparison_operator": "GREATER_THAN",
                                    "notification_type": "ACTUAL",
                                    "subscriber_email_addresses": [],
                                    "subscriber_sns_topic_arns": [BUDGET_TOPIC_ARN],
                                    "threshold": 50,
                                    "threshold_type": "PERCENTAGE",
                                },
                                {
                                    "comparison_operator": "GREATER_THAN",
                                    "notification_type": "ACTUAL",
                                    "subscriber_email_addresses": [],
                                    "subscriber_sns_topic_arns": [BUDGET_TOPIC_ARN],
                                    "threshold": 80,
                                    "threshold_type": "PERCENTAGE",
                                },
                            ],
                            "planned_limit": [],
                            "tags": None,
                            "tags_all": default_tags,
                            "time_period_end": "2087-06-15_00:00",
                            "time_period_start": "2026-01-01_00:00",
                            "time_unit": "QUARTERLY",
                        },
                    }
                ],
            },
        ],
    }


def alerts_subscriptions_state(alerts_topic_arn: str, budget_topic_arn: str, alert_email: str = "owner@example.org") -> dict[str, Any]:
    instances = []
    for key, topic_arn, sub_id in (
        ("alerts", alerts_topic_arn, "11111111-1111-1111-1111-111111111111"),
        ("budget", budget_topic_arn, "22222222-2222-2222-2222-222222222222"),
    ):
        sub_arn = f"{topic_arn}:{sub_id}"
        instances.append(
            {
                "index_key": key,
                "schema_version": 0,
                "sensitive_attributes": [[{"type": "get_attr", "value": "endpoint"}]],
                "attributes": {
                    "arn": sub_arn,
                    "confirmation_timeout_in_minutes": 1,
                    "confirmation_was_authenticated": False,
                    "delivery_policy": "",
                    "endpoint": alert_email,
                    "endpoint_auto_confirms": False,
                    "filter_policy": "",
                    "filter_policy_scope": "",
                    "id": sub_arn,
                    "owner_id": ACCOUNT,
                    "pending_confirmation": False,
                    "protocol": "email",
                    "raw_message_delivery": False,
                    "redrive_policy": "",
                    "region": REGION,
                    "replay_policy": "",
                    "subscription_role_arn": "",
                    "topic_arn": topic_arn,
                },
            }
        )
    return {
        "version": 4,
        "terraform_version": "1.16.4",
        "serial": 1,
        "lineage": "00000000-0000-0000-0000-000000000013",
        "outputs": {},
        "resources": [
            {"mode": "managed", "type": "aws_sns_topic_subscription", "name": "email", "provider": PROVIDER_ID, "instances": instances},
        ],
    }


def test_real_plan_log_groups_update_in_place_and_roll_back_in_place(tmp_path: Path) -> None:
    stack = prepare_platform_stack(tmp_path)
    targets = ["aws_cloudwatch_log_group.platform", "aws_sns_topic.alerts"]
    unkeyed_state = tmp_path / "unkeyed.tfstate"
    unkeyed_state.write_text(json.dumps(platform_monitoring_state()), encoding="utf-8")

    # 1. Switch off equals today's plan (no-op for every log group and alerts topic).
    off_changes = changes_by_address(plan_stack(stack, unkeyed_state, targets, {"data_key_services": [], "data_key_arn": KEY}))
    for name in LOG_GROUPS:
        address = f'aws_cloudwatch_log_group.platform["{name}"]'
        check(off_changes[address]["actions"] == ["no-op"], f"{address} must be no-op with logs off, got {off_changes[address]['actions']}")
    check(off_changes["aws_sns_topic.alerts"]["actions"] == ["no-op"], "alerts topic must be no-op with alerts off")

    # 2. Turning logs on updates all eight log groups in place (never replaced) and leaves alerts untouched.
    on_changes = changes_by_address(plan_stack(stack, unkeyed_state, targets, {"data_key_services": ["logs"], "data_key_arn": KEY}))
    for name in LOG_GROUPS:
        address = f'aws_cloudwatch_log_group.platform["{name}"]'
        change = on_changes[address]
        check(change["actions"] == ["update"], f"{address} must update in place when logs turns on, got {change['actions']}")
        check(not change.get("replace_paths"), f"{address} must not carry replace_paths: {change.get('replace_paths')}")
        check(change["after"]["kms_key_id"] == KEY, f"{address} must set kms_key_id to recorded key")
        check(change["after"]["retention_in_days"] == 7, f"{address} must keep 7-day retention")
        check(change["after"]["tags_all"] == change["before"]["tags_all"], f"{address} must keep tags")
    check(on_changes["aws_sns_topic.alerts"]["actions"] == ["no-op"], "turning logs on must leave aws_sns_topic.alerts untouched")

    # 3. Repeat plan on keyed state is idempotent (no-op).
    keyed_state = tmp_path / "keyed.tfstate"
    keyed_state.write_text(json.dumps(platform_monitoring_state(logs_key=KEY)), encoding="utf-8")
    repeat_changes = changes_by_address(plan_stack(stack, keyed_state, targets, {"data_key_services": ["logs"], "data_key_arn": KEY}))
    for name in LOG_GROUPS:
        address = f'aws_cloudwatch_log_group.platform["{name}"]'
        check(repeat_changes[address]["actions"] == ["no-op"], f"{address} must be no-op on repeat plan")

    # 4. Rollback (removing logs) disassociates KMS key in place without replacing any log group.
    rollback_changes = changes_by_address(plan_stack(stack, keyed_state, targets, {"data_key_services": [], "data_key_arn": None}))
    for name in LOG_GROUPS:
        address = f'aws_cloudwatch_log_group.platform["{name}"]'
        change = rollback_changes[address]
        check(change["actions"] == ["update"], f"{address} must roll back in place, got {change['actions']}")
        check(not change.get("replace_paths"), f"{address} rollback must not replace")
        check(change["after"]["kms_key_id"] is None, f"{address} rollback must clear kms_key_id")


def test_real_plan_alerts_topic_updates_in_place_and_rolls_back_in_place(tmp_path: Path) -> None:
    stack = prepare_platform_stack(tmp_path)
    targets = ["aws_cloudwatch_log_group.platform", "aws_sns_topic.alerts"]
    unkeyed_state = tmp_path / "unkeyed.tfstate"
    unkeyed_state.write_text(json.dumps(platform_monitoring_state()), encoding="utf-8")

    # 1. Turning alerts on updates aws_sns_topic.alerts in place and leaves log groups untouched.
    on_changes = changes_by_address(plan_stack(stack, unkeyed_state, targets, {"data_key_services": ["alerts"], "data_key_arn": OTHER_KEY}))
    topic = on_changes["aws_sns_topic.alerts"]
    check(topic["actions"] == ["update"], f"aws_sns_topic.alerts must update in place, got {topic['actions']}")
    check(not topic.get("replace_paths"), f"aws_sns_topic.alerts must not replace: {topic.get('replace_paths')}")
    check(topic["after"]["kms_master_key_id"] == OTHER_KEY, "aws_sns_topic.alerts must follow supplied data_key_arn")
    check(topic["after"]["arn"] == ALERTS_TOPIC_ARN, "aws_sns_topic.alerts ARN must stay unchanged")
    for name in LOG_GROUPS:
        address = f'aws_cloudwatch_log_group.platform["{name}"]'
        check(on_changes[address]["actions"] == ["no-op"], f"turning alerts on must leave {address} untouched")

    # 2. Repeat plan on keyed state is no-op; rollback updates in place back to null.
    keyed_state = tmp_path / "keyed.tfstate"
    keyed_state.write_text(json.dumps(platform_monitoring_state(alerts_key=OTHER_KEY)), encoding="utf-8")
    repeat_changes = changes_by_address(plan_stack(stack, keyed_state, targets, {"data_key_services": ["alerts"], "data_key_arn": OTHER_KEY}))
    check(repeat_changes["aws_sns_topic.alerts"]["actions"] == ["no-op"], "repeat alerts plan must be no-op")

    rollback_changes = changes_by_address(plan_stack(stack, keyed_state, targets, {"data_key_services": [], "data_key_arn": None}))
    rollback_topic = rollback_changes["aws_sns_topic.alerts"]
    check(rollback_topic["actions"] == ["update"], f"alerts rollback must update in place, got {rollback_topic['actions']}")
    check(not rollback_topic.get("replace_paths"), "alerts rollback must not replace")
    check(rollback_topic["after"]["kms_master_key_id"] is None, "alerts rollback must clear kms_master_key_id")


def test_real_plan_budget_topic_updates_in_place_and_rolls_back_in_place(tmp_path: Path) -> None:
    stack = prepare_iam_stack(tmp_path)
    targets = ["aws_sns_topic.budget_alerts", "aws_sns_topic_policy.budget_alerts", "aws_budgets_budget.platform"]
    unkeyed_state = tmp_path / "budget_unkeyed.tfstate"
    unkeyed_state.write_text(json.dumps(iam_budget_state()), encoding="utf-8")

    # 1. Switch off and host_root alone keep budget resources no-op.
    for services in ([], ["host_root"]):
        off_changes = changes_by_address(plan_stack(stack, unkeyed_state, targets, {"data_key_services": services}))
        for address in targets:
            check(off_changes[address]["actions"] == ["no-op"], f"{address} must be no-op for services={services}, got {off_changes[address]['actions']}")

    # 2. Turning budget_alerts on updates aws_sns_topic.budget_alerts in place and leaves policy and budget unchanged.
    on_changes = changes_by_address(plan_stack(stack, unkeyed_state, targets, {"data_key_services": ["budget_alerts"], "data_bucket_kms_key_arn": KEY}))
    topic = on_changes["aws_sns_topic.budget_alerts"]
    check(topic["actions"] == ["update"], f"aws_sns_topic.budget_alerts must update in place, got {topic['actions']}")
    check(not topic.get("replace_paths"), f"aws_sns_topic.budget_alerts must not replace: {topic.get('replace_paths')}")
    check(topic["after"]["kms_master_key_id"] == KEY, "aws_sns_topic.budget_alerts must name recorded key")
    check(topic["after"]["arn"] == BUDGET_TOPIC_ARN, "aws_sns_topic.budget_alerts ARN must stay unchanged")
    check(on_changes["aws_sns_topic_policy.budget_alerts"]["actions"] == ["no-op"], "budget topic policy must stay no-op")
    check(on_changes["aws_budgets_budget.platform"]["actions"] == ["no-op"], "cost budget must stay no-op")

    # 3. Repeat plan is no-op; rollback updates in place back to null.
    keyed_state = tmp_path / "budget_keyed.tfstate"
    keyed_state.write_text(json.dumps(iam_budget_state(budget_key=KEY)), encoding="utf-8")
    repeat_changes = changes_by_address(plan_stack(stack, keyed_state, targets, {"data_key_services": ["budget_alerts"], "data_bucket_kms_key_arn": KEY}))
    check(repeat_changes["aws_sns_topic.budget_alerts"]["actions"] == ["no-op"], "repeat budget_alerts plan must be no-op")

    rollback_changes = changes_by_address(plan_stack(stack, keyed_state, targets, {"data_key_services": []}))
    rollback_topic = rollback_changes["aws_sns_topic.budget_alerts"]
    check(rollback_topic["actions"] == ["update"], f"budget_alerts rollback must update in place, got {rollback_topic['actions']}")
    check(not rollback_topic.get("replace_paths"), "budget_alerts rollback must not replace")
    check(rollback_topic["after"]["kms_master_key_id"] is None, "budget_alerts rollback must clear kms_master_key_id")
    check(rollback_changes["aws_sns_topic_policy.budget_alerts"]["actions"] == ["no-op"], "budget policy stays no-op on rollback")
    check(rollback_changes["aws_budgets_budget.platform"]["actions"] == ["no-op"], "budget stays no-op on rollback")


# Each parameter list of the role table with a role that it loses, and the fault that the IAM plan then names. Without the role in the key policy its task
# could not read its secrets once they are on the data key. The host family's roles and the launch role reach no secret parameter, so the lists never name them.
PARAMETER_ROLE_FAULTS = {
    "parameter_reader_role": "serving_execution",
    "parameter_writer_role": "openmetadata_host_task",
}


def test_the_iam_plan_fails_for_a_parameter_role_that_the_role_table_misses(tmp_path: Path) -> None:
    prepared = {
        "model_api_prepared": True,
        "model_api_registry_key": "lakehouse/feast/registry.pb",
        "model_api_manifest_prefix": "serving/deployments",
        "openmetadata_persistent_prepared": True,
        "airflow_launch_prepared": True,
    }
    stack = prepare_iam_stack(tmp_path, prepared)
    source = (IAM_STACK / "tests" / "data_key.tftest.hcl").read_text(encoding="utf-8")
    table = json.loads((REPO_ROOT / "infra" / "kms_key_roles.json").read_text(encoding="utf-8"))
    wanted = sorted(f"{PROJECT}_{role}_{ENVIRONMENT}: missing from {kind}" for kind, role in PARAMETER_ROLE_FAULTS.items())
    (stack / "tests").mkdir()

    def gaps_run(gaps: list[str], failures: str) -> tuple[int, str]:
        run = f'\nrun "gaps" {{\n  command = plan\n{failures}\n  assert {{\n    condition     = toset(local.data_key_gaps) == toset({json.dumps(gaps)})\n'
        run += '    error_message = "gaps: ${jsonencode(local.data_key_gaps)}"\n  }\n}\n'
        (stack / "tests" / "gaps.tftest.hcl").write_text(source[: source.index("\nvariables {")] + run, encoding="utf-8")
        return run_terraform(["test", "-no-color", "-var-file=inputs.auto.tfvars.json"], stack)

    code, text = gaps_run([], "")
    check(code == 0, f"the plan passes with the committed role table:\n{text[-1500:]}")
    for kind, role in PARAMETER_ROLE_FAULTS.items():
        table[kind].remove(role)
    (tmp_path / "infra" / "kms_key_roles.json").write_text(json.dumps(table), encoding="utf-8")
    code, text = gaps_run(wanted, "  expect_failures = [output.data_key_gaps]\n")
    check(code == 0, f"the plan fails and names each role that a list misses and no other:\n{text[-1500:]}")


def test_real_plan_alerts_subscriptions_stay_no_op_when_topics_keyed_in_place(tmp_path: Path) -> None:
    platform_stack = prepare_platform_stack(tmp_path / "platform_work")
    platform_state = tmp_path / "platform.tfstate"
    platform_state.write_text(json.dumps(platform_monitoring_state()), encoding="utf-8")
    platform_changes = changes_by_address(
        plan_stack(platform_stack, platform_state, ["aws_sns_topic.alerts"], {"data_key_services": ["alerts"], "data_key_arn": KEY})
    )
    alerts_topic = platform_changes["aws_sns_topic.alerts"]
    check(alerts_topic["actions"] == ["update"] and alerts_topic["after"]["kms_master_key_id"] == KEY, "alerts topic must update with KMS key in place")

    iam_stack = prepare_iam_stack(tmp_path / "iam_work")
    iam_state = tmp_path / "iam.tfstate"
    iam_state.write_text(json.dumps(iam_budget_state()), encoding="utf-8")
    iam_changes = changes_by_address(
        plan_stack(iam_stack, iam_state, ["aws_sns_topic.budget_alerts"], {"data_key_services": ["budget_alerts"], "data_bucket_kms_key_arn": KEY})
    )
    budget_topic = iam_changes["aws_sns_topic.budget_alerts"]
    check(budget_topic["actions"] == ["update"] and budget_topic["after"]["kms_master_key_id"] == KEY, "budget topic must update with KMS key in place")

    alerts_stack = prepare_alerts_stack(tmp_path / "alerts_work", alerts_topic_arn=alerts_topic["after"]["arn"])
    alerts_state = tmp_path / "alerts.tfstate"
    alerts_state.write_text(json.dumps(alerts_subscriptions_state(alerts_topic["after"]["arn"], budget_topic["after"]["arn"])), encoding="utf-8")
    alerts_changes = changes_by_address(plan_stack(alerts_stack, alerts_state))
    for key in ("alerts", "budget"):
        address = f'aws_sns_topic_subscription.email["{key}"]'
        change = alerts_changes[address]
        check(change["actions"] == ["no-op"], f"{address} must stay no-op when its topic is keyed in place, got {change['actions']}")
        check(not change.get("replace_paths"), f"{address} must not carry replace_paths")


def test_clean_export_uses_lockfile_without_checkout_providers_and_plans_in_place(tmp_path: Path) -> None:
    # Verify init_arguments follows run_serving_release_real_e2e.py when no checkout-local provider directory exists.
    fake_stack = tmp_path / "fake_stack"
    fake_stack.mkdir()
    (fake_stack / ".terraform.lock.hcl").write_text("# lock\n", encoding="utf-8")
    check(
        init_arguments(fake_stack, None) == ["init", "-backend=false", "-input=false", "-no-color", "-lockfile=readonly"],
        "clean export init must pass -lockfile=readonly without a checkout-local -plugin-dir",
    )

    # Exercise a real clean-export init (plugin_directory=None) using a temporary filesystem_mirror CLI config.
    local_providers = plugin_directory_for(PLATFORM_STACK)
    cli_env: dict[str, str] = {}
    if local_providers is not None:
        cli_config = tmp_path / "clean_export.tfrc"
        cli_config.write_text(
            f'provider_installation {{\n  filesystem_mirror {{\n    path    = "{local_providers}"\n    include = ["registry.terraform.io/*/*"]\n  }}\n}}\n',
            encoding="utf-8",
        )
        cli_env["TF_CLI_CONFIG_FILE"] = str(cli_config)

    stack = prepare_platform_stack(tmp_path / "clean_work", plugin_directory=None, use_detected_plugins=False, extra_environment=cli_env)
    state = tmp_path / "clean.tfstate"
    state.write_text(json.dumps(platform_monitoring_state()), encoding="utf-8")
    changes = changes_by_address(
        plan_stack(
            stack,
            state,
            ["aws_cloudwatch_log_group.platform", "aws_sns_topic.alerts"],
            {"data_key_services": ["logs", "alerts"], "data_key_arn": KEY},
            extra_environment=cli_env,
        )
    )
    check(changes["aws_sns_topic.alerts"]["actions"] == ["update"] and changes["aws_sns_topic.alerts"]["after"]["kms_master_key_id"] == KEY, "alerts updates")
    for name in LOG_GROUPS:
        address = f'aws_cloudwatch_log_group.platform["{name}"]'
        check(changes[address]["actions"] == ["update"] and changes[address]["after"]["kms_key_id"] == KEY, f"{address} updates")


def guide_section(heading: str) -> str:
    text = GUIDE_PATH.read_text(encoding="utf-8")
    marker = f"### {heading}\n"
    start = text.index(marker) + len(marker)
    rest = text[start:]
    match = re.search(r"^##+ ", rest, flags=re.MULTILINE)
    return rest if match is None else rest[: match.start()]


def cloudwatch_logs_steps() -> tuple[str, str, str]:
    section = guide_section("CloudWatch Logs")
    step_3_start = section.index("3. **Wait five minutes")
    step_4_start = section.index("4. **Rollback")
    return section, section[step_3_start:step_4_start], section[step_4_start:]


def code_spans(text: str) -> list[str]:
    return re.findall(r"`([^`]+)`", text)


def key_section_spans(heading: str) -> list[str]:
    """The code spans of a guide section, which holds plain one-backtick spans only, so no command can hide in another form."""
    section = guide_section(heading)
    check("``" not in section and section.count("`") % 2 == 0, f"{heading} must hold plain one-backtick code spans only")
    return code_spans(section)


def owner_module_words(command: str) -> tuple[str, list[str]] | None:
    """The module and the arguments of an aws_tasks or host_session command with its placeholders filled, or None for any other code span."""
    if ("aws_tasks" not in command and "host_session" not in command) or re.fullmatch(r"\S+\.py|aws_tasks|host_session", command):
        return None
    for placeholder, value in (("<after>", AFTER), ("<run ID>", "silver_0123abcd"), ("<job>", "silver")):
        command = command.replace(placeholder, value)
    words = shlex.split(command.removeprefix(MODULE_START))
    check(words[0] in OWNER_PARSERS, f"guide command must start with {MODULE_START}<module> or name the module first: {command}")
    return words[0], words[1:]


def parsed_owner_commands(heading: str) -> list[tuple[str, argparse.Namespace]]:
    """Every aws_tasks and host_session command of a section, parsed by the module's own parser."""
    parsed = []
    for command in key_section_spans(heading):
        found = owner_module_words(command)
        if found is None:
            continue
        module, words = found
        try:
            parsed.append((module, OWNER_PARSERS[module]().parse_args(words)))
        except SystemExit:
            raise AssertionError(f"{heading}: {module} refuses the guide command: {command}") from None
    return parsed


def test_guide_key_sections_hold_no_shell_logic() -> None:
    found = [
        f"{heading}: {mark} in {command}"
        for heading in KEY_SECTIONS
        for command in key_section_spans(heading)
        for mark in ("$", "|", ";", "&", "<<", " -c ")
        if mark in command
    ]
    check(not found, "guide commands must not compute, chain or judge anything in the owner's shell:\n" + "\n".join(found))


def test_guide_owner_commands_parse_with_the_parser_of_their_module() -> None:
    parsed = [item for heading in KEY_SECTIONS for item in parsed_owner_commands(heading)]
    catalog = [arguments.step for module, arguments in parsed if module == "host_session" and arguments.command == "catalog-setup"]
    check(catalog == ["check"], f"task_execution is proved by one read-only catalog-setup check, found {catalog}")
    checks = [arguments for module, arguments in parsed if module == "aws_tasks"]
    check(bool(checks) and all(arguments.command == "log-check" for arguments in checks), "the sections use log-check only")
    check(all(f"{arguments.after:%Y-%m-%dT%H:%M:%SZ}" == AFTER for arguments in checks), "every log-check takes the noted <after> time")
    unpaired = [arguments for arguments in checks if (arguments.run_id is None) != (arguments.job is None)]
    check(not unpaired, f"log-check refuses --job without --run-id and --run-id without --job after the parse: {unpaired}")
    jobs = [(arguments.run_id, arguments.job) for arguments in checks if arguments.service is None]
    check(jobs == [("silver_0123abcd", "silver")], f"one log-check names the run ID and the job together, found {jobs}")
    services = {arguments.service for arguments in checks if arguments.service is not None}
    wanted = {"model_api", "streamlit", *(set(LOG_GROUPS) - {"airflow", "jobs"})}
    check(
        services == wanted, f"one log-check for each serving service and each other service log group: missing {wanted - services}, extra {services - wanted}"
    )
    services_stack = (REPO_ROOT / "infra" / "services" / "main.tf").read_text(encoding="utf-8")
    unknown = [key for key in sorted(services) if re.search(rf"^ +{key} = {{$", services_stack, flags=re.MULTILINE) is None]
    check(not unknown, f"infra/services/main.tf must define every service key of the guide: {unknown}")


def test_guide_cloudwatch_logs_check_launches_no_job_and_forces_no_deployment() -> None:
    _, step_3, _ = cloudwatch_logs_steps()
    kinds = {" ".join(command.split()[:3]) for command in code_spans(step_3) if command.startswith("aws ")}
    check(kinds == {"aws logs describe-log-groups"}, f"the only AWS CLI command of step 3 reads the log groups, found {kinds}")
    modules = {(words[0], words[1][0]) for command in code_spans(step_3) if command.startswith(MODULE_START) and (words := owner_module_words(command))}
    check(modules == {("host_session", "catalog-setup"), ("aws_tasks", "log-check")}, f"step 3 runs the two read-only checks only, found {modules}")
    started = [command for command in code_spans(step_3) if re.match(r"(bash|sh|python3?|\.venv/)\b", command) and not command.startswith(MODULE_START)]
    check(not started, f"step 3 starts no other program: {started}")
    items = dict(re.findall(r"^   - \*\*([^\n]*?):\*\* ([^\n]+)$", step_3, flags=re.MULTILINE))
    check(list(items) == LIVE_CHECK_ITEMS, f"CloudWatch Logs step 3 must hold the items {LIVE_CHECK_ITEMS}, found {list(items)}")
    check("launches no job" in items["`job_execution`"] and "stays pending" in items["`job_execution`"], "the job item launches no job and stays pending")
    check("forces no deployment" in items["Services"], "the service item forces no deployment")
    check("pending" in items["`airflow_launch_task` read"], "the launch role's read stays pending")
    owner_steps = [command for command in code_spans(items["`airflow_launch_task` read"]) if command.startswith("aws ") or owner_module_words(command)]
    check(not owner_steps, f"the launch role's read has no owner step, found {owner_steps}")


def test_guide_platform_commands_change_only_the_service_of_their_section() -> None:
    for heading, service in (("CloudWatch Logs", "logs"), ("Amazon SNS alerts", "alerts")):
        section = guide_section(heading)
        rollback = section.index("4. **Rollback")
        for part, wanted in ((section[:rollback], sorted(["volumes", service])), (section[rollback:], ["volumes"])):
            commands = [shlex.split(command) for command in code_spans(part) if "scripts/infrastructure/terraform.sh" in command]
            actions = {action for words in commands for action in ("plan", "apply") if action in words}
            check(actions == {"plan", "apply"}, f"{heading} must give a plan and an apply command in each direction, found {actions}")
            for words in commands:
                check(words[:3] == ["bash", "scripts/infrastructure/terraform.sh", "--platform"], f"{heading} command must run the platform wrapper: {words}")
                options = list(itertools.pairwise(words))
                given = [value for option, value in options if option == "--data-key-service"]
                dropped = [value for option, value in options if option == "--drop-data-key-service"]
                selected = platform_selection(given, dropped, ["volumes", service])
                check(selected == wanted, f"{heading}: {' '.join(words)} leaves {selected} on the key, not {wanted}")
                if service in wanted:
                    check(platform_selection(given, dropped, ["volumes"]) == wanted, f"{heading}: {' '.join(words)} must select {service} the first time")


def test_guide_steps_end_with_their_live_reads() -> None:
    for (heading, number), reads in LIVE_READS.items():
        section = guide_section(heading)
        step = section[section.index(f"\n{number}. **") :].split(f"\n{number + 1}. **")[0]
        at = 0
        for read in reads:
            found = step.find(read, at)
            check(found >= 0, f"{heading} step {number} must hold, in this order: {read}")
            at = found + len(read)


def test_guide_rollbacks_name_the_refusal_of_a_finished_drop_as_their_end() -> None:
    for heading, service, live_read in (
        ("CloudWatch Logs", "logs", "confirm that `kmsKeyId` is absent for every log group"),
        ("Amazon SNS alerts", "alerts", "confirm that `KmsMasterKeyId` is absent"),
    ):
        section = guide_section(heading)
        ending = section[section.index("If the rollback is interrupted") :]
        check(platform_selection([], [service], [service, "volumes"]) == ["volumes"], "a drop that the state does not record yet can run again")
        refusal = ""
        try:
            platform_selection([], [service], ["volumes"])
        except ConfigurationError as error:
            refusal = str(error)
        quoted = [text for text in re.findall(r'"([^"]+)"', ending) if text in refusal]
        check(bool(quoted), f"{heading}: the guide must quote the refusal of a drop that the state already records: {refusal!r}")
        first, refused, read, finished, again = (
            ending.find(text) for text in ("run its plan command again", "refuses", live_read, "the rollback is finished", "apply the new plan")
        )
        check(-1 < first < refused < read < finished < again, f"{heading}: plan again, end at that refusal after the live read, otherwise apply the new plan")


def test_guide_cloudwatch_logs_rollback_keeps_the_key_for_events_written_under_it() -> None:
    _, _, step_4 = cloudwatch_logs_steps()
    lowered = step_4.lower()
    check(
        "key policy unchanged" in lowered and "disassociation" in lowered and "written while keyed" in lowered,
        "CloudWatch Logs rollback must keep the key usable for events written while keyed after disassociation and keep the key policy unchanged",
    )


def test_guide_sns_alerts_publish_check_uses_the_project_user_grant_and_forces_no_role() -> None:
    section = guide_section("Amazon SNS alerts")
    step_3 = section[section.index("3. **Verify live encryption") : section.index("4. **Rollback")]
    published = [command for command in code_spans(step_3) if "aws sns publish" in command]
    check(len(published) == 1, f"Amazon SNS alerts step 3 must include one project-profile aws sns publish check, found {len(published)}")
    check(
        "<project>_alerts_<environment>" in published[0] and "--profile <project_profile>" in published[0],
        f"the publish check is the project's: {published[0]}",
    )
    statements = json.loads((REPO_ROOT / "infra" / "kms_key_policy.json").read_text(encoding="utf-8"))
    grants = [item["sid"] for item in statements if "project_user" in item["principal"] and item["condition"] == "through_sns_in_the_account"]
    check(len(grants) == 1 and f"`{grants[0]}`" in step_3, f"Amazon SNS alerts step 3 must name the project user's grant {grants}")
    last = step_3.strip().rsplit(". ", 2)[-2:]
    roles = json.loads((REPO_ROOT / "infra" / "kms_key_roles.json").read_text(encoding="utf-8"))["alert_publisher_role"]
    check(all(f"`{role}`" in last[0] for role in roles) and "stays pending" in last[0], f"delivery from each publisher role stays pending: {last[0]}")
    check(last[1] == "No step forces one.", f"no step forces a publisher role's alert: {last[1]}")


def test_guide_budget_alerts_removes_temporary_threshold_test_and_keeps_actual_spend_proof() -> None:
    section = guide_section("Budget alerts")
    step_3_start = section.index("3. **Prove AWS Budgets delivery live:**")
    step_4_start = section.index("4. **Rollback")
    step_3 = section[step_3_start:step_4_start]
    section_lower = section.lower()

    for forbidden in ("temporary threshold", "temporary budget", "test budget", "bounded test", "removing the temporary"):
        check(forbidden not in section_lower, f"Budget alerts section must not include removed temporary threshold test phrase: {forbidden}")
    check(
        "actual-spend notification" in step_3 and "aws_budgets_budget.platform" in step_3 and "pending live proof" in step_3,
        "Budget alerts step 3 must keep the existing actual-spend notification on aws_budgets_budget.platform as the pending live proof",
    )


def test_guide_sections_keep_runnable_terraform_sh_commands() -> None:
    for heading in ("CloudWatch Logs", "Amazon SNS alerts", "Budget alerts"):
        section = guide_section(heading)
        commands = [cmd for cmd in re.findall(r"`([^`]+)`", section) if "scripts/infrastructure/terraform.sh" in cmd]
        check(bool(commands), f"{heading} must contain runnable terraform.sh commands")
        for command in commands:
            check(command.startswith("bash scripts/infrastructure/terraform.sh "), f"{heading} terraform.sh command must start with bash: {command}")
