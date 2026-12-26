"""EBS KMS encryption: platform renderer stage guard, wrapper options and real offline Terraform plans against stand-in states."""

from __future__ import annotations

import copy
import json
import os
import re
import shutil
import stat
import sys
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import pytest

from scripts.infrastructure import data_key_cutover as cutover
from scripts.infrastructure import data_volume_swap_stand_ins as swap_world
from scripts.infrastructure import policy_cases, state_protection
from scripts.infrastructure import render_platform_config as platform_renderer
from scripts.infrastructure import render_project_config as project_renderer
from scripts.infrastructure.data_volume_swap_cases import Scratch
from scripts.infrastructure.policy_evaluator import build_request, decide, load_policies
from scripts.process import run_command
from tests.support import check
from tests.test_removed_tag_keys import RETIRED_TAGS

REPO_ROOT = Path(__file__).resolve().parents[1]
PLATFORM_STACK = REPO_ROOT / "infra" / "platform"
PROVIDERS = PLATFORM_STACK / ".terraform" / "providers"
MIGRATION_GUIDE = REPO_ROOT / "docs" / "terraform_state_migration.md"
SERVICES = ("volumes", "registry", "logs", "alerts")
ACCOUNT = "111111111111"
REGION = "eu-west-1"
PROJECT = "example_project"
ENVIRONMENT = "dev"
PROFILE = f"{PROJECT}_{ENVIRONMENT}"
BUCKET = "example-project-data-dev"
KEY = f"arn:aws:kms:{REGION}:{ACCOUNT}:key/00000000-0000-0000-0000-000000000000"
OTHER_KEY = f"arn:aws:kms:{REGION}:{ACCOUNT}:key/11111111-2222-3333-4444-555555555555"
AWS_MANAGED_EBS_KEY = f"arn:aws:kms:{REGION}:{ACCOUNT}:key/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
SNAPSHOT_ID = "snap-0123456789abcdef0"
OLD_DATA_VOLUME_ID = "vol-0123456789abcdef0"
NEW_DATA_VOLUME_ID = "vol-0fedcba9876543210"
SCRATCH_VOLUME_ID = "vol-00112233445566778"
ASG_ARN = f"arn:aws:autoscaling:{REGION}:{ACCOUNT}:autoScalingGroup:00000000-0000-0000-0000-000000000000:autoScalingGroupName/{PROJECT}_host_{ENVIRONMENT}"


def offline_provider_hcl(endpoint: str) -> str:
    return f"""provider "aws" {{
  profile                     = null
  allowed_account_ids         = null
  region                      = "{REGION}"
  access_key                  = "synthetic"
  secret_key                  = "synthetic"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  skip_region_validation      = true

  endpoints {{
    autoscaling = "{endpoint}"
    dlm         = "{endpoint}"
    ec2         = "{endpoint}"
    ecr         = "{endpoint}"
    ecs         = "{endpoint}"
    logs        = "{endpoint}"
    sns         = "{endpoint}"
    sts         = "{endpoint}"
  }}
}}
"""


def xml_for_query(params: dict[str, list[str]]) -> str | None:
    action = (params.get("Action") or [""])[0]
    if action == "DescribeVpcs":
        return (
            '<DescribeVpcsResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">'
            "<vpcSet><item><vpcId>vpc-0123456789abcdef0</vpcId><cidrBlock>10.40.0.0/16</cidrBlock><state>available</state></item></vpcSet>"
            "</DescribeVpcsResponse>"
        )
    if action == "DescribeVpcAttribute":
        attribute = (params.get("Attribute") or ["enableDnsHostnames"])[0]
        return (
            '<DescribeVpcAttributeResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">'
            f"<vpcId>vpc-0123456789abcdef0</vpcId><{attribute}><value>true</value></{attribute}>"
            "</DescribeVpcAttributeResponse>"
        )
    if action == "DescribeVpcClassicLink":
        return '<DescribeVpcClassicLinkResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/"><vpcSet/></DescribeVpcClassicLinkResponse>'
    if action == "DescribeVpcClassicLinkDnsSupport":
        return '<DescribeVpcClassicLinkDnsSupportResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/"><vpcs/></DescribeVpcClassicLinkDnsSupportResponse>'
    if action == "DescribeSubnets":
        values = [val for key, vals in params.items() if key.startswith("Filter.") and ".Value." in key for val in vals]
        if any("public_1" in val for val in values):
            subnet_id, az = "subnet-0fedcba9876543210", f"{REGION}b"
        else:
            subnet_id, az = "subnet-0123456789abcdef0", f"{REGION}a"
        return (
            '<DescribeSubnetsResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">'
            f"<subnetSet><item><subnetId>{subnet_id}</subnetId><vpcId>vpc-0123456789abcdef0</vpcId>"
            f"<availabilityZone>{az}</availabilityZone><state>available</state></item></subnetSet>"
            "</DescribeSubnetsResponse>"
        )
    if action == "DescribeSecurityGroups":
        return (
            '<DescribeSecurityGroupsResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">'
            "<securityGroupInfo><item><groupId>sg-0000000000000host0</groupId><groupName>host</groupName>"
            "<vpcId>vpc-0123456789abcdef0</vpcId></item></securityGroupInfo>"
            "</DescribeSecurityGroupsResponse>"
        )
    if action == "DescribeNetworkInterfaces":
        return (
            '<DescribeNetworkInterfacesResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">'
            "<networkInterfaceSet><item><networkInterfaceId>eni-0123456789abcdef0</networkInterfaceId>"
            "<privateIpAddress>10.40.0.20</privateIpAddress><subnetId>subnet-0123456789abcdef0</subnetId>"
            "<vpcId>vpc-0123456789abcdef0</vpcId><status>available</status></item></networkInterfaceSet>"
            "</DescribeNetworkInterfacesResponse>"
        )
    if action == "DescribeAutoScalingGroups":
        return (
            '<DescribeAutoScalingGroupsResponse xmlns="http://autoscaling.amazonaws.com/doc/2011-01-01/">'
            "<DescribeAutoScalingGroupsResult><AutoScalingGroups><member>"
            f"<AutoScalingGroupName>{PROJECT}_host_{ENVIRONMENT}</AutoScalingGroupName>"
            f"<AutoScalingGroupARN>{ASG_ARN}</AutoScalingGroupARN>"
            "<MinSize>0</MinSize><MaxSize>1</MaxSize><DesiredCapacity>0</DesiredCapacity>"
            "</member></AutoScalingGroups></DescribeAutoScalingGroupsResult>"
            "</DescribeAutoScalingGroupsResponse>"
        )
    return None


@contextmanager
def aws_data_stand_in() -> Iterator[str]:
    """Local loopback HTTP stub answering only the five read-only data lookups of infra/platform/main.tf."""

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length).decode("utf-8")
            xml = xml_for_query(parse_qs(body))
            if xml is None:
                self.send_response(400)
                self.end_headers()
                self.wfile.write(f"unexpected AWS action: {body}".encode())
                return
            payload = xml.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/xml")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args: object) -> None:
            return

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def write_env(root: Path) -> Path:
    env = root / ".env"
    env.write_text(
        "\n".join(
            [
                f"AWS_ACCOUNT_ID={ACCOUNT}",
                f"AWS_REGION={REGION}",
                f"ENVIRONMENT={ENVIRONMENT}",
                f"PROJECT_NAME={PROJECT}",
                f"AWS_PROFILE={PROFILE}",
                f"S3_BUCKET={BUCKET}",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return env


def write_cutover_record(root: Path, stage: str | None, key: str = KEY) -> None:
    if stage is None:
        return
    digest = state_protection.deployment_digest(BUCKET, ACCOUNT)
    held = cutover.Record(stage=stage, data_key_arn="" if stage == cutover.PRE_KEY else key)
    path = root / "plans" / "state_migration" / "data_key_cutover.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(cutover.encoded(held, digest))


def stub_cutover_load(monkeypatch: pytest.MonkeyPatch, root: Path, stage: str | None, key: str = KEY) -> None:
    write_cutover_record(root, stage, key)

    def load_local(checkout: Path, deployment: cutover.Deployment) -> cutover.Record | None:
        path = checkout / "plans" / "state_migration" / "data_key_cutover.json"
        if not path.is_file():
            return None
        digest = state_protection.deployment_digest(deployment.bucket, deployment.account)
        return cutover.parse(path.read_bytes(), digest)

    monkeypatch.setattr(cutover, "load", load_local)


def base_platform_inputs() -> dict[str, Any]:
    return {
        "aws_profile": PROFILE,
        "aws_region": REGION,
        "environment": ENVIRONMENT,
        "expected_account_id": ACCOUNT,
        "project_name": PROJECT,
    }


def run_terraform(arguments: list[str], cwd: Path) -> tuple[int, str]:
    kept = {name: os.environ[name] for name in ("PATH", "HOME", "TMPDIR", "TF_PLUGIN_CACHE_DIR") if name in os.environ}
    environment = {**kept, "TF_IN_AUTOMATION": "1", "TF_INPUT": "0", "AWS_EC2_METADATA_DISABLED": "true"}
    result = run_command("terraform", arguments, cwd=cwd, env=environment, timeout=180)
    return result.returncode, result.stdout + result.stderr


def init_arguments(stack: Path, providers: Path) -> list[str]:
    """The offline init of a copied stack: from the checkout's provider folder when it exists, else from the provider cache with the committed lock file."""
    arguments = ["init", "-backend=false", "-input=false", "-no-color"]
    if providers.is_dir():
        return [*arguments, f"-plugin-dir={providers}"]
    return [*arguments, "-lockfile=readonly"] if (stack / ".terraform.lock.hcl").is_file() else arguments


def prepare_offline_platform(tmp_path: Path, endpoint: str, extra_vars: dict[str, Any] | None = None) -> Path:
    stack = tmp_path / "platform"
    shutil.copytree(PLATFORM_STACK, stack, ignore=shutil.ignore_patterns(".terraform", "backend.tf", "tests", "*.tfstate*", "*.tfplan", "*.auto.tfvars.json"))
    services_dir = tmp_path / "services"
    services_dir.mkdir(exist_ok=True)
    shutil.copy2(REPO_ROOT / "infra" / "services" / "images.json", services_dir / "images.json")
    (stack / "provider_override.tf").write_text(offline_provider_hcl(endpoint), encoding="utf-8")
    values = {**base_platform_inputs(), **(extra_vars or {})}
    (stack / "inputs.auto.tfvars.json").write_text(json.dumps(values, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    code, text = run_terraform(init_arguments(stack, PROVIDERS), stack)
    check(code == 0, f"terraform init failed:\n{text[-1200:]}")
    return stack


def plan_offline(stack: Path, state_path: Path | None = None, extra_vars: dict[str, Any] | None = None) -> tuple[int, dict[str, Any] | None, str]:
    if extra_vars is not None:
        values = {**base_platform_inputs(), **extra_vars}
        (stack / "inputs.auto.tfvars.json").write_text(json.dumps(values, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    arguments = ["plan", "-refresh=false", "-input=false", "-no-color", "-out=plan.bin"]
    if state_path is not None:
        arguments.append(f"-state={state_path}")
    code, text = run_terraform(arguments, stack)
    if code != 0:
        return code, None, text
    show_code, shown = run_terraform(["show", "-json", "plan.bin"], stack)
    check(show_code == 0, f"terraform show failed:\n{shown[-1200:]}")
    return 0, json.loads(shown), text


def require_plan(code: int, plan: dict[str, Any] | None, text: str, label: str) -> dict[str, Any]:
    if code != 0 or plan is None:
        raise AssertionError(f"{label} failed:\n{text[-1200:]}")
    return plan


def ebs_tags(name_suffix: str) -> dict[str, str]:
    return {
        "Environment": ENVIRONMENT,
        "Name": f"{PROJECT}_{name_suffix}_{ENVIRONMENT}",
        "Project": PROJECT,
    }


def stand_in_platform_state(
    *,
    include_data: bool = True,
    data_volume_id: str = OLD_DATA_VOLUME_ID,
    data_kms_key_id: str = AWS_MANAGED_EBS_KEY,
    data_snapshot_id: str = "",
    scratch_kms_key_id: str = AWS_MANAGED_EBS_KEY,
    scratch_size: int = 60,
    include_scratch_key: bool = False,
    data_volume_output: str | None = OLD_DATA_VOLUME_ID,
) -> dict[str, Any]:
    """Minimal stand-in Terraform state for infra/platform with the two EBS volumes and scratch triggers. The output data_volume_id stays in a state whose
    data volume ``terraform state rm`` removed; ``None`` is a first deployment that failed before its outputs were written."""
    provider = 'provider["registry.terraform.io/hashicorp/aws"]'
    builtin = 'provider["terraform.io/builtin/terraform"]'
    resources: list[dict[str, Any]] = [
        {
            "mode": "managed",
            "type": "terraform_data",
            "name": "scratch_size",
            "provider": builtin,
            "instances": [
                {
                    "schema_version": 0,
                    "attributes": {
                        "id": "scratch-size-1",
                        "input": {"value": scratch_size, "type": "number"},
                        "output": {"value": scratch_size, "type": "number"},
                        "triggers_replace": None,
                    },
                }
            ],
        },
        {
            "mode": "managed",
            "type": "aws_ebs_volume",
            "name": "scratch",
            "provider": provider,
            "instances": [
                {
                    "schema_version": 0,
                    "attributes": {
                        "arn": f"arn:aws:ec2:{REGION}:{ACCOUNT}:volume/{SCRATCH_VOLUME_ID}",
                        "availability_zone": f"{REGION}a",
                        "create_time": "2026-12-01T00:00:00Z",
                        "encrypted": True,
                        "final_snapshot": False,
                        "id": SCRATCH_VOLUME_ID,
                        "iops": 3000,
                        "kms_key_id": scratch_kms_key_id,
                        "multi_attach_enabled": False,
                        "outpost_arn": "",
                        "region": REGION,
                        "size": scratch_size,
                        "snapshot_id": "",
                        "tags": ebs_tags("host_scratch"),
                        "tags_all": ebs_tags("host_scratch"),
                        "throughput": 125,
                        "timeouts": None,
                        "type": "gp3",
                        "volume_initialization_rate": 0,
                    },
                }
            ],
        },
    ]
    if include_scratch_key:
        resources.append(
            {
                "mode": "managed",
                "type": "terraform_data",
                "name": "scratch_key",
                "provider": builtin,
                "instances": [
                    {
                        "schema_version": 0,
                        "attributes": {
                            "id": "scratch-key-1",
                            "input": {"value": scratch_kms_key_id, "type": "string"},
                            "output": {"value": scratch_kms_key_id, "type": "string"},
                            "triggers_replace": None,
                        },
                    }
                ],
            }
        )
    if include_data:
        resources.append(
            {
                "mode": "managed",
                "type": "aws_ebs_volume",
                "name": "data",
                "provider": provider,
                "instances": [
                    {
                        "schema_version": 0,
                        "attributes": {
                            "arn": f"arn:aws:ec2:{REGION}:{ACCOUNT}:volume/{data_volume_id}",
                            "availability_zone": f"{REGION}a",
                            "create_time": "2026-12-01T00:00:00Z",
                            "encrypted": True,
                            "final_snapshot": False,
                            "id": data_volume_id,
                            "iops": 3000,
                            "kms_key_id": data_kms_key_id,
                            "multi_attach_enabled": False,
                            "outpost_arn": "",
                            "region": REGION,
                            "size": 60,
                            "snapshot_id": data_snapshot_id,
                            "tags": ebs_tags("host_data"),
                            "tags_all": ebs_tags("host_data"),
                            "throughput": 125,
                            "timeouts": None,
                            "type": "gp3",
                            "volume_initialization_rate": 0,
                        },
                    }
                ],
            }
        )
    return {
        "version": 4,
        "terraform_version": "1.16.4",
        "serial": 1,
        "lineage": "00000000-0000-0000-0000-000000000001",
        "outputs": {} if data_volume_output is None else {"data_volume_id": {"value": data_volume_output, "type": "string"}},
        "resources": resources,
    }


def change_of(plan: dict[str, Any], address: str) -> dict[str, Any]:
    for item in plan["resource_changes"]:
        if item["address"] == address:
            return item["change"]
    raise AssertionError(f"{address} not found in plan resource_changes")


def compact(value: Any) -> Any:
    """A planned value without its empty parts. The provider writes null, an empty text, a zero and an empty list for the same unset argument."""
    if isinstance(value, dict):
        return {name: kept for name, item in value.items() if (kept := compact(item)) not in (None, "", 0, [], {})}
    return [compact(item) for item in value] if isinstance(value, list) else value


def state_of(plan: dict[str, Any]) -> dict[str, Any]:
    """The state after an apply of a saved plan, with a made-up ID and ARN where only AWS knows them."""
    resources: dict[tuple[str, str], dict[str, Any]] = {}
    for item in plan["planned_values"]["root_module"]["resources"]:
        if item["mode"] != "managed":
            continue
        kind, values, address = item["type"], item["values"], item["address"]
        attributes = {"id": values.get("name") or address, **values}
        if kind == "terraform_data":
            # Terraform keeps an unset input with its type. The state of a data key that is not selected holds a null text.
            wrapped = {"value": values.get("input"), "type": "number" if isinstance(values.get("input"), int) else "string"}
            attributes = {"id": address, "input": wrapped, "output": wrapped, "triggers_replace": None}
        elif kind not in ("aws_ecr_lifecycle_policy", "aws_ecs_cluster_capacity_providers"):
            attributes = {"arn": f"arn:aws:{kind}:{REGION}:{ACCOUNT}:{address}", **attributes}
        source = "terraform.io/builtin/terraform" if kind == "terraform_data" else "registry.terraform.io/hashicorp/aws"
        row = {"mode": "managed", "type": kind, "name": item["name"], "provider": f'provider["{source}"]', "instances": []}
        index = {"index_key": item["index"]} if "index" in item else {}
        instances = resources.setdefault((kind, item["name"]), row)["instances"]
        instances.append({**index, "schema_version": item["schema_version"], "attributes": attributes})
    return {**stand_in_platform_state(), "outputs": {}, "resources": list(resources.values())}


def applied_platform_state(plan: dict[str, Any]) -> dict[str, Any]:
    """The state that the applied platform configuration left, from a plan of this code from nothing. The differences are written out: every resource with
    tags carried the retired default tag, the volumes and the log groups named the retired tag of the data class themselves, the volumes were on the AWS
    managed key, the repositories named AES256 and ``terraform_data.scratch_key`` did not exist."""
    state = state_of(plan)
    state["resources"] = [item for item in state["resources"] if item["name"] != "scratch_key"]
    managed, classified = ({name: value} for name, value in RETIRED_TAGS.items())
    for item in state["resources"]:
        for attributes in (instance["attributes"] for instance in item["instances"]):
            if item["type"] == "aws_ebs_volume":
                attributes["tags"] = {**attributes["tags"], **RETIRED_TAGS}
                attributes["kms_key_id"] = f"arn:aws:kms:{REGION}:{ACCOUNT}:key/aws-managed-ebs"
            if item["type"] == "aws_cloudwatch_log_group":
                attributes["tags"] = dict(classified)
            if "tags_all" in attributes:
                attributes["tags_all"] = {**attributes["tags_all"], **(attributes.get("tags") or {}), **managed}
            if item["type"] == "aws_ecr_repository":
                attributes["encryption_configuration"] = [{"encryption_type": "AES256", "kms_key": ""}]
    return state


def changes_of(plan: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {item["address"]: item["change"] for item in plan["resource_changes"] if item["change"]["actions"] not in (["no-op"], ["read"])}


# --- Part A: platform renderer stage guard and wrapper options ---


def test_platform_empty_services_renders_as_today(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_env(tmp_path)
    storage, _ = project_renderer.load_configuration(tmp_path / ".env")
    stub_cutover_load(monkeypatch, tmp_path, None)
    rendered = platform_renderer.platform_data_key_values(storage, [], root=tmp_path)
    check(rendered == {}, "empty data_key_services adds no extra platform inputs and reads no cutover record")
    combined = {**platform_renderer.platform_values(storage), **rendered}
    check(combined == base_platform_inputs(), "default platform render stays exactly the five .env inputs")


@pytest.mark.parametrize("service", SERVICES)
@pytest.mark.parametrize("stage", [None, "pre-key", "key", "roles-named"])
def test_platform_nonempty_services_refused_before_services_named(tmp_path: Path, stage: str | None, service: str, monkeypatch: pytest.MonkeyPatch) -> None:
    write_env(tmp_path)
    storage, _ = project_renderer.load_configuration(tmp_path / ".env")
    stub_cutover_load(monkeypatch, tmp_path, stage)
    with pytest.raises(project_renderer.ConfigurationError, match="services-named"):
        platform_renderer.platform_data_key_values(storage, [service], root=tmp_path, data_key=lambda _: KEY)


@pytest.mark.parametrize("service", SERVICES)
def test_platform_services_named_renders_each_service_with_the_recorded_key_only(tmp_path: Path, service: str, monkeypatch: pytest.MonkeyPatch) -> None:
    write_env(tmp_path)
    storage, _ = project_renderer.load_configuration(tmp_path / ".env")
    stub_cutover_load(monkeypatch, tmp_path, cutover.SERVICES_NAMED)
    rendered = platform_renderer.platform_data_key_values(storage, [service], root=tmp_path, data_key=lambda _: KEY)
    check(rendered == {"data_key_arn": KEY, "data_key_services": [service]}, f"{service} renders with the recorded key")
    with pytest.raises(project_renderer.ConfigurationError, match="services-named"):
        platform_renderer.platform_data_key_values(storage, [service], root=tmp_path, data_key=lambda _: OTHER_KEY)


def test_platform_services_named_with_volumes_renders_arn_and_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_env(tmp_path)
    storage, _ = project_renderer.load_configuration(tmp_path / ".env")
    stub_cutover_load(monkeypatch, tmp_path, cutover.SERVICES_NAMED)
    rendered = platform_renderer.platform_data_key_values(storage, ["volumes"], SNAPSHOT_ID, root=tmp_path, data_key=lambda _: KEY)
    check(
        rendered == {"data_key_arn": KEY, "data_key_services": ["volumes"], "data_volume_snapshot_id": SNAPSHOT_ID},
        "services-named with volumes renders data_key_arn, sorted data_key_services and snapshot ID",
    )
    without_snapshot = platform_renderer.platform_data_key_values(storage, ["volumes", "logs"], root=tmp_path, data_key=lambda _: KEY)
    check(without_snapshot == {"data_key_arn": KEY, "data_key_services": ["logs", "volumes"]}, "services list is sorted for Terraform set comparison")
    with pytest.raises(project_renderer.ConfigurationError, match="services-named"):
        platform_renderer.platform_data_key_values(storage, ["volumes"], root=tmp_path, data_key=lambda _: OTHER_KEY)
    with pytest.raises(project_renderer.ConfigurationError):
        platform_renderer.platform_data_key_values(storage, ["host_root"], root=tmp_path, data_key=lambda _: KEY)
    with pytest.raises(project_renderer.ConfigurationError):
        platform_renderer.platform_data_key_values(storage, ["volumes", "volumes"], root=tmp_path, data_key=lambda _: KEY)
    with pytest.raises(project_renderer.ConfigurationError):
        platform_renderer.platform_data_key_values(storage, ["logs"], SNAPSHOT_ID, root=tmp_path, data_key=lambda _: KEY)
    with pytest.raises(project_renderer.ConfigurationError):
        platform_renderer.platform_data_key_values(storage, ["volumes"], "vol-0123456789abcdef0", root=tmp_path, data_key=lambda _: KEY)


def test_platform_saved_plan_cannot_enable_services_by_default() -> None:
    expected = base_platform_inputs()
    declared = {
        **{name: {} for name in expected},
        "data_key_services": {"default": ["volumes"]},
    }
    variables = {
        **{name: {"value": value} for name, value in expected.items()},
        "data_key_services": {"value": ["volumes"]},
    }
    plan = {"complete": True, "errored": False, "configuration": {"root_module": {"variables": declared}}, "variables": variables}
    with pytest.raises(project_renderer.ConfigurationError, match="data_key_services"):
        platform_renderer.verify_platform_plan(plan, expected, "platform")


def test_saved_plan_made_before_another_service_was_applied_is_refused() -> None:
    expected = {**base_platform_inputs(), "data_key_arn": KEY, "data_key_services": ["registry", "volumes"]}
    declared = {**{name: {} for name in base_platform_inputs()}, "data_key_arn": {"default": None}, "data_key_services": {"default": []}}
    saved = {**expected, "data_key_services": ["volumes"]}
    plan = {"complete": True, "errored": False, "configuration": {"root_module": {"variables": declared}}}
    with pytest.raises(project_renderer.ConfigurationError, match="data_key_services differ from the rendered platform services"):
        platform_renderer.verify_platform_plan({**plan, "variables": {name: {"value": value} for name, value in saved.items()}}, expected, "platform")
    platform_renderer.verify_platform_plan({**plan, "variables": {name: {"value": value} for name, value in expected.items()}}, expected, "platform")


def test_wrapper_forwards_platform_data_key_options_and_keeps_refusals(tmp_path: Path) -> None:
    workspace = tmp_path / "repo"
    (workspace / "scripts" / "infrastructure").mkdir(parents=True)
    shutil.copy2(REPO_ROOT / "scripts" / "infrastructure" / "terraform.sh", workspace / "scripts" / "infrastructure" / "terraform.sh")
    log = tmp_path / "calls.jsonl"
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_python = fake_bin / "python"
    fake_python.write_text(
        f"#!{sys.executable}\nimport json, sys\nopen({str(log)!r}, 'a').write(json.dumps(['python', *sys.argv[1:]]) + '\\n')\n",
        encoding="utf-8",
    )
    fake_python.chmod(stat.S_IRWXU)
    fake_tf = fake_bin / "terraform"
    fake_tf.write_text(
        f"#!{sys.executable}\nimport json, sys\nopen({str(log)!r}, 'a').write(json.dumps(['terraform', *sys.argv[1:]]) + '\\n')\n",
        encoding="utf-8",
    )
    fake_tf.chmod(stat.S_IRWXU)
    env = {"PATH": f"{fake_bin}:/usr/bin:/bin", "PYTHON_BIN": str(fake_python)}

    ok = run_command(
        "bash",
        [
            "scripts/infrastructure/terraform.sh",
            "--platform",
            "--data-key-service",
            "volumes",
            "--data-volume-snapshot-id",
            SNAPSHOT_ID,
            "plan",
        ],
        cwd=workspace,
        env=env,
        timeout=30,
    )
    check(ok.returncode == 0, f"wrapper --platform with data-key options failed: {ok.stderr}")
    calls = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
    check(
        calls[0]
        == [
            "python",
            "-m",
            "scripts.infrastructure.render_platform_config",
            "--stack",
            "platform",
            "--data-key-service",
            "volumes",
            "--data-volume-snapshot-id",
            SNAPSHOT_ID,
            "--keep-applied-data-key-services",
            "--verify-identity",
        ],
        f"unexpected renderer call: {calls[0]}",
    )
    check(calls[1][0] == "terraform" and calls[1][2] == "plan", f"unexpected terraform call: {calls[1]}")

    render = ["python", "-m", "scripts.infrastructure.render_platform_config", "--stack", "platform"]
    kept = ["--drop-data-key-service", "registry", "--drop-data-key-service", "volumes", "--keep-applied-data-key-services"]
    platform = "--platform --drop-data-key-service registry --drop-data-key-service volumes"

    def called(arguments: str) -> Any:
        (workspace / "call_wrapper.sh").write_text(f"exec bash scripts/infrastructure/terraform.sh {arguments}\n", encoding="utf-8")
        return run_command("bash", ["call_wrapper.sh"], cwd=workspace, env=env, timeout=30)

    for action, forwarded in (
        ("plan", [*kept, "--verify-identity"]),
        ("apply /work/saved.tfplan", [*kept, "--check-plan", "/work/saved.tfplan", "--verify-identity"]),
        ("validate", []),
    ):
        log.unlink()
        result = called(f"{platform} {action}")
        check(result.returncode == 0, f"wrapper {action} with --drop-data-key-service failed: {result.stderr}")
        calls = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
        check(calls[0] == [*render, *forwarded], f"unexpected renderer call of {action}: {calls[0]}")

    refused_cases = (
        *(
            (
                f"--drop-data-key-service with {arguments}",
                called(arguments),
            )
            for arguments in (
                "--drop-data-key-service volumes plan",
                "--services --drop-data-key-service volumes plan",
                "--platform --drop-data-key-service",
                "--platform --drop-data-key-service --data-key-service volumes plan",
            )
        ),
        (
            "services stack with --data-key-service",
            run_command(
                "bash", ["scripts/infrastructure/terraform.sh", "--services", "--data-key-service", "volumes", "validate"], cwd=workspace, env=env, timeout=30
            ),
        ),
        (
            "storage stack with --data-key-service",
            run_command("bash", ["scripts/infrastructure/terraform.sh", "--data-key-service", "volumes", "validate"], cwd=workspace, env=env, timeout=30),
        ),
        (
            "snapshot without volumes service",
            run_command(
                "bash",
                ["scripts/infrastructure/terraform.sh", "--platform", "--data-volume-snapshot-id", SNAPSHOT_ID, "validate"],
                cwd=workspace,
                env=env,
                timeout=30,
            ),
        ),
        (
            "platform with preparation inputs",
            run_command(
                "bash",
                [
                    "scripts/infrastructure/terraform.sh",
                    "--platform",
                    "--preparation-inputs",
                    "x.json",
                    "--preparation-sha256",
                    "0000000000000000000000000000000000000000000000000000000000000000",
                    "validate",
                ],
                cwd=workspace,
                env=env,
                timeout=30,
            ),
        ),
        (
            "platform with -var override",
            run_command(
                "bash", ["scripts/infrastructure/terraform.sh", "--platform", "plan", '-var=data_key_services=["volumes"]'], cwd=workspace, env=env, timeout=30
            ),
        ),
    )
    for label, refused in refused_cases:
        check(refused.returncode == 2, f"expected refusal for {label}, got {refused.returncode}: {refused.stderr}")

    log.unlink(missing_ok=True)
    for flag in ("-state", "--state", "-state-out", "--state-out", "-backup", "--backup"):
        for arguments in (f"{flag}=other.tfstate", f"{flag} other.tfstate"):
            for command in (f"--platform plan {arguments}", f"--platform apply {arguments} /work/saved.tfplan", f"plan {arguments}"):
                result = called(command)
                named = result.returncode == 2 and "the state of the stack" in result.stderr
                check(named and not log.exists(), f"the wrapper refuses another state before anything runs: {command} -> {result.returncode} {result.stderr}")


def test_migration_guide_calls_the_wrapper_with_bash_in_the_service_encryption_part() -> None:
    text = MIGRATION_GUIDE.read_text(encoding="utf-8")
    section = text.split("\n## Service encryption\n", 1)[1].split("\n## ", 1)[0]
    wrapper = "scripts/infrastructure/terraform.sh"
    bare = [line[:90] for line in section.splitlines() if line.count(wrapper) != line.count(f"bash {wrapper}")]
    check(wrapper in section and not bare, f"terraform.sh has no execute bit, so every call names bash: {bare}")


def test_migration_guide_brings_the_platform_stack_to_this_code_before_the_first_service() -> None:
    text = MIGRATION_GUIDE.read_text(encoding="utf-8")
    before = text.split("\n## Service encryption\n", 1)[1].split("\n### CloudWatch Logs\n", 1)[0]
    record = before.find("record parameters-named")
    calls = [(found.start(), found[1]) for found in re.finditer(r"`bash scripts/infrastructure/terraform\.sh --platform (\w+[^`]*)`", before)]
    order = [call.split()[0] for place, call in calls if place > record >= 0]
    check(order == ["plan", "apply"], f"a platform plan and apply without a service option follow the record and precede the first service: {calls}")


def test_the_disk_move_starts_from_the_committed_right_to_create_from_a_snapshot(tmp_path: Path) -> None:
    """The stand-in answers as the committed policies decide, so the move cannot pass its cases with a right that the project user does not hold."""
    documents = load_policies(REPO_ROOT / "infra/iam/policies", policy_cases.VALUES).values()
    entry = dict(part.split("=", 1) for part in swap_world.TAGGED_SNAPSHOT.replace(swap_world.PROJECT, policy_cases.P).split(","))
    asked = swap_world.SNAPSHOTS.replace(swap_world.REGION, policy_cases.R)
    answers = {"allow": swap_world.ALLOWED, "deny": "explicitDeny", "implicit_deny": "implicitDeny"}
    tagged, bare = (
        answers[decide(documents, build_request(swap_world.CREATE, asked, extra=tags)).effect]
        for tags in ({entry["ContextKeyName"]: entry["ContextKeyValues"]}, None)
    )
    held = Scratch(tmp_path, set(), {}).read()["snapshot_decision"]
    check(tagged == held, f"for a project snapshot the committed policies decide {tagged}, and the world of the disk move starts with {held}")
    check(bare == swap_world.DENIED, f"without the tag the committed policies decide {bare}, and the stand-in answers {swap_world.DENIED}")


def test_the_migration_guide_applies_and_checks_the_right_before_the_disk_move() -> None:
    text = MIGRATION_GUIDE.read_text(encoding="utf-8")
    part = text.split("\n### Amazon EBS\n", 1)[1].split("\n### ", 1)[0]
    steps = (
        "manage_policies plan",
        "manage_policies apply",
        "aws iam simulate-principal-policy",
        "--dry-run",
        "bash scripts/infrastructure/owner/data_volume_swap.sh",
    )
    order = [part.find(step) for step in steps]
    check(
        -1 not in order and order == sorted(order), f"the policy plan, its apply and both checks come before the move: {dict(zip(steps, order, strict=True))}"
    )
    entry = swap_world.TAGGED_SNAPSHOT.replace(swap_world.PROJECT, "<project>")
    check(entry in part, f"the check asks IAM the question of step 0: {entry}")


def test_offline_init_uses_the_provider_folder_only_when_it_exists(tmp_path: Path) -> None:
    stack, providers = tmp_path / "stack", tmp_path / "providers"
    stack.mkdir()
    base = ["init", "-backend=false", "-input=false", "-no-color"]
    check(init_arguments(stack, providers) == base, "without a provider folder and a lock file the init names neither")
    (stack / ".terraform.lock.hcl").write_text("", encoding="utf-8")
    check(init_arguments(stack, providers) == [*base, "-lockfile=readonly"], "a clean checkout initializes from the cache with the committed lock file")
    providers.mkdir()
    check(init_arguments(stack, providers) == [*base, f"-plugin-dir={providers}"], "an existing provider folder is used")


# --- Part B: real offline Terraform plans against stand-in platform state ---


KEYED_STATE: dict[str, Any] = {
    "data_volume_id": NEW_DATA_VOLUME_ID,
    "data_kms_key_id": KEY,
    "data_snapshot_id": SNAPSHOT_ID,
    "scratch_kms_key_id": KEY,
    "include_scratch_key": True,
    "data_volume_output": NEW_DATA_VOLUME_ID,
}


class Render:
    """The platform render command of a scratch checkout: the real ``main`` and the real Terraform over a stand-in state, with the storage key and the
    cutover record as the only substitutes."""

    def __init__(self, root: Path, endpoint: str, monkeypatch: pytest.MonkeyPatch) -> None:
        (root / "infra").mkdir()
        self.root, self.stack, self.monkeypatch = root, prepare_offline_platform(root / "infra", endpoint), monkeypatch
        self.key: str | None = KEY
        write_env(root)
        stub_cutover_load(monkeypatch, root, cutover.SERVICES_NAMED)
        monkeypatch.setattr(platform_renderer, "REPO_ROOT", root)
        monkeypatch.setattr(platform_renderer, "PLATFORM_DIRECTORY", self.stack)
        monkeypatch.setattr(platform_renderer, "storage_data_key_arn", self.read_key)

    def read_key(self, *_: object) -> str:
        if self.key is None:
            raise project_renderer.ConfigurationError(project_renderer.DATA_KEY_REFUSAL)
        return self.key

    def hold(self, state: dict[str, Any] | None) -> None:
        path = self.stack / "terraform.tfstate"
        path.unlink(missing_ok=True)
        if state is not None:
            path.write_text(json.dumps(state, indent=2), encoding="utf-8")

    def run(self, *arguments: str, stack: str = "platform") -> dict[str, Any]:
        command = ["render_platform_config", "--stack", stack, "--env-file", str(self.root / ".env"), *arguments]
        self.monkeypatch.setattr(sys, "argv", command)
        platform_renderer.main()
        written: dict[str, Any] = json.loads((self.stack / "deployment.auto.tfvars.json").read_text(encoding="utf-8"))
        return written

    def keep(self, *arguments: str) -> dict[str, Any]:
        return self.run("--keep-applied-data-key-services", *arguments)


@pytest.fixture
def render(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Render]:
    with aws_data_stand_in() as endpoint:
        yield Render(tmp_path, endpoint, monkeypatch)


def test_applied_services_are_read_from_the_pulled_state(render: Render) -> None:
    storage, _ = project_renderer.load_configuration(render.root / ".env")
    render.hold(None)
    check(platform_renderer.platform_state(storage) is None, "a fresh deployment holds no platform state")
    for label, state, expected in (
        ("volumes on the AWS managed key", stand_in_platform_state(), []),
        ("keyed scratch only", stand_in_platform_state(scratch_kms_key_id=KEY), ["volumes"]),
        ("volumes on another customer key", stand_in_platform_state(scratch_kms_key_id=OTHER_KEY, data_kms_key_id=OTHER_KEY), []),
    ):
        render.hold(state)
        pulled = platform_renderer.platform_state(storage)
        check(pulled is not None and pulled["resources"] != [], f"{label}: the state is pulled")
        check(platform_renderer.applied_data_key_services(pulled, KEY) == expected, f"{label}: the services on the data key are {expected}")
        check(platform_renderer.applied_data_key_services(pulled, None) == [], f"{label}: no key, no service")
    (render.stack / "terraform.tfstate").write_text("{broken", encoding="utf-8")
    with pytest.raises(project_renderer.ConfigurationError):
        platform_renderer.platform_state(storage)


@pytest.mark.parametrize(
    ("service", "kind", "attributes"),
    [
        ("volumes", "aws_ebs_volume", {"kms_key_id": KEY}),
        ("registry", "aws_ecr_repository", {"encryption_configuration": [{"encryption_type": "KMS", "kms_key": KEY}]}),
        ("logs", "aws_cloudwatch_log_group", {"kms_key_id": KEY}),
        ("alerts", "aws_sns_topic", {"kms_master_key_id": KEY}),
    ],
)
def test_each_service_is_applied_when_one_managed_root_resource_names_the_key(service: str, kind: str, attributes: dict[str, Any]) -> None:
    unkeyed: dict[str, Any] = dict.fromkeys(attributes)
    keyed = {"mode": "managed", "type": kind, "name": "one", "instances": [{"attributes": unkeyed}, {"attributes": attributes}]}
    applied = platform_renderer.applied_data_key_services
    check(applied({"resources": [keyed]}, KEY) == [service], f"one keyed {kind} instance puts {service} on the key")
    for label, other in (("a data source", {"mode": "data"}), ("a module resource", {"module": "module.other"}), ("another type", {"type": "aws_other"})):
        check(applied({"resources": [{**keyed, **other}]}, KEY) == [], f"{label} does not put {service} on the key")
    check(applied({"resources": [{**keyed, "instances": [{"attributes": unkeyed}]}]}, KEY) == [], f"an unkeyed {kind} is not on the key")


def test_a_later_plan_without_options_keeps_the_applied_volumes(render: Render, capsys: pytest.CaptureFixture[str]) -> None:
    render.hold(stand_in_platform_state(**KEYED_STATE))
    values = render.keep()
    check(values.get("data_key_services") == ["volumes"] and values.get("data_key_arn") == KEY, f"the applied service is kept: {sorted(values)}")
    printed = capsys.readouterr().out
    check("data_key_services=volumes kept_from_state=volumes given=none dropped=none" in printed, f"the render names the selection: {printed}")
    check(KEY not in printed, "the render prints no key ARN")
    code, raw_plan, text = plan_offline(render.stack)
    plan = require_plan(code, raw_plan, text, "plan without options after the swap")
    for name in ("data", "scratch"):
        check(change_of(plan, f"aws_ebs_volume.{name}")["actions"] == ["no-op"], f"a later plan leaves the keyed {name} volume alone")
    check(render.keep("--data-key-service", "registry")["data_key_services"] == ["registry", "volumes"], "a given service is added to the applied one")
    render.hold(None)
    check("data_key_services" not in render.keep(), "a fresh deployment keeps nothing")


def test_an_unreadable_key_never_drops_an_applied_service(render: Render, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch) -> None:
    render.hold(stand_in_platform_state(**KEYED_STATE))
    render.key = None

    def no_state(*_: object) -> None:
        raise project_renderer.ConfigurationError(project_renderer.BEFORE_DATA_KEY_REFUSAL)

    monkeypatch.setattr(platform_renderer, "storage_before_data_key", no_state)
    with pytest.raises(SystemExit):
        render.keep()
    check("storage stack output data_key_arn" in capsys.readouterr().err, "an unreadable key stops the render")
    monkeypatch.setattr(platform_renderer, "storage_before_data_key", lambda *_: None)
    render.hold(stand_in_platform_state())
    check("data_key_services" not in render.keep(), "a storage stack that has no key yet renders the platform as before")


def test_dropping_a_service_is_explicit_and_only_for_an_applied_one(render: Render, capsys: pytest.CaptureFixture[str]) -> None:
    render.hold(stand_in_platform_state(**KEYED_STATE))
    check("data_key_services" not in render.keep("--drop-data-key-service", "volumes"), "the dropped service leaves the selection")
    printed = capsys.readouterr().out
    check("data_key_services=none kept_from_state=none given=none dropped=volumes" in printed, f"the render names the dropped service: {printed}")
    for label, arguments, message in (
        ("a name that is not applied", ["--keep-applied-data-key-services", "--drop-data-key-service", "registry"], "registry"),
        ("a typo", ["--keep-applied-data-key-services", "--drop-data-key-service", "volume"], "volume"),
        (
            "a name that is given and dropped",
            ["--keep-applied-data-key-services", "--data-key-service", "volumes", "--drop-data-key-service", "volumes"],
            "both",
        ),
        ("a drop without the applied state", ["--drop-data-key-service", "volumes"], "--keep-applied-data-key-services"),
    ):
        with pytest.raises(SystemExit):
            render.run(*arguments)
        check(message in capsys.readouterr().err.split("error:", 1)[1], f"{label} is refused by name")
    with pytest.raises(SystemExit):
        render.run("--keep-applied-data-key-services", stack="services")
    check("--stack platform" in capsys.readouterr().err.split("error:", 1)[1], "another stack is refused by name")


def test_a_state_without_its_data_volume_renders_only_with_the_snapshot(render: Render, capsys: pytest.CaptureFixture[str]) -> None:
    removed = stand_in_platform_state(include_data=False)
    for state in (removed, stand_in_platform_state(include_data=False, scratch_kms_key_id=KEY)):
        render.hold(state)
        for arguments in (["--data-key-service", "volumes"], []):
            with pytest.raises(SystemExit):
                render.keep(*arguments)
            check("would create an empty data volume" in capsys.readouterr().err, f"the guard refuses {arguments or 'a plan without options'}")
    render.hold(removed)
    values = render.keep("--data-key-service", "volumes", "--data-volume-snapshot-id", SNAPSHOT_ID)
    check(values["data_volume_snapshot_id"] == SNAPSHOT_ID and values["data_key_services"] == ["volumes"], "the snapshot of the old volume renders")
    render.hold(stand_in_platform_state(include_data=False, data_volume_output=None))
    check(render.keep("--data-key-service", "volumes")["data_key_services"] == ["volumes"], "a first deployment that failed partway can continue")
    render.hold(None)
    check(render.keep("--data-key-service", "volumes")["data_key_services"] == ["volumes"], "a fresh deployment renders")


@pytest.mark.parametrize("script", ["data_volume_swap.sh", "data_volume_swap_rollback.sh"])
def test_owner_scripts_read_the_volumes_from_the_real_state_output(render: Render, script: str) -> None:
    text = (REPO_ROOT / "scripts/infrastructure/owner" / script).read_text(encoding="utf-8")
    functions = [text[text.index(name) : text.index("\n}\n", text.index(name)) + 3] for name in ("state_value() {", "state_tainted() {")]
    state = stand_in_platform_state(data_snapshot_id=SNAPSHOT_ID, include_data=True)
    next(item for item in state["resources"] if item["type"] == "aws_ebs_volume" and item["name"] == "data")["instances"][0]["status"] = "tainted"
    render.hold(state)
    lines = ["set -euo pipefail", 'RECORD_DIR="$PWD"', *functions]
    lines += [
        f'printf "%s|" "$(state_value {address} {name})"'
        for address, name in (("aws_ebs_volume.data", "id"), ("aws_ebs_volume.scratch", "kms_key_id"), ("aws_ebs_volume.absent", "id"))
    ]
    lines += [f'printf "%s|" "$(state_tainted aws_ebs_volume.{name})"' for name in ("data", "scratch", "absent")]
    (render.root / "block.sh").write_text("\n".join(lines) + "\n", encoding="utf-8")
    environment = {name: os.environ[name] for name in ("PATH", "HOME", "TMPDIR") if name in os.environ}
    result = run_command("bash", ["block.sh"], cwd=render.root, env=environment, timeout=120)
    check(
        result.stdout == f"{OLD_DATA_VOLUME_ID}|{AWS_MANAGED_EBS_KEY}||true|||",
        f"the script reads the state values and the taint mark: {result.stdout} {result.stderr[-300:]}",
    )


def test_first_platform_plan_only_takes_tags_off_and_the_logs_plan_then_changes_only_log_groups(tmp_path: Path) -> None:
    with aws_data_stand_in() as endpoint:
        stack, state_path = prepare_offline_platform(tmp_path, endpoint), tmp_path / "platform.tfstate"

        def planned(label: str, state: dict[str, Any] | None, **inputs: Any) -> dict[str, Any]:
            if state is not None:
                state_path.write_text(json.dumps(state), encoding="utf-8")
            return require_plan(*plan_offline(stack, None if state is None else state_path, inputs), label)

        first = planned("the first plan of this code", applied_platform_state(planned("a plan from nothing", None)))
        changes = changes_of(first)
        check(changes.pop("terraform_data.scratch_key")["actions"] == ["create"], "the first plan creates terraform_data.scratch_key")
        others = {address: change["actions"] for address, change in changes.items() if change["actions"] != ["update"]}
        check(not others, f"the first plan replaces and destroys nothing: {others}")
        tagged = {item["address"] for item in first["resource_changes"] if "tags_all" in (item["change"]["after"] or {})}
        check(set(changes) == tagged and len(tagged) > 20, f"the first plan updates each resource with tags and no other: {sorted(set(changes) ^ tagged)}")
        for address, change in changes.items():
            before, after = (compact({name: value for name, value in change[side].items() if name not in ("tags", "tags_all")}) for side in ("before", "after"))
            kept = {name: value for name, value in change["before"]["tags_all"].items() if name not in RETIRED_TAGS}
            check(before == after and change["after"]["tags_all"] == kept != change["before"]["tags_all"], f"{address} loses the retired tags and nothing else")
        reconciled = state_of(first)
        check(changes_of(planned("the plan after the step", reconciled)) == {}, "after the step a plan holds no change")
        logs = changes_of(planned("the logs plan", reconciled, data_key_services=["logs"], data_key_arn=KEY))
        groups = {address for address in tagged if address.startswith("aws_cloudwatch_log_group.platform[")}
        check(set(logs) == groups and len(groups) > 5, f"the logs plan changes the log groups and nothing else: {sorted(set(logs) ^ groups)}")
        keyed = all(change["actions"] == ["update"] and change["after"]["kms_key_id"] == KEY for change in logs.values())
        check(keyed, "every log group is put on the key in place")


def test_real_plan_volumes_off_and_prevent_destroy_and_swap_and_rollback(tmp_path: Path) -> None:
    with aws_data_stand_in() as endpoint:
        stack = prepare_offline_platform(tmp_path, endpoint)
        state_path = tmp_path / "platform.tfstate"

        # 1. volumes off against existing state -> both volumes are no-op (plan equals today's).
        state_path.write_text(json.dumps(stand_in_platform_state(), indent=2), encoding="utf-8")
        code, raw_plan, text = plan_offline(stack, state_path, {"data_key_services": [], "data_key_arn": None, "data_volume_snapshot_id": None})
        plan = require_plan(code, raw_plan, text, "volumes-off plan")
        check(change_of(plan, "aws_ebs_volume.data")["actions"] == ["no-op"], "volumes off leaves aws_ebs_volume.data untouched")
        check(change_of(plan, "aws_ebs_volume.scratch")["actions"] == ["no-op"], "volumes off leaves aws_ebs_volume.scratch untouched")

        # 2. volumes on with the old data volume STILL in state -> refused by prevent_destroy (never destroys old data volume).
        code, raw_plan, text = plan_offline(stack, state_path, {"data_key_services": ["volumes"], "data_key_arn": KEY, "data_volume_snapshot_id": SNAPSHOT_ID})
        check(code != 0 and raw_plan is None, "plan replacing existing aws_ebs_volume.data must fail")
        check("Instance cannot be destroyed" in text and "prevent_destroy" in text, f"expected prevent_destroy refusal, got:\n{text[-1200:]}")

        # 3. After `terraform state rm aws_ebs_volume.data`: volumes on creates keyed data from snapshot and replaces scratch; destroys NO data volume.
        state_path.write_text(json.dumps(stand_in_platform_state(include_data=False), indent=2), encoding="utf-8")
        code, raw_plan, text = plan_offline(stack, state_path, {"data_key_services": ["volumes"], "data_key_arn": KEY, "data_volume_snapshot_id": SNAPSHOT_ID})
        plan = require_plan(code, raw_plan, text, "swap plan")
        data_change = change_of(plan, "aws_ebs_volume.data")
        scratch_change = change_of(plan, "aws_ebs_volume.scratch")
        check(data_change["actions"] == ["create"], f"expected create for data volume, got {data_change['actions']}")
        check(data_change["after"]["kms_key_id"] == KEY, "new data volume names the project KMS key")
        check(data_change["after"]["snapshot_id"] == SNAPSHOT_ID, "new data volume is created from the snapshot")
        check(data_change["after"]["encrypted"] is True, "new data volume is encrypted")
        check(scratch_change["actions"] == ["delete", "create"], f"expected replace for scratch volume, got {scratch_change['actions']}")
        check(scratch_change["after"]["kms_key_id"] == KEY, "replaced scratch volume names the project KMS key")
        deleted_volumes = [item["address"] for item in plan["resource_changes"] if item["type"] == "aws_ebs_volume" and "delete" in item["change"]["actions"]]
        check(deleted_volumes == ["aws_ebs_volume.scratch"], f"no data volume may be destroyed in the swap plan: {deleted_volumes}")

        # 4. After swap succeeds and snapshot_id input is cleared to null -> no-op on both volumes (ignore_changes = [snapshot_id]).
        swapped_state = stand_in_platform_state(
            include_data=True,
            data_volume_id=NEW_DATA_VOLUME_ID,
            data_kms_key_id=KEY,
            data_snapshot_id=SNAPSHOT_ID,
            scratch_kms_key_id=KEY,
            include_scratch_key=True,
        )
        state_path.write_text(json.dumps(swapped_state, indent=2), encoding="utf-8")
        code, raw_plan, text = plan_offline(stack, state_path, {"data_key_services": ["volumes"], "data_key_arn": KEY, "data_volume_snapshot_id": None})
        plan = require_plan(code, raw_plan, text, "post-swap plan")
        check(change_of(plan, "aws_ebs_volume.data")["actions"] == ["no-op"], "clearing snapshot_id after swap does not replace data volume")
        check(change_of(plan, "aws_ebs_volume.scratch")["actions"] == ["no-op"], "scratch stays no-op after swap")

        # 5. Scratch resize under KMS replaces ONLY scratch and leaves data volume untouched.
        code, raw_plan, text = plan_offline(
            stack, state_path, {"data_key_services": ["volumes"], "data_key_arn": KEY, "data_volume_snapshot_id": None, "scratch_volume_gb": 120}
        )
        plan = require_plan(code, raw_plan, text, "scratch resize plan")
        check(change_of(plan, "aws_ebs_volume.data")["actions"] == ["no-op"], "scratch trigger must never replace data volume")
        resized_scratch = change_of(plan, "aws_ebs_volume.scratch")
        check(resized_scratch["actions"] == ["delete", "create"], f"scratch resize must replace scratch, got {resized_scratch['actions']}")
        check(resized_scratch["after"]["kms_key_id"] == KEY and resized_scratch["after"]["size"] == 120, "resized scratch keeps KMS key and new size")

        # 6. Rollback (state rm new data volume + import old unkeyed volume + volumes off) -> restores old data volume untouched, replaces scratch back.
        rollback_state = copy.deepcopy(
            stand_in_platform_state(
                include_data=True,
                data_volume_id=OLD_DATA_VOLUME_ID,
                data_kms_key_id=AWS_MANAGED_EBS_KEY,
                data_snapshot_id="",
                scratch_kms_key_id=KEY,
                include_scratch_key=True,
            )
        )
        state_path.write_text(json.dumps(rollback_state, indent=2), encoding="utf-8")
        code, raw_plan, text = plan_offline(stack, state_path, {"data_key_services": [], "data_key_arn": None, "data_volume_snapshot_id": None})
        plan = require_plan(code, raw_plan, text, "rollback plan")
        check(change_of(plan, "aws_ebs_volume.data")["actions"] == ["no-op"], "rollback restores old data volume with no change")
        scratch_rollback = change_of(plan, "aws_ebs_volume.scratch")
        check(scratch_rollback["actions"] == ["delete", "create"], "rollback replaces scratch volume back off the key")
        check(
            scratch_rollback["after"].get("kms_key_id") is None and scratch_rollback["after_unknown"].get("kms_key_id") is True,
            "rolled-back scratch volume names no customer-managed key",
        )
