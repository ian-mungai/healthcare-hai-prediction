"""The owner order of the state move and the steps of the data key cutover up to the review of the key plan, as ``docs/terraform_state_migration.md`` gives
them, for the state migration E2E.

A scratch copy of this checkout runs the committed sheets, wrapper and renderers with real Terraform and the pinned AWS provider against loopback stand-ins
(S3, STS, IAM, the SSM parameter and the EC2 offerings that the IAM plan reads). Nothing reaches AWS. It starts with the committed IAM preparation without the
services on the data key, because the guide adds them in a later step. The storage, IAM and jobs roots are the real ones. The platform, services and alerts
roots keep their real variables and renders and hold one built-in resource with the outputs that other renders read.

The storage state is the one that the live deployment holds: the bucket with its separate logging bucket and the tags of the applied configuration, no state
protection and no data key. Every plan runs
with ``-refresh=false``, because the stand-in holds the bucket policy, the lifecycle rules and the objects and no other setting of the bucket.

The IAM state holds what a running host needs and what no stand-in creates (the network, the host with its role and profile, the Glue databases and the other
resources that are no part of IAM). The order is key first: the five project stacks move before the key, the IAM stack neither moves nor plans before it, and
the administrator plans and reviews the key with a first key policy that names only principals that exist before any role. Three steps have no stand-in and
stay attended: the permissions boundaries that the administrator creates, the policies of the project user (``infra/iam/scripts/manage_policies.py``) and the
apply of the key, which needs KMS, with what follows it (the IAM move, the one IAM apply with the key grants and the key policy update that names the roles).

What this does not prove: no role is created here, so the case does not show that each role carries a boundary of the bootstrap; the IAM plan checks and the
role boundary cases show that. The stand-in refuses what its docstring lists and decides no request by a policy. The printed key policy is read in the closed
form of ``parse_policy``. That every principal of the key policy exists is compared with the roles and users of the stand-in and KMS itself judges the policy
only in the attended apply. The EC2, SSM and STS answers are fixed. The case fails on any request that a stand-in refused.
"""

from __future__ import annotations

import contextlib
import copy
import html
import json
import os
import re
import shlex
import shutil
import sys
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from operator import itemgetter
from pathlib import Path
from threading import Barrier
from typing import Any
from unittest import mock
from urllib.parse import urlencode, urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from botocore.loaders import Loader
from botocore.model import ServiceModel

from scripts.infrastructure.data_key_cutover import normal
from scripts.infrastructure.github_stand_in import ANSWER, ORIGIN, REPOSITORY, write_gh
from scripts.infrastructure.policy_form import PolicyFormError, parse_policy
from scripts.infrastructure.run_e2e import SERVICES_FOUNDATION
from scripts.infrastructure.stack_settings import JOB_IMAGES, stack_variables
from scripts.infrastructure.state_migration_s3_stand_in import (
    ACCOUNT,
    BUCKET,
    IAM_VERSION,
    Faults,
    IamRole,
    Refused,
    StateBucket,
    decode,
    input_shape,
    validate,
)
from scripts.infrastructure.state_protection import expected_document, load_deployment
from scripts.process import run_command
from tests.test_removed_tag_keys import RETIRED_TAGS

ROOT = Path(__file__).resolve().parents[2]
GUIDE = ROOT / "docs/terraform_state_migration.md"
# The committed IAM preparation names the parameters of this project, so the scene takes its name. The account, the bucket and the administrator are made up.
PROJECT = "healthcare_hai_prediction"
PROJECT_PROFILE, ADMIN_PROFILE = f"{PROJECT}_dev", "example_admin"
KEYS = {"AKIAPROJECTSTANDIN": "project", "AKIAADMINSTANDIN": "administrator"}
IDENTITIES = {
    "project": (ACCOUNT, f"arn:aws:iam::{ACCOUNT}:user/{PROJECT_PROFILE}"),
    "administrator": (ACCOUNT, f"arn:aws:iam::{ACCOUNT}:user/{ADMIN_PROFILE}"),
}
IAM_OPTIONS = ("--iam", "--admin-profile", ADMIN_PROFILE)
# The IAM inputs of the scene before the key, rendered the way the renderer renders them with no key (data_bucket_kms_key_arn null). No owner step renders
# them so: the IAM stack is rendered once, with the key that the administrator created.
SCENE_IAM_INPUTS = (
    "import sys\nfrom pathlib import Path\n"
    "from scripts.infrastructure.render_project_config import derive_environment_inputs, github_subject_input, load_configuration\n"
    "from scripts.infrastructure.render_project_config import load_preparation, write_or_check\n"
    "storage, iam = load_configuration(Path('.env'), sys.argv[1])\n"
    "iam |= github_subject_input(Path('.env'), Path('.'))\n"
    "write_or_check(Path('infra/iam/deployment.auto.tfvars.json'), {k: v for k, v in iam.items() if k != 'admin_profile'})\n"
    "preparation = derive_environment_inputs(load_preparation(storage['data_bucket_name']), iam, lambda _: None)\n"
    "write_or_check(Path('infra/iam/preparation.auto.tfvars.json'), preparation)\n"
)
READER = "role/example_reader"
# The statement that the policy of the bucket always holds.
TRANSPORT = {
    "Sid": "DenyInsecureTransport",
    "Effect": "Deny",
    "Principal": "*",
    "Action": "s3:*",
    "Resource": [f"arn:aws:s3:::{BUCKET}", f"arn:aws:s3:::{BUCKET}/*"],
    "Condition": {"Bool": {"aws:SecureTransport": "false"}},
}
DELIVERY_BOUNDARIES = {"code_staging", "delivery", "deploy"}
LOGS_BUCKET = f"{BUCKET}-logs"
# The tags that every resource of the storage stack keeps. The applied configuration also set RETIRED_TAGS on the bucket.
KEPT_TAGS = {"Project": PROJECT, "Environment": "dev"}
STEP_SECONDS = 600
KEY_TYPES = ("aws_kms_key", "aws_kms_alias")
LOG_RULES = ("expire_access_logs", "clear_access_log_delete_markers")
# The resources of the separate logging bucket that the live storage state still holds and the stack no longer declares.
OLD_LOGGING = (
    "aws_s3_bucket",
    "aws_s3_bucket_ownership_controls",
    "aws_s3_bucket_public_access_block",
    "aws_s3_bucket_server_side_encryption_configuration",
    "aws_s3_bucket_lifecycle_configuration",
    "aws_s3_bucket_policy",
)
BINDING = "job_memory_mib=23552 usable_memory_mib=30720 system_reserve_mib=2048 service_reservations_mib=5120"


def services_need(variable: str) -> list[str]:
    """Every name that the validations of the services stack ask for in one of its map inputs."""
    lines = (ROOT / "infra/services/variables.tf").read_text(encoding="utf-8").splitlines()
    return sorted({name for line in lines if f"contains(keys(var.{variable})" in line for name in re.findall(r'"([a-z_]+)"', line)})


# The IAM resources that a running host has already, and the fields that AWS fills in and a plan leaves open on the resources that the IAM state holds.
HOST_IAM = ("aws_iam_role.ecs_host", "aws_iam_instance_profile.ecs_host")
FILLED_IN: dict[str, dict[str, Any]] = {
    "aws_autoscaling_group": {"availability_zones": [], "load_balancers": [], "target_group_arns": []},
    "aws_iam_role": {"managed_policy_arns": []},
    "aws_launch_template": {"default_version": 1, "id": "lt-0123456789abcdef0", "latest_version": 1},
    "aws_network_interface": {
        name: [] for name in ("ipv4_prefixes", "ipv6_address_list", "ipv6_addresses", "ipv6_prefixes", "private_ip_list", "private_ips", "security_groups")
    },
    "aws_route_table": {"propagating_vgws": [], "route": []},
    "aws_security_group": {"egress": [], "ingress": []},
    "aws_ssm_document": {"parameter": [], "platform_types": []},
}
STAND_IN_OUTPUTS: dict[str, dict[str, Any]] = {
    "platform": {
        **SERVICES_FOUNDATION,
        "project_tag": PROJECT,
        "log_group_names": {name: f"/example_platform/{name}" for name in services_need("log_group_names")},
        "ecr_repository_urls": {name: f"{ACCOUNT}.dkr.ecr.us-west-2.amazonaws.com/example_platform/{name}" for name in services_need("image_digests")},
        "alerts_topic_arn": f"arn:aws:sns:us-west-2:{ACCOUNT}:{PROJECT}_alerts_dev",
    },
    "services": {"host_capacity_binding": BINDING},
    "alerts": {},
}
# The one S3 command of the stand-in for the AWS CLI: delete-bucket with exactly the options that the guide writes, sent to the stand-in bucket with botocore,
# the library of the AWS CLI. A refusal ends as the AWS CLI ends it, with the error code in its message.
DELETE_BUCKET = """if arguments[:2] == ["s3api", "delete-bucket"]:
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError

    options = dict(zip(arguments[2::2], arguments[3::2]))
    if len(arguments) != 10 or sorted(options) != ["--bucket", "--expected-bucket-owner", "--profile", "--region"]:
        sys.exit("the stand-in takes delete-bucket only with --bucket, --expected-bucket-owner, --region and --profile")
    session = boto3.Session(profile_name=options["--profile"], region_name=options["--region"])
    try:
        session.client("s3", config=Config(s3={"addressing_style": "path"})).delete_bucket(
            Bucket=options["--bucket"], ExpectedBucketOwner=options["--expected-bucket-owner"]
        )
    except ClientError as error:
        sys.exit(f"An error occurred ({error.response['Error']['Code']}) when calling the DeleteBucket operation")
    sys.exit(0)
"""
TERRAFORM = """#!/bin/bash
# Real Terraform; a plan takes no refresh, and every call is logged.
printf '%s\\n' "$*" >> "{log}"
for argument in "$@"; do
  if [[ "$argument" == plan ]]; then exec "{terraform}" "$@" -refresh=false; fi
done
exec "{terraform}" "$@"
"""


class OwnerCheckout:
    """The scratch checkout of one run, with its stand-in bucket and the commands of the owner."""

    def __init__(self, root: Path, bucket: StateBucket) -> None:
        self.root, self.bucket = root, bucket
        self.log = root / "terraform_calls.log"
        ignored = shutil.ignore_patterns("__pycache__", ".terraform", "*.tfstate*", "*.auto.tfvars*", "backend.tf")
        for name in ("scripts", "orchestration", "infra", "config", "data_contracts"):
            shutil.copytree(ROOT / name, root / name, ignore=ignored)
        # The order starts with no service on the key: a service joins the preparation file after the applied stage that the record names.
        preparation = root / "config/aws/iam_preparation.json"
        preparation.write_text(json.dumps({**json.loads(preparation.read_text(encoding="utf-8")), "data_key_services": []}, indent=2) + "\n", encoding="utf-8")
        (root / ".env").write_text(
            f"AWS_REGION=us-west-2\nAWS_PROFILE={PROJECT_PROFILE}\nAWS_ACCOUNT_ID={ACCOUNT}\nPROJECT_NAME={PROJECT}\nS3_BUCKET={BUCKET}\nENVIRONMENT=dev\n"
            f"GITHUB_REPOSITORY={REPOSITORY}\n",
            encoding="utf-8",
        )
        home, tools, python = root / "home", root / "tools", root / ".venv/bin/python"
        for folder in (home, tools, python.parent):
            folder.mkdir(parents=True)
        profiles = dict(zip(KEYS, (PROJECT_PROFILE, ADMIN_PROFILE), strict=True))
        (home / "credentials").write_text(
            "".join(f"[{profile}]\naws_access_key_id={key}\naws_secret_access_key=stand-in\n" for key, profile in profiles.items()), encoding="utf-8"
        )
        (home / "config").write_text("".join(f"[profile {profile}]\nregion=us-west-2\n" for profile in profiles.values()), encoding="utf-8")
        mirror = ROOT / "infra/.terraform/providers"
        if mirror.is_dir():
            source = f'provider_installation {{\n  filesystem_mirror {{\n    path = "{mirror.resolve()}"\n  }}\n}}\n'
            (home / ".terraformrc").write_text(source, encoding="utf-8")
        # The identity call of each profile: the administrator profile signs in as the administrator, every other profile as the project user.
        callers = {
            profile: {"Account": ACCOUNT, "Arn": IDENTITIES["administrator" if profile == ADMIN_PROFILE else "project"][1]} for profile in profiles.values()
        }
        caller = (
            f"#!{sys.executable}\nimport json, sys\narguments = sys.argv[1:]\ncallers = {callers!r}\n{DELETE_BUCKET}"
            "profile = arguments[arguments.index('--profile') + 1] if '--profile' in arguments else None\n"
            f"sys.stdout.write(json.dumps(callers.get(profile, callers[{PROJECT_PROFILE!r}])))\n"
        )
        for path, text in (
            (tools / "terraform", TERRAFORM.format(log=self.log, terraform=shutil.which("terraform"))),
            (tools / "aws", caller),
            (python, f'#!/bin/sh\nexec "{sys.executable}" "$@"\n'),
        ):
            path.write_text(text, encoding="utf-8")
            path.chmod(0o755)
        write_gh(tools)
        self.run("git", "init", "-q")
        self.run("git", "config", "remote.origin.url", ORIGIN)

    def environment(self) -> dict[str, str]:
        services = ("S3", "S3_CONTROL", "STS", "SSM", "EC2", "IAM")
        # The proxy is the stand-in too, which refuses every host. So a call to a service that is not in the list fails the case and never reaches AWS.
        return {
            **dict.fromkeys(("HTTP_PROXY", "HTTPS_PROXY"), self.bucket.endpoint),
            "NO_PROXY": "127.0.0.1,registry.terraform.io,releases.hashicorp.com",
            "CHECKPOINT_DISABLE": "1",
            **{f"AWS_ENDPOINT_URL_{name}": self.bucket.endpoint for name in services},
            "PATH": f"{self.root / 'tools'}:{os.environ['PATH']}",
            "HOME": str(self.root / "home"),
            "AWS_CONFIG_FILE": str(self.root / "home/config"),
            "AWS_SHARED_CREDENTIALS_FILE": str(self.root / "home/credentials"),
            "AWS_EC2_METADATA_DISABLED": "true",
            "PYTHONDONTWRITEBYTECODE": "1",
        }

    def run(self, program: str, *arguments: str, answers: str = "") -> tuple[int, str]:
        """One command of the owner from the checkout's root, with the typed answers on its input."""
        (self.root / "answers.txt").write_text(answers, encoding="utf-8")
        words = " ".join(shlex.quote(word) for word in (program, *arguments))
        (self.root / "owner_command.sh").write_text(f"#!/bin/bash\nexec {words} < answers.txt\n", encoding="utf-8")
        result = run_command("bash", ["owner_command.sh"], cwd=self.root, env=self.environment(), timeout=STEP_SECONDS, own_session=True)
        return result.returncode, result.stdout + result.stderr

    def needed(self, program: str, *arguments: str) -> str:
        """A command that prepares the scene: its failure is a defect of the scene, not a finding."""
        code, output = self.run(program, *arguments)
        if code:
            raise RuntimeError(f"preparing the owner order failed: {arguments[:3]}: {output[-900:]}")
        return output

    def approve(self, record: str, field: str, principal: str) -> None:
        """A verified record of a principal that the owner approved earlier."""
        path = self.root / "plans" / record
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({field: [principal], "deployment": load_deployment(self.root).digest, "status": "verified"}) + "\n", encoding="utf-8")

    def built_in_state(self, stack: str) -> None:
        """A real Terraform state of one built-in resource, with the outputs of the stack that other renders read. The roots of ``STAND_IN_OUTPUTS`` then hold
        that resource, the outputs and their own variables; the other roots keep their real configuration."""
        folder, made = self.root / "infra" / stack, self.root / f"made_{stack}"
        made.mkdir()
        outputs = "".join(f"output {json.dumps(name)} {{\n  value = {json.dumps(value)}\n}}\n\n" for name, value in STAND_IN_OUTPUTS.get(stack, {}).items())
        text = f'terraform {{\n  required_version = "~> 1.16.1"\n}}\n\nresource "terraform_data" "applied" {{\n  input = "{stack}"\n}}\n\n{outputs}'
        (made / "main.tf").write_text(text, encoding="utf-8")
        self.needed("terraform", f"-chdir={made}", "init", "-input=false")
        self.needed("terraform", f"-chdir={made}", "apply", "-auto-approve", "-input=false")
        shutil.copy2(made / "terraform.tfstate", folder / "terraform.tfstate")
        if stack in STAND_IN_OUTPUTS:
            blocks = "".join(f"variable {json.dumps(name)} {{\n{body}\n}}\n\n" for name, body in stack_variables(folder).items())
            for path in folder.glob("*.tf"):
                path.unlink()
            (folder / ".terraform.lock.hcl").unlink(missing_ok=True)
            (folder / "main.tf").write_text(text, encoding="utf-8")
            (folder / "variables.tf").write_text(blocks, encoding="utf-8")
        self.needed("terraform", f"-chdir={folder}", "init", "-input=false")

    def live_storage_state(self) -> None:
        """The state of the applied storage stack before the key, from a plan of the real root: each planned value with the parts that came after the applied
        version taken out (the key, the statements and the rules of the log prefix), and the separate logging bucket."""
        folder = self.root / "infra"
        inputs = {
            "aws_profile": PROJECT_PROFILE,
            "aws_region": "us-west-2",
            "environment": "dev",
            "project_name": PROJECT,
            "data_bucket_name": BUCKET,
            "expected_account_id": ACCOUNT,
            "data_key_writes_required": False,
            "access_logging_enabled": True,
            "access_logging_reader_principals": [READER],
            "github_oidc_subject_prefix": ANSWER["sub_claim_prefix"],
        }
        tfvars, saved = folder / "scene.auto.tfvars.json", self.root / "scene.tfplan"
        tfvars.write_text(json.dumps(inputs), encoding="utf-8")
        self.needed("terraform", f"-chdir={folder}", "init", "-input=false", "-lockfile=readonly")

        def planned() -> dict[str, Any]:
            self.needed("terraform", f"-chdir={folder}", "plan", "-input=false", "-out", str(saved))
            return json.loads(self.needed("terraform", f"-chdir={folder}", "show", "-json", str(saved)))["planned_values"]

        resources = [live_resource(item) for item in planned()["root_module"]["resources"] if item["type"] not in KEY_TYPES]
        write_state(folder, resources, {})
        # The bucket is in the state now, so this plan knows every output.
        outputs = planned()["outputs"]
        logs = {"bucket": LOGS_BUCKET, "id": LOGS_BUCKET, "arn": f"arn:aws:s3:::{LOGS_BUCKET}", "region": "us-west-2"}
        for kind in OLD_LOGGING:
            attributes = logs if kind == "aws_s3_bucket" else {name: logs[name] for name in ("bucket", "id", "region")}
            resources.append(state_resource(kind, "logs", 0, 0, attributes))
        write_state(
            folder, resources, {name: {"value": item["value"], "type": item["type"]} for name, item in outputs.items() if not name.startswith("data_key_")}
        )
        tfvars.unlink()
        saved.unlink()

    def live_iam_state(self) -> None:
        """The state of the applied IAM stack before its role step, from plans of the real root with the inputs of SCENE_IAM_INPUTS: every resource that is no
        part of IAM, and the role and profile of the running host. Each round knows the identifiers that the round before it wrote, until the plan only
        creates IAM resources."""
        folder, saved = self.root / "infra/iam", self.root / "scene.tfplan"
        self.needed("terraform", f"-chdir={folder}", "init", "-input=false", "-lockfile=readonly")
        for _ in range(6):
            self.needed(".venv/bin/python", "-c", SCENE_IAM_INPUTS, ADMIN_PROFILE)
            self.needed("terraform", f"-chdir={folder}", "plan", "-input=false", "-no-color", f"-var=admin_profile={ADMIN_PROFILE}", "-out", str(saved))
            plan = json.loads(self.needed("terraform", f"-chdir={folder}", "show", "-json", str(saved)))
            saved.unlink()
            pending = [item["address"] for item in plan["resource_changes"] if lives_already(item) and item["change"]["actions"] != ["no-op"]]
            if not pending:
                break
            write_state(folder, [live_iam_resource(item) for item in plan["planned_values"]["root_module"]["resources"] if lives_already(item)], {})
        else:
            raise RuntimeError(f"preparing the IAM state failed: the plan still changes {pending}")
        # The document as Terraform itself writes it, with the instances of one resource together.
        (folder / "terraform.tfstate").write_text(self.needed("terraform", f"-chdir={folder}", "state", "pull"), encoding="utf-8")
        host = next(item["values"] for item in plan["planned_values"]["root_module"]["resources"] if item["address"] == HOST_IAM[0])
        fields = {"RoleName": "name", "Path": "path", "Description": "description", "MaxSessionDuration": "max_session_duration"}
        fields |= {"PermissionsBoundary": "permissions_boundary", "AssumeRolePolicyDocument": "assume_role_policy"}
        self.bucket.iam_roles[host["name"]] = IamRole({name: str(host[key]) for name, key in fields.items() if host.get(key) is not None})


def write_state(folder: Path, resources: list[dict[str, Any]], outputs: dict[str, Any]) -> None:
    state = {"version": 4, "terraform_version": "1.16.4", "serial": 7, "lineage": "0e0f9a36-5f0e-4c5e-9f57-3a7c2f1b9d10", "outputs": outputs}
    (folder / "terraform.tfstate").write_text(json.dumps({**state, "resources": resources, "check_results": None}, indent=2) + "\n", encoding="utf-8")


def lives_already(item: dict[str, Any]) -> bool:
    return item["mode"] == "managed" and (not item["type"].startswith("aws_iam_") or item["address"] in HOST_IAM)


def live_iam_resource(item: dict[str, Any]) -> dict[str, Any]:
    """A planned resource of the IAM stack as the state holds it, with made-up identifiers where AWS gives one."""
    kind, values = item["type"], item["values"]
    name = values.get("name") or "_".join(str(part) for part in (kind.removeprefix("aws_"), item["name"], item.get("index", "")) if part != "")
    identity = f"{kind.removeprefix('aws_iam_').replace('_', '-')}{values.get('path') or '/'}{name}"
    arn = f"arn:aws:iam::{ACCOUNT}:{identity}" if kind.startswith("aws_iam_") else f"arn:aws:{kind}:::{name}"
    return state_resource(kind, item["name"], item["schema_version"], item.get("index"), {"id": name, "arn": arn, **FILLED_IN.get(kind, {}), **values})


def state_resource(kind: str, name: str, schema: int, index: int | str | None, attributes: dict[str, Any]) -> dict[str, Any]:
    instance: dict[str, Any] = {
        "schema_version": schema,
        "attributes": attributes,
        "sensitive_attributes": [],
        **({} if index is None else {"index_key": index}),
    }
    provider = 'provider["registry.terraform.io/hashicorp/aws"]'
    return {"mode": "managed", "type": kind, "name": name, "provider": provider, "instances": [instance]}


def live_resource(item: dict[str, Any]) -> dict[str, Any]:
    """A planned resource of the storage stack as the live state holds it."""
    values = {"id": BUCKET, **item["values"]}
    if item["type"] == "aws_s3_bucket":
        # The bucket itself named the last retired tag. The other one came from the provider.
        own = dict(list(RETIRED_TAGS.items())[-1:])
        values |= {"arn": f"arn:aws:s3:::{BUCKET}", "bucket": BUCKET, "tags": own, "tags_all": {**KEPT_TAGS, **RETIRED_TAGS}}
    if item["type"] != "aws_s3_bucket":
        values["bucket"] = BUCKET
    if item["type"] == "aws_s3_bucket_policy":
        values["policy"] = json.dumps({"Statement": [TRANSPORT], "Version": "2012-10-17"}, sort_keys=True)
    if item["type"] == "aws_s3_bucket_lifecycle_configuration":
        values["rule"] = [rule for rule in values["rule"] if rule["id"] not in LOG_RULES]
        # The provider writes an empty owner after a create, where a plan holds null.
        values["expected_bucket_owner"] = ""
    if item["type"] == "aws_s3_bucket_logging":
        values["target_bucket"] = LOGS_BUCKET
    return state_resource(item["type"], item["name"], item["schema_version"], item.get("index"), values)


def detach_command() -> list[str]:
    """The state detach of the separate logging bucket as the guide writes it."""
    found = re.search(r"`(terraform -chdir=infra state rm [^`]+)`", GUIDE.read_text(encoding="utf-8"))
    if found is None:
        raise RuntimeError("the guide names no state detach of the separate logging bucket")
    return [word.strip("'") for word in found.group(1).split()]


def storage_commands(saved: str) -> list[list[str]]:
    """The wrapper calls that the guide writes between the detach and the prefix sheet, with ``saved`` as the saved plan."""
    order = GUIDE.read_text(encoding="utf-8").partition("\n## Owner order\n")[2].partition("\n### Steps\n")[2].partition("state_prefix_apply.sh")[0]
    calls = re.findall(r"`(bash scripts/infrastructure/terraform\.sh [^`]+)`", order)
    return [[saved if word == "SAVED" else word for word in re.sub(r"<[^>]+>", "SAVED", call).split()] for call in calls]


def storage_brought_to_this_code(owner: OwnerCheckout, expect: Callable[[bool, str], None]) -> None:
    """The step of the guide before the prefix sheet: its plan only takes the retired tags off the bucket, its apply does that, and a second plan is empty."""
    saved = str(owner.root / "plans/storage_tags.tfplan")
    commands = storage_commands(saved)
    if [command[2:4] for command in commands] != [["--before-data-key", "plan"], ["--before-data-key", "apply"]]:
        expect(False, f"the guide plans and applies the storage stack before the prefix sheet: {commands}")
        return
    plan, apply = commands
    code, output = owner.run(*plan)
    expect(code == 0, f"the storage plan before the prefix sheet: exit {code}: {output[-1500:]}")
    if code:
        return
    document = json.loads(owner.needed("terraform", "-chdir=infra", "show", "-json", saved))
    changes = {item["address"]: item["change"] for item in document["resource_changes"] if item["change"]["actions"] not in (["no-op"], ["read"])}
    outputs = [name for name, change in document.get("output_changes", {}).items() if change["actions"] != ["no-op"]]
    bucket = changes.get("aws_s3_bucket.data", {"actions": [], "before": {}, "after": {}})
    before, after = ({name: value for name, value in bucket[side].items() if name not in ("tags", "tags_all")} for side in ("before", "after"))
    expect(
        list(changes) == ["aws_s3_bucket.data"] and bucket["actions"] == ["update"] and before == after and not outputs,
        f"the storage plan before the prefix sheet updates the bucket in place and nothing else: {sorted(changes)}, {bucket['actions']}, outputs {outputs}",
    )
    expect(bucket["after"].get("tags_all") == KEPT_TAGS, f"the plan takes only the retired tags off the bucket: {bucket['after'].get('tags_all')}")
    code, output = owner.run(*apply)
    expect(code == 0 and owner.bucket.tags == KEPT_TAGS, f"the storage apply before the prefix sheet: exit {code}, tags {owner.bucket.tags}: {output[-1500:]}")
    code, output = owner.run(*plan)
    expect(code == 0 and "No changes." in output, f"the second storage plan holds no change: exit {code}: {output[-900:]}")


def missing_principals(output: str, bucket: StateBucket) -> tuple[set[str], set[str]]:
    """Every principal that the key policy names, read from the policy that ``review-key`` printed in the closed form of ``parse_policy``, and those of them
    that the stand-in does not hold. Both are whole ARNs. A statement whose principal is no AWS identity is named whole, and a policy outside the closed form
    (an empty principal list, a principal that is no string or a list of strings among them) is named whole, so each counts as missing."""
    _, _, text = output.partition("key policy of the saved plan:\n")
    try:
        end = json.JSONDecoder().raw_decode(text)[1]
        statements = parse_policy(text[:end], "resource")
    except ValueError as error:
        return {f"a key policy outside the closed form: {error}"}, {f"a key policy outside the closed form: {error}"}
    named: set[str] = set()
    for statement in statements:
        if not isinstance(statement.principal, dict) or set(statement.principal) != {"AWS"}:
            named.add(f"statement {statement.sid}: principal {statement.principal}")
            continue
        named |= set(statement.principal["AWS"])
    return named, named - bucket.iam_principals()


def refusal_problems(bucket: StateBucket) -> list[str]:
    """Every request that the stand-ins refused, one line each."""
    return [f"{seen.role} {seen.method} {' '.join(seen.query)} {seen.key} {seen.status}: {reason}" for seen, reason in bucket.refusals()]


def owner_order(work: Path, problems: list[str], faults: Faults | None = None) -> None:
    """The owner order of the guide from the live storage state to the five moved project stacks, the IAM move and the IAM plan each refused before the key,
    the check of the detach, and the administrator's plan and review of the key, each step as the guide writes it and each expected to finish or to be refused
    as it says. It fails unless the stand-ins refused no request on the way, also one that Terraform sent again or a client ignored. ``faults`` switches faults
    of the stand-in on for a case."""

    def expect(condition: bool, text: str) -> None:
        if not condition:
            problems.append(f"owner order: {text}")

    root = work / ("owner_order" if faults is None else "owner_order_faults")
    root.mkdir()
    with StateBucket(KEYS, IDENTITIES) as bucket:
        bucket.faults = faults or bucket.faults
        try:
            steps(root, bucket, expect)
        finally:
            refused = refusal_problems(bucket)
            expect(not refused, f"the stand-ins refused no request: {refused}")


def steps(root: Path, bucket: StateBucket, expect: Callable[[bool, str], None]) -> None:
    """The steps of ``owner_order`` against one stand-in."""
    owner = OwnerCheckout(root.resolve(), bucket)
    for stack in ("platform", "services", "alerts", "jobs"):
        owner.built_in_state(stack)
    owner.live_storage_state()
    owner.live_iam_state()
    bucket.iam_boundaries |= bootstrap_boundaries()
    host_roles = {role.arn for role in bucket.iam_roles.values()}
    owner.approve("access_logging/access_logging.json", "access_logging_reader_principals", READER)
    names = {repository for group in JOB_IMAGES.values() for repository in group.values()} | {*services_need("image_digests")}
    images = {"image_digests": {name: "sha256:" + "a" * 64 for name in sorted(names)}}
    (owner.root / "infra/services/images.auto.tfvars.json").write_text(json.dumps(images), encoding="utf-8")

    code, output = owner.run(*detach_command())
    removed = re.findall(r"^Removed (\S+)$", output, re.MULTILINE)
    expect(code == 0 and sorted(removed) == sorted(f"{kind}.logs[0]" for kind in OLD_LOGGING), f"the detach of the old logging bucket: exit {code}: {output}")
    sheet = "scripts/infrastructure/owner/state_prefix_apply.sh"
    bucket.tags = {**KEPT_TAGS, **RETIRED_TAGS}
    code, output = prefix_sheet(owner, sheet)
    refused = code != 0 and "plan shape: refused (aws_s3_bucket.data: update)" in output and bucket.lifecycle_document is None
    expect(refused, f"the prefix sheet refuses a bucket that still carries the retired tags: exit {code}: {output[-900:]}")
    storage_brought_to_this_code(owner, expect)
    # The question names the plan's SHA-256, so the answer comes from the approval that the sheet wrote.
    code, output = prefix_sheet(owner, sheet)
    expect(code == 0 and "check: ok" in output, f"{sheet}: exit {code}: {output[-1500:]}")
    user, administrator = IDENTITIES["project"][1], IDENTITIES["administrator"][1]
    document = expected_document(BUCKET, user, administrator)
    wanted = {**document, "Statement": sorted(document["Statement"], key=itemgetter("Sid"))}
    held = bucket.policy if isinstance(bucket.policy, dict) else {}
    live = {**held, "Statement": sorted(held.get("Statement", []), key=lambda item: str(item.get("Sid")))}
    # Whole statements and no other, so no write is denied for its encryption before the key.
    expect(normal(live) == normal(wanted), f"the live policy holds exactly the transport deny and the state and saved-plan statements: {live}")
    if code:
        return
    code, output = owner.run(".venv/bin/python", "-m", "scripts.infrastructure.data_key_cutover", "record", "pre-key")
    expect(code == 0, f"record pre-key: exit {code}: {output[-900:]}")
    for stack in ("storage", "alerts", "jobs", "platform", "services"):
        code, output = owner.run("bash", "scripts/infrastructure/owner/state_migration.sh", stack, answers="migrate\n")
        expect(code == 0 and "verify: equal" in output and "plans: equal" in output, f"state_migration.sh {stack}: exit {code}: {output[-1500:]}")
    # Design 3: the IAM stack is rendered once, with the key, so it neither moves nor plans before the administrator created the key.
    code, output = owner.run("bash", "scripts/infrastructure/owner/state_migration.sh", "iam", answers="migrate\n")
    expect(
        code != 0 and "plan before: the plan could not be read" in output and "terraform_state/iam/terraform.tfstate" not in bucket.objects,
        f"state_migration.sh iam before the key stops at its plan, which needs the key: exit {code}: {output[-1500:]}",
    )
    moved = {name for name in bucket.objects if name.startswith("terraform_state/")}
    stacks = ("storage", "alerts", "jobs", "platform", "services")
    expect(
        moved == {f"terraform_state/{stack}/terraform.tfstate" for stack in stacks},
        f"the bucket holds the five project stacks' states and no lock: {sorted(moved)}",
    )
    changes = {stack: (owner.root / f"plans/state_migration/{stack}_after.changes.txt") for stack in ("storage", "jobs")}
    lines = {stack: path.read_text(encoding="utf-8").splitlines() if path.is_file() else ["missing"] for stack, path in changes.items()}
    expect(lines["storage"] == [], f"the storage plan before the key holds no change: {lines['storage']}")
    expect(len(lines["jobs"]) > 5, f"the jobs plan is the one of the real stack: {len(lines['jobs'])}")
    backends = [f"infra/{folder}backend.tf" for folder in ("", "alerts/", "jobs/", "platform/", "services/")]
    code, output = owner.run("git", "add", "--", *backends)
    expect(code == 0, f"the five backend files are there to commit: exit {code}: {output[-900:]}")
    wrapper = "scripts/infrastructure/terraform.sh"
    roles_plan = str(owner.root / "plans/roles.tfplan")
    for options in (IAM_OPTIONS, (*IAM_OPTIONS, "--before-data-key")):
        code, output = owner.run("bash", wrapper, *options, "plan", "-no-color", "-out", roles_plan)
        expect(
            code == 2 and not Path(roles_plan).exists(), f"no IAM plan before the key ({' '.join(options[3:]) or 'no option'}): exit {code}: {output[-900:]}"
        )
    expect({role.arn for role in bucket.iam_roles.values()} == host_roles, "no role is created before the key")
    code, output = owner.run("terraform", "-chdir=infra", "state", "list")
    listed = output.splitlines()
    left = [line for line in listed if line.split("[")[0] in {f"{kind}.logs" for kind in OLD_LOGGING}]
    expect(
        code == 0 and "aws_s3_bucket.data" in listed and not left,
        f"the state list shows the bucket and none of the six: exit {code}: {left}: {output[-900:]}",
    )
    saved = str(owner.root / "plans/key.tfplan")
    targets = ("-target=aws_kms_key.data", "-target=aws_kms_alias.data")
    admin_options = ("--admin-profile", ADMIN_PROFILE)
    # The one argument list that the wrapper takes for this plan has no -no-color, so the plan's summary is read without its color codes.
    code, output = owner.run("bash", wrapper, *admin_options, "--data-key-cutover", "plan", *targets, "-out", saved)
    plain = re.sub(r"\x1b\[[0-9;]*m", "", output)
    expect(code == 0 and "Plan: 2 to add, 0 to change, 0 to destroy" in plain, f"the administrator's plan of the key on its own: exit {code}: {plain[-1500:]}")
    code, output = owner.run("bash", wrapper, "review-key", saved)
    expect(code == 2 and "key policy of the saved plan" not in output, f"the project profile is refused the review of the key: exit {code}: {output[-900:]}")
    code, output = owner.run("bash", wrapper, *admin_options, "review-key", saved)
    expect(code == 0, f"review-key by the administrator of the plan that the real provider made: exit {code}: {output[-1500:]}")
    named, missing = missing_principals(output, bucket)
    user, admin = IDENTITIES["project"][1], IDENTITIES["administrator"][1]
    expect(
        named == {f"arn:aws:iam::{ACCOUNT}:root", user, admin} and not missing,
        f"the first key policy names the account root, the project user and the administrator, each live: {sorted(named)}, missing {sorted(missing)}",
    )


TASKS_TRUST: dict[str, Any] = {
    "Version": "2012-10-17",
    "Statement": [{"Effect": "Allow", "Action": "sts:AssumeRole", "Principal": {"Service": "ecs-tasks.amazonaws.com"}}],
}
GRANT: dict[str, Any] = {"Version": "2012-10-17", "Statement": [{"Sid": "ReadLogs", "Effect": "Allow", "Action": "logs:GetLogEvents", "Resource": "*"}]}
OTHER_ACCOUNT = "2" * 12


def stand_in_client(service: Any, bucket: StateBucket, identity: str = "administrator") -> Any:
    """A real client of the stand-in with the key of one identity. It sends every value as given, so the stand-in itself judges it."""
    key = next(key for key, name in KEYS.items() if name == identity)
    config = Config(retries={"total_max_attempts": 1}, parameter_validation=False)
    return boto3.client(service, region_name="us-west-2", endpoint_url=bucket.endpoint, aws_access_key_id=key, aws_secret_access_key=key, config=config)


def changed(document: dict[str, Any], **fields: Any) -> str:
    """The document with the given fields of its one statement replaced, or taken out where the value is ``None``."""
    statement = {name: value for name, value in {**document["Statement"][0], **fields}.items() if value is not None}
    return json.dumps({**document, "Statement": [statement]})


def iam_stand_in(problems: list[str]) -> None:
    """The IAM stand-in refuses what the service refuses in a role plan and every call or field that it does not model, stores nothing of a refused call and
    reads each accepted call back whole."""
    trust, grant, tags = json.dumps(TASKS_TRUST), json.dumps(GRANT), [{"Key": "Project", "Value": PROJECT}, {"Key": "Environment", "Value": "dev"}]
    root, boundary = f"arn:aws:iam::{ACCOUNT}", f"arn:aws:iam::{ACCOUNT}:policy/{PROJECT}_dev_role_boundary"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        bucket.iam_boundaries |= bootstrap_boundaries()
        iam, project = stand_in_client("iam", bucket), stand_in_client("iam", bucket, "project")

        def outcome(client: Any, call: str, fields: dict[str, Any]) -> str:
            try:
                getattr(client, call)(**fields)
            except ClientError as error:
                return str(error.response["Error"]["Code"])
            return "accepted"

        def answer(call: str, **fields: Any) -> dict[str, Any]:
            try:
                return dict(getattr(iam, call)(**fields))
            except ClientError as error:
                problems.append(f"IAM stand-in: a valid {call} is refused: {error}")
                return {}

        role = {
            "RoleName": "example_task",
            "Path": "/jobs/",
            "Description": "Reads <logs> & writes nothing",
            "MaxSessionDuration": 7200,
            "PermissionsBoundary": boundary,
            "AssumeRolePolicyDocument": trust,
            "Tags": tags,
        }
        policy = {"PolicyName": "example_policy", "Path": "/jobs/", "Description": "Logs & more", "PolicyDocument": grant, "Tags": tags}
        policy_arn, provider_arn = f"{root}:policy/jobs/example_policy", f"{root}:oidc-provider/issuer.example.com/path"
        provider = {
            "Url": "https://issuer.example.com/path",
            "ClientIDList": ["sts.amazonaws.com", "second.example.com"],
            "ThumbprintList": ["a" * 40],
            "Tags": tags,
        }
        answer("create_role", **role)
        answer("put_role_policy", RoleName="example_task", PolicyName="logs", PolicyDocument=grant)
        answer("create_policy", **policy)
        answer("attach_role_policy", RoleName="example_task", PolicyArn=policy_arn)
        answer("create_open_id_connect_provider", **provider)
        read_role, read_policy = answer("get_role", RoleName="example_task").get("Role", {}), answer("get_policy", PolicyArn=policy_arn).get("Policy", {})
        limit = {"PermissionsBoundaryType": "Policy", "PermissionsBoundaryArn": boundary}
        described = {name: value for name, value in policy.items() if name != "PolicyDocument"}
        for label, found, given in (
            ("role", read_role, {**role, "PermissionsBoundary": limit, "AssumeRolePolicyDocument": TASKS_TRUST, "Arn": f"{root}:role/jobs/example_task"}),
            ("inline policy", answer("get_role_policy", RoleName="example_task", PolicyName="logs"), {"PolicyDocument": GRANT}),
            ("list of inline policies", answer("list_role_policies", RoleName="example_task"), {"PolicyNames": ["logs"]}),
            ("policy", read_policy, {**described, "Arn": policy_arn, "AttachmentCount": 1}),
            ("policy document", answer("get_policy_version", PolicyArn=policy_arn, VersionId="v1").get("PolicyVersion", {}), {"Document": GRANT}),
            (
                "list of attached policies",
                answer("list_attached_role_policies", RoleName="example_task"),
                {"AttachedPolicies": [{"PolicyName": "example_policy", "PolicyArn": policy_arn}]},
            ),
            (
                "provider",
                answer("get_open_id_connect_provider", OpenIDConnectProviderArn=provider_arn),
                {**provider, "Url": "issuer.example.com/path"},
            ),
        ):
            if different := {name: found.get(name) for name, value in given.items() if found.get(name) != value}:
                problems.append(f"IAM stand-in: the {label} reads back changed: {different}")
        for number in range(10):
            answer("create_policy", PolicyName=f"extra_{number}", PolicyDocument=grant)
        for number in range(9):
            answer("attach_role_policy", RoleName="example_task", PolicyArn=f"{root}:policy/extra_{number}")
        answer("create_role", RoleName="full_task", AssumeRolePolicyDocument=trust)
        answer("put_role_policy", RoleName="full_task", PolicyName="large", PolicyDocument=changed(GRANT, Resource="arn:aws:s3:::" + "r" * 6000))
        held = copy.deepcopy((bucket.iam_roles, bucket.iam_policies, bucket.iam_providers))
        other, inline, full = {**role, "RoleName": "other_task"}, {"RoleName": "example_task", "PolicyName": "other"}, {"RoleName": "full_task"}
        project_arn = IDENTITIES["project"][1]
        issuer = {"Url": "https://other.example.com"}
        described_policy = {"PolicyName": "other", "PolicyDocument": grant}
        refusals: list[tuple[str, str, str, dict[str, Any]]] = [
            ("a boundary that nobody created", "NoSuchEntity", "create_role", {**other, "PermissionsBoundary": boundary.replace("_dev_", "_prod_")}),
            ("a boundary of another account", "NoSuchEntity", "create_role", {**other, "PermissionsBoundary": boundary.replace(ACCOUNT, OTHER_ACCOUNT)}),
            ("a role that exists", "EntityAlreadyExists", "create_role", role),
            ("a role that exists under another path", "EntityAlreadyExists", "create_role", {**role, "Path": "/"}),
            ("a role name that differs only in case", "EntityAlreadyExists", "create_role", {**role, "RoleName": "Example_Task"}),
            ("a role name of 65 characters", "ValidationError", "create_role", {**other, "RoleName": "r" * 65}),
            ("a role name with a slash", "ValidationError", "create_role", {**other, "RoleName": "jobs/other_task"}),
            ("a path with no closing slash", "ValidationError", "create_role", {**other, "Path": "/jobs"}),
            ("a path of 513 characters", "ValidationError", "create_role", {**other, "Path": f"/{'p' * 511}/"}),
            ("a description of 1001 characters", "ValidationError", "create_role", {**other, "Description": "d" * 1001}),
            ("a session under one hour", "ValidationError", "create_role", {**other, "MaxSessionDuration": 3599}),
            ("a session over twelve hours", "ValidationError", "create_role", {**other, "MaxSessionDuration": 43201}),
            ("a tag key written twice", "InvalidInput", "create_role", {**other, "Tags": [*tags, {"Key": "project", "Value": "x"}]}),
            ("a role with no trust document", "ValidationError", "create_role", {"RoleName": "other_task"}),
            ("a role of the project identity", "AccessDenied", "project create_role", other),
            *(
                (f"a trust document {label}", "MalformedPolicyDocument", "create_role", {**other, "AssumeRolePolicyDocument": text})
                for label, text in (
                    ("that is no JSON", "{"),
                    ("with no statement", json.dumps({**TASKS_TRUST, "Statement": []})),
                    ("with no version", json.dumps({"Statement": TASKS_TRUST["Statement"]})),
                    ("with another version", json.dumps({**TASKS_TRUST, "Version": "2008-10-17"})),
                    ("with no principal", changed(TASKS_TRUST, Principal=None)),
                    ("with an empty principal", changed(TASKS_TRUST, Principal={"AWS": []})),
                    ("with a resource", changed(TASKS_TRUST, Resource="*")),
                    ("with another effect", changed(TASKS_TRUST, Effect="allow")),
                    ("that allows the action of another service", changed(TASKS_TRUST, Action="s3:GetObject")),
                    ("for any principal", changed(TASKS_TRUST, Principal="*")),
                    ("for a user that does not exist", changed(TASKS_TRUST, Principal={"AWS": f"{root}:user/nobody"})),
                    ("for the user of another account", changed(TASKS_TRUST, Principal={"AWS": project_arn.replace(ACCOUNT, OTHER_ACCOUNT)})),
                    ("for a role without its path", changed(TASKS_TRUST, Principal={"AWS": [project_arn, f"{root}:role/example_task"]})),
                    ("for a provider that does not exist", changed(TASKS_TRUST, Principal={"Federated": provider_arn.removesuffix("/path")})),
                    ("for a service that no role uses", changed(TASKS_TRUST, Principal={"Service": "ecs-task.amazonaws.com"})),
                )
            ),
            (
                "a trust document over 2048 characters",
                "LimitExceeded",
                "create_role",
                {**other, "AssumeRolePolicyDocument": changed(TASKS_TRUST, Condition={"StringEquals": {"aws:SourceAccount": "1" * 2048}})},
            ),
            ("an inline policy on no role", "NoSuchEntity", "put_role_policy", {**inline, "RoleName": "nobody", "PolicyDocument": grant}),
            *(
                (f"an inline policy {label}", "MalformedPolicyDocument", "put_role_policy", {**inline, "PolicyDocument": text})
                for label, text in (
                    ("that is no JSON", "{"),
                    ("with a principal", changed(GRANT, Principal="*")),
                    ("with no resource", changed(GRANT, Resource=None)),
                    ("with no action", changed(GRANT, Action=None)),
                    ("with an empty action list", changed(GRANT, Action=[])),
                    ("with an underscore in a Sid", changed(GRANT, Sid="read_logs")),
                    ("with one Sid twice", json.dumps({**GRANT, "Statement": GRANT["Statement"] * 2})),
                    ("with a resource that is no ARN", changed(GRANT, Resource="example-bucket")),
                    ("with a field written twice", grant.replace('"Effect": "Allow"', '"Effect": "Deny", "Effect": "Allow"')),
                )
            ),
            ("an inline policy name of 129 characters", "ValidationError", "put_role_policy", {**inline, "PolicyName": "p" * 129, "PolicyDocument": grant}),
            (
                "inline policies over 10240 characters together",
                "LimitExceeded",
                "put_role_policy",
                {**full, "PolicyName": "second", "PolicyDocument": changed(GRANT, Resource="arn:aws:s3:::" + "r" * 6000)},
            ),
            ("the read of an inline policy that the role does not hold", "NoSuchEntity", "get_role_policy", inline),
            ("the read of no role", "NoSuchEntity", "get_role", {"RoleName": "nobody"}),
            ("a policy that exists", "EntityAlreadyExists", "create_policy", policy),
            ("a policy with the name of a boundary", "EntityAlreadyExists", "create_policy", {"PolicyName": boundary.split("/")[1], "PolicyDocument": grant}),
            (
                "a policy over 6144 characters",
                "LimitExceeded",
                "create_policy",
                {"PolicyName": "large", "PolicyDocument": changed(GRANT, Resource="arn:aws:s3:::" + "r" * 6144)},
            ),
            ("a policy that is no policy document", "MalformedPolicyDocument", "create_policy", {"PolicyName": "other", "PolicyDocument": "[]"}),
            ("a policy path with no slash", "ValidationError", "create_policy", {"PolicyName": "other", "Path": "jobs", "PolicyDocument": grant}),
            ("the read of a policy without its path", "NoSuchEntity", "get_policy", {"PolicyArn": f"{root}:policy/example_policy"}),
            ("the read of another policy version", "NoSuchEntity", "get_policy_version", {"PolicyArn": policy_arn, "VersionId": "v2"}),
            ("the attach of a policy without its path", "NoSuchEntity", "attach_role_policy", {**full, "PolicyArn": f"{root}:policy/example_policy"}),
            ("the attach of an unknown AWS policy", "NoSuchEntity", "attach_role_policy", {**full, "PolicyArn": "arn:aws:iam::aws:policy/NoSuchPolicy"}),
            ("an eleventh attached policy", "LimitExceeded", "attach_role_policy", {"RoleName": "example_task", "PolicyArn": f"{root}:policy/extra_9"}),
            ("a provider that exists", "EntityAlreadyExists", "create_open_id_connect_provider", provider),
            ("a provider without https", "ValidationError", "create_open_id_connect_provider", {"Url": "http://other.example.com"}),
            (
                "the read of no provider",
                "NoSuchEntity",
                "get_open_id_connect_provider",
                {"OpenIDConnectProviderArn": f"{root}:oidc-provider/other.example.com"},
            ),
            ("a path prefix", "NotModelled", "list_attached_role_policies", {"RoleName": "example_task", "PathPrefix": "/jobs/"}),
            ("a managed policy path with a character outside the model", "ValidationError", "create_policy", {**described_policy, "Path": "/jobs!/"}),
            ("51 role tags", "ValidationError", "create_role", {**other, "Tags": [{"Key": f"key{number}", "Value": "v"} for number in range(51)]}),
            ("an issuer with a query", "ValidationError", "create_open_id_connect_provider", {"Url": "https://other.example.com/path?audience=x"}),
            ("an audience of 256 characters", "ValidationError", "create_open_id_connect_provider", {**issuer, "ClientIDList": ["a" * 256]}),
            (
                "a trust document whose condition is false",
                "MalformedPolicyDocument",
                "create_role",
                {**other, "AssumeRolePolicyDocument": changed(TASKS_TRUST, Condition=False)},
            ),
            (
                "an inline policy whose condition is false",
                "MalformedPolicyDocument",
                "put_role_policy",
                {**inline, "PolicyDocument": changed(GRANT, Condition=False)},
            ),
            (
                "a managed policy whose condition is false",
                "MalformedPolicyDocument",
                "create_policy",
                {**described_policy, "PolicyDocument": changed(GRANT, Condition=False)},
            ),
            ("a page size", "NotModelled", "list_role_policies", {"RoleName": "example_task", "MaxItems": 1}),
            ("a call that is not modelled", "NotModelled", "tag_role", {"RoleName": "example_task", "Tags": tags}),
        ]
        for number, (label, code, call, fields) in enumerate(refusals):
            # A name of its own for each case, so a call that is wrongly accepted hides no later one.
            own = {name: f"{value}_{number}" if value in ("other_task", "other") else value for name, value in fields.items()}
            found = outcome(project if call.startswith("project ") else iam, call.removeprefix("project "), own)
            if found != code:
                problems.append(f"IAM stand-in: {label}: {found}, expected {code}")
        status, code, _ = raw_iam(
            bucket, [("Action", "CreateRole"), ("RoleName", "other_x"), ("RoleName.member.1", "other_y"), ("AssumeRolePolicyDocument", trust)]
        )
        if code != "ValidationError":
            problems.append(f"IAM stand-in: a role name given beside a list form of it: {status} {code}, expected ValidationError")
        if (bucket.iam_roles, bucket.iam_policies, bucket.iam_providers) != held:
            problems.append("IAM stand-in: a refused call changed what it holds")
        image = "/aws/service/ecs/optimized-ami/amazon-linux-2023/arm64/recommended/image_id"
        offers = {"LocationType": "availability-zone", "Filters": [{"Name": "instance-type", "Values": ["t4g.small"]}]}
        reads: list[tuple[str, str, str, str, dict[str, Any]]] = [
            ("the host image", "accepted", "ssm", "get_parameter", {"Name": image}),
            ("another parameter", "ParameterNotFound", "ssm", "get_parameter", {"Name": image.replace("arm64", "arm")}),
            ("the zones of an instance type", "accepted", "ec2", "describe_instance_type_offerings", offers),
            ("the regions of an instance type", "NotModelled", "ec2", "describe_instance_type_offerings", {**offers, "LocationType": "region"}),
            ("the offers of every type", "NotModelled", "ec2", "describe_instance_type_offerings", {"LocationType": "availability-zone"}),
        ]
        for label, code, service, call, fields in reads:
            found = outcome(stand_in_client(service, bucket), call, fields)
            if found != code:
                problems.append(f"IAM stand-in: the read of {label}: {found}, expected {code}")


def parallel_calls(problems: list[str]) -> None:
    """The stand-in takes every one of many connections that open at once. Terraform resends a create whose connection is lost, and a create that the stand-in
    handled before the loss is then refused as existing."""
    callers, rounds = 40, 5
    with StateBucket(KEYS, IDENTITIES) as bucket:
        address, gate = urlsplit(bucket.endpoint).netloc, Barrier(callers)

        def call(_: int) -> int:
            lost = 0
            for _round in range(rounds):
                gate.wait(timeout=30)
                connection = HTTPConnection(address, timeout=30)
                try:
                    connection.request("GET", f"/{BUCKET}?versioning")
                    connection.getresponse().read()
                except OSError:
                    lost += 1
                finally:
                    connection.close()
            return lost

        with ThreadPoolExecutor(callers) as pool:
            lost = sum(pool.map(call, range(callers)))
    if lost:
        problems.append(f"IAM stand-in: {lost} of {callers * rounds} parallel connections are lost")


def key_policy_principals(problems: list[str]) -> None:
    """The comparison of the printed key policy with the principals that exist takes whole identifiers: one that differs in one part counts as missing."""
    trust, root = json.dumps(TASKS_TRUST), f"arn:aws:iam::{ACCOUNT}:root"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        iam = stand_in_client("iam", bucket)
        for name, path in (("plain", "/"), ("job", "/jobs/")):
            iam.create_role(RoleName=name, Path=path, AssumeRolePolicyDocument=trust)
        plain = f"arn:aws:iam::{ACCOUNT}:role/plain"
        good = [root, *(arn for _, arn in IDENTITIES.values()), plain, f"arn:aws:iam::{ACCOUNT}:role/jobs/job"]

        def missing(principal: Any) -> set[str]:
            given = [*({"AWS": arn} for arn in good), principal]
            statements = [
                {"Sid": f"Grant{number}", "Effect": "Allow", "Principal": found, "Action": "kms:Decrypt", "Resource": "*"} for number, found in enumerate(given)
            ]
            printed = json.dumps({"Version": "2012-10-17", "Statement": statements}, indent=2)
            return missing_principals(f"data key cutover: key policy of the saved plan:\n{printed}\nthe plan is recorded\n", bucket)[1]

        if found := missing({"AWS": good}):
            problems.append(f"key policy principals: those that exist count as missing: {sorted(found)}")
        for label, arn in (
            ("a role of another account", plain.replace(ACCOUNT, OTHER_ACCOUNT)),
            ("a role of another partition", plain.replace("arn:aws:", "arn:aws-cn:")),
            ("a path that the role does not have", plain.replace("role/", "role/jobs/")),
            ("a role without its path", f"arn:aws:iam::{ACCOUNT}:role/job"),
            ("a user with the name of a role", plain.replace(":role/", ":user/")),
            ("a user that does not exist", f"arn:aws:iam::{ACCOUNT}:user/nobody"),
            ("the root of another account", root.replace(ACCOUNT, OTHER_ACCOUNT)),
            ("every principal", "*"),
        ):
            if missing({"AWS": [*good, arn]}) != {arn}:
                problems.append(f"key policy principals: {label} passes: {arn}")
        for label, principal in (
            ("a service beside AWS", {"AWS": good, "Service": "logs.amazonaws.com"}),
            ("a service before the key update", {"Service": "logs.us-west-2.amazonaws.com"}),
            ("anyone", "*"),
            ("nobody", None),
            ("an empty AWS list", {"AWS": []}),
            ("an AWS object keyed by an existing ARN", {"AWS": {plain: "x"}}),
            ("an empty AWS string", {"AWS": ""}),
            ("an AWS list with an empty string", {"AWS": [plain, ""]}),
            ("an AWS list with a number", {"AWS": [plain, 7]}),
        ):
            if not missing(principal):
                problems.append(f"key policy principals: a statement for {label} passes")


def raw_iam(bucket: StateBucket, pairs: list[tuple[str, str]], identity: str = "administrator") -> tuple[int, str, str]:
    """One IAM query sent as written, with the key of one identity: the status, the error code (``accepted`` for none) and the error message."""
    key = next(key for key, name in KEYS.items() if name == identity)
    body = urlencode([*pairs, ("Version", IAM_VERSION)]).encode()
    headers = {"Authorization": f"AWS4-HMAC-SHA256 Credential={key}/20261217/us-east-1/iam/aws4_request", "Content-Type": "application/x-www-form-urlencoded"}
    connection = HTTPConnection(urlsplit(bucket.endpoint).netloc, timeout=30)
    try:
        connection.request("POST", "/", body=body, headers=headers)
        response = connection.getresponse()
        text = response.read().decode()
    finally:
        connection.close()
    code, message = re.search(r"<Code>([^<]*)</Code>", text), re.search(r"<Message>([^<]*)</Message>", text)
    return response.status, code.group(1) if code else "accepted", html.unescape(message.group(1)) if message else ""


def query_pairs(value: Any, prefix: str = "") -> list[tuple[str, str]]:
    """A request value in the query form of IAM: ``Name.member.N`` for a list element, ``Name=`` for an empty list."""
    if isinstance(value, dict):
        return [pair for name, item in value.items() for pair in query_pairs(item, f"{prefix}.{name}" if prefix else name)]
    if isinstance(value, list):
        return [pair for number, item in enumerate(value, 1) for pair in query_pairs(item, f"{prefix}.member.{number}")] if value else [(prefix, "")]
    return [(prefix, str(value))]


# A value outside each pattern of the IAM model that the probes use, within its length limits. A pattern without one is a problem of the probes.
OUTSIDE_PATTERN = {
    "[\\w+=,.@-]+": "r\u00f4le",
    "(\\u002F)|(\\u002F[\\u0021-\\u007E]+\\u002F)": "/jobs",
    "[\\u0009\\u000A\\u000D\\u0020-\\u00FF]+": "{\u0100}",
    "[\\u0009\\u000A\\u000D\\u0020-\\u007E\\u00A1-\\u00FF]*": "a\u0080",
    "[\\p{L}\\p{Z}\\p{N}_.:/=+\\-@]+": "a#b",
    "[\\p{L}\\p{Z}\\p{N}_.:/=+\\-@]*": "a#b",
    "((/[A-Za-z0-9\\.,\\+@=_-]+)*)/": "/jobs!/",
    "[\\u0020-\\u00FF]+": "a\u0100",
    "v[1-9][0-9]*(\\.[A-Za-z0-9-]*)?": "v0",
}
ROLE_ARN, POLICY_ARN = f"arn:aws:iam::{ACCOUNT}:role/probe_role", f"arn:aws:iam::{ACCOUNT}:policy/probe_policy"
PROVIDER_ARN = f"arn:aws:iam::{ACCOUNT}:oidc-provider/probe.example.com"
PROBE_TAGS = [{"Key": "Project", "Value": PROJECT}]
GRANT_TEXT = json.dumps({"Version": "2012-10-17", "Statement": [{"Sid": "ReadLogs", "Effect": "Allow", "Action": "logs:GetLogEvents", "Resource": "*"}]})
TRUST_TEXT = json.dumps(
    {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "sts:AssumeRole", "Principal": {"Service": "ecs-tasks.amazonaws.com"}}]}
)
# A valid request of every operation that the IAM stand-in models, with every member of the operation's input in the model.
PROBE_BASELINES: dict[str, dict[str, Any]] = {
    "CreateRole": {
        "RoleName": "probe_other",
        "Path": "/jobs/",
        "AssumeRolePolicyDocument": TRUST_TEXT,
        "Description": "probe",
        "MaxSessionDuration": 3600,
        "PermissionsBoundary": f"arn:aws:iam::{ACCOUNT}:policy/{PROJECT}_dev_role_boundary",
        "Tags": PROBE_TAGS,
    },
    "GetRole": {"RoleName": "probe_role"},
    "PutRolePolicy": {"RoleName": "probe_role", "PolicyName": "probe", "PolicyDocument": GRANT_TEXT},
    "GetRolePolicy": {"RoleName": "probe_role", "PolicyName": "probe"},
    "ListRolePolicies": {"RoleName": "probe_role", "Marker": "probe", "MaxItems": 10},
    "AttachRolePolicy": {"RoleName": "probe_role", "PolicyArn": POLICY_ARN},
    "ListAttachedRolePolicies": {"RoleName": "probe_role", "PathPrefix": "/", "Marker": "probe", "MaxItems": 10},
    "CreatePolicy": {"PolicyName": "probe_other", "Path": "/jobs/", "PolicyDocument": GRANT_TEXT, "Description": "probe", "Tags": PROBE_TAGS},
    "GetPolicy": {"PolicyArn": POLICY_ARN},
    "GetPolicyVersion": {"PolicyArn": POLICY_ARN, "VersionId": "v1"},
    "CreateOpenIDConnectProvider": {
        "Url": "https://other.example.com",
        "ClientIDList": ["sts.amazonaws.com"],
        "ThumbprintList": ["a" * 40],
        "Tags": PROBE_TAGS,
    },
    "GetOpenIDConnectProvider": {"OpenIDConnectProviderArn": PROVIDER_ARN},
}
MISSING = object()


def model_probes(shape: Any, value: Any, path: str = "") -> Iterator[tuple[str, str, Any]]:
    """Each value that breaks one constraint that the IAM model states for ``shape`` or a member at any depth below it: the member's path, the constraint
    (``required``, ``min``, ``max``, ``pattern`` or ``enum``) and the whole value with that one change. ``MISSING`` takes a member out."""
    meta = shape.metadata
    if shape.type_name == "structure":
        for name, member in shape.members.items():
            here = f"{path}.{name}" if path else name
            if name in shape.required_members:
                yield here, "required", {key: item for key, item in value.items() if key != name}
            for found, kind, changed_value in model_probes(member, value[name], here):
                yield found, kind, {**value, name: changed_value}
        return
    if shape.type_name == "list":
        if meta.get("min", 0) > 0:
            yield path, "min", value[: meta["min"] - 1]
        if "max" in meta:
            yield path, "max", value + [value[0]] * (meta["max"] + 1 - len(value))
        for found, kind, changed_value in model_probes(shape.member, value[0], f"{path}.member.1"):
            yield found, kind, [changed_value, *value[1:]]
        return
    if shape.type_name in ("integer", "long"):
        for kind, step in (("min", -1), ("max", 1)):
            if kind in meta:
                yield path, kind, meta[kind] + step
        return
    if meta.get("min", 0) > 0:
        yield path, "min", value[: meta["min"] - 1]
    if "max" in meta:
        yield path, "max", value + value[-1] * (meta["max"] + 1 - len(value))
    if "pattern" in meta:
        yield path, "pattern", OUTSIDE_PATTERN.get(meta["pattern"], MISSING)
    if "enum" in meta:
        yield path, "enum", "not_in_the_enum"


def members_of(shape: Any, path: str = "") -> set[str]:
    """The path of every member of ``shape`` at every depth, a list element as its first element."""
    if shape.type_name == "structure":
        return {
            found
            for name, member in shape.members.items()
            for found in {f"{path}.{name}" if path else name, *members_of(member, f"{path}.{name}" if path else name)}
        }
    return members_of(shape.member, f"{path}.member.1") if shape.type_name == "list" else set()


def iam_model_probes(problems: list[str]) -> None:
    """Probes generated from the installed botocore IAM model for every operation that the stand-in models: each member below its min, above its max, outside
    its pattern, outside its enum and missing when required, at every depth, and each member given twice, given as a list beside its own form and an unknown
    member in every structure. Each is refused by name before the stand-in changes anything."""
    model = ServiceModel(Loader().load_service_model("iam", "service-2"), "iam")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        bucket.iam_boundaries |= bootstrap_boundaries()
        iam = stand_in_client("iam", bucket)
        iam.create_role(RoleName="probe_role", AssumeRolePolicyDocument=TRUST_TEXT)
        iam.create_policy(PolicyName="probe_policy", PolicyDocument=GRANT_TEXT)
        iam.create_open_id_connect_provider(Url="https://probe.example.com", ClientIDList=["sts.amazonaws.com"])
        held = copy.deepcopy((bucket.iam_roles, bucket.iam_policies, bucket.iam_providers))
        sent = 0
        for operation, baseline in PROBE_BASELINES.items():
            shape = input_shape(model, operation)
            if uncovered := sorted(members_of(shape) - members_of_value(baseline)):
                problems.append(f"IAM model probes: {operation}: no baseline value for {uncovered}")
            pairs = query_pairs(baseline)
            probes = [(path, kind, query_pairs(value)) for path, kind, value in model_probes(shape, baseline) if value is not MISSING]
            probes += [(path, "missing pattern", []) for path, kind, value in model_probes(shape, baseline) if value is MISSING]
            probes += [(key, "twice", [*pairs, (key, text)]) for key, text in pairs]
            probes += [(key, "form", [*pairs, (f"{key}.member.1", text)]) for key, text in pairs]
            lists = sorted({key.split(".member.")[0] for key, _ in pairs if ".member." in key})
            probes += [(where, "form", [(key.replace(f"{where}.member.1", f"{where}.member.2", 1), text) for key, text in pairs]) for where in lists]
            structures = {""} | {key.rsplit(".", 1)[0] for key, _ in pairs if re.search(r"\.member\.[0-9]+\.[A-Za-z]+$", key)}
            probes += [
                (f"{where}.Unknown" if where else "Unknown", "unknown", [*pairs, (f"{where}.Unknown" if where else "Unknown", "x")]) for where in structures
            ]
            for path, kind, query in probes:
                sent += 1
                status, code, message = raw_iam(bucket, [("Action", operation), *query])
                if status != 400 or code != "ValidationError" or f"{operation} {path}: {kind}" not in message:
                    problems.append(f"IAM model probes: {operation} {path} {kind}: {status} {code} {message[:120]}")
        if (bucket.iam_roles, bucket.iam_policies, bucket.iam_providers) != held:
            problems.append("IAM model probes: a refused probe changed what the stand-in holds")
    # No operation that the stand-in models has an enum member, so the enum rule is checked on one of the model that has: the validator the stand-in uses.
    shape = input_shape(model, "GenerateServiceLastAccessedDetails")
    for granularity, expected in (("SERVICE_LEVEL", ""), ("SERVICE", "Granularity: enum")):
        try:
            validate(shape, decode(shape, {("Arn",): ROLE_ARN, ("Granularity",): granularity}))
            found = ""
        except Refused as error:
            found = str(error)
        if found != expected:
            problems.append(f"IAM model probes: the enum of Granularity with {granularity}: {found or 'accepted'}, expected {expected or 'accepted'}")
        if sent < 200:
            problems.append(f"IAM model probes: only {sent} probes")


def members_of_value(value: Any, path: str = "") -> set[str]:
    """The path of every member that a request value holds, a list element as its first element."""
    if isinstance(value, dict):
        return {
            found for name, item in value.items() for found in {f"{path}.{name}" if path else name, *members_of_value(item, f"{path}.{name}" if path else name)}
        }
    return members_of_value(value[0], f"{path}.member.1") if isinstance(value, list) and value else set()


def refusals_are_recorded(problems: list[str]) -> None:
    """The stand-ins record every request they refuse, also one that the client sends again with success or ignores, and the end check of the owner order
    names each one."""
    with StateBucket(KEYS, IDENTITIES) as bucket:
        iam, s3 = stand_in_client("iam", bucket), stand_in_client("s3", bucket, "project")
        iam.create_role(RoleName="first_role", AssumeRolePolicyDocument=TRUST_TEXT)
        if found := refusal_problems(bucket):
            problems.append(f"refusal record: accepted requests are recorded as refused: {found}")
        for call, fields in (
            (iam.create_role, {"RoleName": "second_role", "AssumeRolePolicyDocument": TRUST_TEXT, "Path": "/jobs"}),
            (iam.tag_role, {"RoleName": "first_role", "Tags": PROBE_TAGS}),
            (s3.put_bucket_policy, {"Bucket": BUCKET, "Policy": json.dumps({"Version": "2012-10-17", "Statement": [{**TRANSPORT, "Condition": False}]})}),
        ):
            with contextlib.suppress(ClientError):
                call(**fields)
        try:
            iam.create_role(RoleName="second_role", AssumeRolePolicyDocument=TRUST_TEXT)
        except ClientError as error:
            problems.append(f"refusal record: the corrected create sent again is refused: {error}")
        found = refusal_problems(bucket)
        named = [any(word in line for line in found) for word in ("CreateRole", "TagRole", "policy")]
        if len(found) != 3 or not all(named):
            problems.append(f"refusal record: three refused requests, the first one sent again with success, are not each named: {found}")


def signed_iam_post(bucket: StateBucket, body: str) -> int:
    """Send ``body`` as an IAM form request of the administrator's key, as it stands (a client would not send a field twice), and return the status."""
    connection = HTTPConnection(urlsplit(bucket.endpoint).netloc, timeout=30)
    try:
        headers = {
            "Content-Type": "application/x-www-form-urlencoded; charset=utf-8",
            "Authorization": "AWS4-HMAC-SHA256 Credential=AKIAADMINSTANDIN/20261217/us-west-2/iam/aws4_request, SignedHeaders=host, Signature=0",
        }
        connection.request("POST", "/", body=body.encode(), headers=headers)
        answer = connection.getresponse()
        answer.read()
        return int(answer.status)
    finally:
        connection.close()


CONSTANTS = ("NaN", "Infinity", "-Infinity")


def with_constant(document: dict[str, Any], constant: str) -> str:
    """``document`` with a NumericEquals condition whose value is the bare JSON constant ``constant``, which no JSON encoder of the project writes."""
    statement = {**document["Statement"][0], "Condition": {"NumericEquals": {"aws:MultiFactorAuthAge": "CONSTANT"}}}
    return json.dumps({**document, "Statement": [statement]}).replace('"CONSTANT"', constant)


def slow_record(record: Callable[..., None]) -> Callable[..., None]:
    """``record`` after a wait that is longer than a loopback client needs to read an answer and ask for the refusals."""

    def slowed(*fields: Any) -> None:
        time.sleep(0.05)
        record(*fields)

    return slowed


def refusals_are_recorded_before_the_answer(problems: list[str]) -> None:
    """Kms12: the stand-in records a refusal before it writes the answer, so a refusal whose answer is lost still fails the case (m1). A malformed IAM
    envelope and an issuer that does not parse are recorded IAM refusals, never an S3 answer or an error of the stand-in (m2). A policy with a bare NaN,
    Infinity or -Infinity is refused in each document kind and on each path that stores one (m3). Each is followed by a corrected retry that passes. Each
    record is slowed down, so an answer that leaves before its record fails the case on every run."""
    with StateBucket(KEYS, IDENTITIES) as bucket, mock.patch.object(bucket, "record", slow_record(bucket.record)):
        iam, s3 = stand_in_client("iam", bucket), stand_in_client("s3", bucket, "project")
        # An object read that the stand-in answers is no refusal: each answer records the status it chose, also where it writes the object itself.
        key = bucket.data_key = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
        s3.put_object(Bucket=BUCKET, Key="audit/probe.json", Body=b"{}", ServerSideEncryption="aws:kms", SSEKMSKeyId=key, BucketKeyEnabled=True)
        s3.get_object(Bucket=BUCKET, Key="audit/probe.json")["Body"].read()
        s3.head_object(Bucket=BUCKET, Key="audit/probe.json")
        statuses = [seen.status for seen in bucket.requests() if seen.key == "audit/probe.json"]
        if (found := refusal_problems(bucket)) or statuses != [200, 200, 200]:
            problems.append(f"kms12: an object read that the stand-in answered is recorded as refused: {statuses} {found}")
        bucket.data_key = None
        bucket.faults.unavailable_once.add("CreateRole")
        bucket.faults.broken_answer_once.add("CreateRole")
        with contextlib.suppress(ClientError, BotoCoreError):
            iam.create_role(RoleName="first_role", AssumeRolePolicyDocument=TRUST_TEXT)
        iam.create_role(RoleName="first_role", AssumeRolePolicyDocument=TRUST_TEXT)
        found = refusal_problems(bucket)
        if len(found) != 1 or "CreateRole" not in found[0] or "ServiceUnavailable" not in found[0]:
            problems.append(f"refusal record: a refusal whose answer could not be written is not recorded: {found}")
        envelope = urlencode([("Action", "GetRole"), ("Version", IAM_VERSION), ("Version", IAM_VERSION), ("RoleName", "first_role")])
        status = signed_iam_post(bucket, envelope)
        iam.get_role(RoleName="first_role")
        found = refusal_problems(bucket)[1:]
        if status != 400 or len(found) != 1 or "IAM" not in found[0] or "Version" not in found[0]:
            problems.append(f"refusal record: an IAM request with its Version field twice is not a recorded IAM refusal: {status} {found}")
        provider = {"ClientIDList": ["sts.amazonaws.com"], "ThumbprintList": ["a" * 40]}
        try:
            iam.create_open_id_connect_provider(Url="https://[", **provider)
        except ClientError:
            pass
        except BotoCoreError as error:
            problems.append(f"refusal record: an issuer that does not parse is not answered as an IAM refusal: {error}")
        iam.create_open_id_connect_provider(Url="https://token.actions.githubusercontent.com", **provider)
        found = refusal_problems(bucket)[2:]
        if len(found) != 1 or "CreateOpenIDConnectProvider" not in found[0] or "ValidationError" not in found[0]:
            problems.append(f"refusal record: an issuer that does not parse is not a recorded ValidationError: {found}")
        # Another Version and no Version are no IAM envelope either: each is a recorded refusal, never a GetRole answer.
        for label, version in (("another Version", [("Version", "2011-01-01")]), ("no Version", [])):
            before = len(refusal_problems(bucket))
            status = signed_iam_post(bucket, urlencode([("Action", "GetRole"), *version, ("RoleName", "first_role")]))
            found = refusal_problems(bucket)[before:]
            if status != 400 or len(found) != 1 or "Version" not in found[0]:
                problems.append(f"refusal record: an IAM request with {label} is not a recorded IAM refusal: {status} {found}")
        grant, trust = json.loads(GRANT_TEXT), json.loads(TRUST_TEXT)
        for constant in CONSTANTS:
            for kind, document in (("identity", grant), ("trust", trust), ("resource", {"Version": "2012-10-17", "Statement": [TRANSPORT]})):
                try:
                    parse_policy(with_constant(document, constant), kind)
                    problems.append(f"policy form: a {kind} document with {constant} parses")
                except PolicyFormError:
                    pass
            before = len(refusal_problems(bucket))
            for call, fields in (
                (iam.create_policy, {"PolicyName": f"constant_{len(constant)}", "PolicyDocument": with_constant(grant, constant)}),
                (iam.put_role_policy, {"RoleName": "first_role", "PolicyName": "constant", "PolicyDocument": with_constant(grant, constant)}),
                (iam.create_role, {"RoleName": f"constant_{len(constant)}", "AssumeRolePolicyDocument": with_constant(trust, constant)}),
                (s3.put_bucket_policy, {"Bucket": BUCKET, "Policy": with_constant({"Version": "2012-10-17", "Statement": [TRANSPORT]}, constant)}),
            ):
                with contextlib.suppress(ClientError):
                    call(**fields)
            found = refusal_problems(bucket)[before:]
            if len(found) != 4:
                problems.append(f"policy form: the four paths that store a document do not each refuse {constant}: {found}")
        if bucket.iam_policies or bucket.policy is not None or "constant" in bucket.iam_roles["first_role"].inline:
            problems.append("policy form: a document with a bare JSON constant was stored")


def retried_refusal_fails_the_owner_order(work: Path, problems: list[str]) -> None:
    """The owner order with its first identity read answered 503 and that answer lost: the client sends it again and every step finishes, and the case
    still fails on the refused request. Design 3 creates no role in the owner order, so the fault is on the one call that each of its plans makes."""
    found: list[str] = []
    owner_order(work, found, Faults(unavailable_once={"GetCallerIdentity"}, broken_answer_once={"GetCallerIdentity"}))
    if len(found) != 1 or "the stand-ins refused no request" not in found[0] or "GetCallerIdentity" not in found[0]:
        problems.append(f"refusal record: the owner order with one refused and resent identity read does not fail on exactly that refusal: {found}")


def bootstrap_boundaries() -> set[str]:
    """The ARNs of the permissions boundaries that the administrator creates before any role, one for each document of ``infra/iam/boundary``. The names are
    written here and not read from the stack: a delivery boundary has no environment in its name and a boundary of a role family has it."""
    families = {path.name.removeprefix(f"{PROJECT}_").removesuffix("_boundary_policy.json") for path in (ROOT / "infra/iam/boundary").glob("*.json")}
    names = {f"{PROJECT}_{family}_boundary" if family in DELIVERY_BOUNDARIES else f"{PROJECT}_dev_{family}_boundary" for family in families}
    return {f"arn:aws:iam::{ACCOUNT}:policy/{name}" for name in names}


def prefix_sheet(owner: OwnerCheckout, sheet: str) -> tuple[int, str]:
    """The prefix sheet as delivered. Its confirmation is typed from the SHA-256 that the sheet printed, as the owner types it."""
    typing = (
        "import glob, re, subprocess, sys, time\n"
        "sheet = subprocess.Popen(['bash', sys.argv[1]], stdin=subprocess.PIPE, text=True)\n"
        "sheet.stdin.write(sys.argv[2] + '\\n'); sheet.stdin.flush()\n"
        "deadline = time.monotonic() + 300\n"
        "digest = None\n"
        "while digest is None and sheet.poll() is None and time.monotonic() < deadline:\n"
        "    for name in glob.glob('plans/state_prefix_*/approve_plan.txt'):\n"
        "        found = re.search(r'^plan sha256: ([0-9a-f]{64})$', open(name).read(), re.M)\n"
        "        digest = digest or (found and found.group(1))\n"
        "    time.sleep(0.1)\n"
        "if digest:\n"
        "    sheet.stdin.write('apply ' + digest[:12] + '\\n')\n"
        "sheet.stdin.close()\n"
        "raise SystemExit(sheet.wait(timeout=300))\n"
    )
    return owner.run(sys.executable, "-c", typing, sheet, f"user/{ADMIN_PROFILE}")
