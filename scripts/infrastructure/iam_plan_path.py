"""Record every AWS call of a real ``terraform plan`` of the IAM stack and decide each one for the project profile, offline.

A grant list written by hand misses the calls that Terraform really makes. This module asks Terraform instead: it copies ``infra/iam``, adds the S3 backend that
``state_migration`` writes, serves a state with one resource of every type the stack declares and runs ``terraform plan`` with the locked AWS provider against a
loopback stand-in of AWS. The plan reads the backend, takes and releases the lock, reads the data sources and refreshes every resource. Each recorded call
becomes the request IAM authorizes and is decided with the project user's rendered policies and, for S3, the state statements of the bucket policy that
``infra/main.tf`` evaluates to. Nothing leaves the machine and no real credential, state or ``.env`` is read.

A call that the stand-in does not answer, a call without a mapping to an IAM request and a resource type without an instance in the state are problems, so a new
data source or resource type stops the check until it is covered. Not covered: the calls of an apply, calls that depend on attribute values the synthetic
resources do not hold and AWS's own authorization.
"""

from __future__ import annotations

import contextlib
import copy
import functools
import json
import os
import re
import threading
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast
from unittest import mock
from urllib.parse import parse_qs, quote, urlsplit
from xml.sax.saxutils import escape

from scripts import data_key
from scripts.infrastructure import policy_cases as pc
from scripts.infrastructure import state_migration
from scripts.infrastructure import terraform_eval as terraform
from scripts.infrastructure.policy_evaluator import Decision, Request, as_list, build_request, decide, merged_context
from scripts.infrastructure.policy_workspace import temporary_workspace
from scripts.process import TimeoutExpired, run_command

REPO_ROOT = Path(__file__).resolve().parents[2]
P, E, A, R, B = pc.P, pc.E, pc.A, pc.R, pc.B
STACK = "infra/iam"
PROFILE = f"{P}_{E}"
USER = f"arn:aws:iam::{A}:user/{PROFILE}"
PLAN_ROLE = f"arn:aws:iam::{A}:role/{P}_gh_terraform_plan_{E}"
VARIABLES = {"aws_region": R, "aws_profile": PROFILE, "expected_account_id": A, "project_name": P, "environment": E, "data_bucket_name": B}
VARIABLES["github_oidc_subject_prefix"] = "repo:example-owner@111/example-repository@222"
STORAGE_VARIABLES = {**VARIABLES, "terraform_state_enabled": True, "terraform_state_admin_principals": ["role/example_admin"]}
PLAN_SECONDS = 240.0
CHANGES_PRESENT = 2
AWS_PROVIDER = 'provider["registry.terraform.io/hashicorp/aws"]'
LINEAGE = "00000000-0000-0000-0000-000000000001"
DATE = "2026-01-01T00:00:00Z"
EMPTY_POLICY = json.dumps({"Version": "2012-10-17", "Statement": []})
HOST = f"{P}_host_{E}"
ROLE_NAME = f"{P}_probe_{E}"
POLICY_ARN = f"arn:aws:iam::{A}:policy/{P}_probe_{E}"
PROFILE_NAME = f"{P}_ecs_host_{E}"
PROVIDER_ARN = f"arn:aws:iam::{A}:oidc-provider/token.actions.githubusercontent.com"
TOPIC_ARN = f"arn:aws:sns:{R}:{A}:{P}_budget_alerts_{E}"
DOCUMENT_NAME = f"{P}_grafana_forward_{E}"
BUDGET_NAME = f"{P}_platform_{E}"
WORKGROUP = DATABASE = "example_mirror"

# One existing resource of every type the stack declares: the schema version of the locked provider and the attributes its read starts from.
RESOURCES: dict[str, tuple[int, dict[str, str]]] = {
    "aws_athena_workgroup": (0, {"id": WORKGROUP, "name": WORKGROUP}),
    "aws_autoscaling_group": (1, {"id": HOST, "name": HOST}),
    "aws_budgets_budget": (0, {"id": f"{A}:{BUDGET_NAME}", "name": BUDGET_NAME, "account_id": A}),
    "aws_glue_catalog_database": (0, {"id": f"{A}:{DATABASE}", "name": DATABASE, "catalog_id": A}),
    "aws_iam_instance_profile": (0, {"id": PROFILE_NAME, "name": PROFILE_NAME}),
    "aws_iam_openid_connect_provider": (0, {"id": PROVIDER_ARN}),
    "aws_iam_policy": (0, {"id": POLICY_ARN, "arn": POLICY_ARN}),
    "aws_iam_role": (0, {"id": ROLE_NAME, "name": ROLE_NAME}),
    "aws_iam_role_policy": (0, {"id": f"{ROLE_NAME}:probe", "name": "probe", "role": ROLE_NAME}),
    "aws_iam_role_policy_attachment": (0, {"id": "probe", "role": ROLE_NAME, "policy_arn": POLICY_ARN}),
    "aws_internet_gateway": (0, {"id": "igw-01"}),
    "aws_launch_template": (1, {"id": "lt-01"}),
    "aws_network_interface": (0, {"id": "eni-01"}),
    "aws_route": (0, {"id": "r-rtb-01", "route_table_id": "rtb-01", "destination_cidr_block": "0.0.0.0/0"}),
    "aws_route_table": (0, {"id": "rtb-01"}),
    "aws_route_table_association": (0, {"id": "rtbassoc-01", "route_table_id": "rtb-01", "subnet_id": "subnet-01"}),
    "aws_security_group": (1, {"id": "sg-01"}),
    "aws_sns_topic": (0, {"id": TOPIC_ARN, "arn": TOPIC_ARN}),
    "aws_sns_topic_policy": (0, {"id": TOPIC_ARN, "arn": TOPIC_ARN}),
    "aws_ssm_document": (0, {"id": DOCUMENT_NAME, "name": DOCUMENT_NAME}),
    "aws_subnet": (1, {"id": "subnet-01"}),
    "aws_vpc": (1, {"id": "vpc-01"}),
    "aws_vpc_endpoint": (0, {"id": "vpce-01"}),
    "aws_vpc_security_group_egress_rule": (0, {"id": "sgr-02"}),
    "aws_vpc_security_group_ingress_rule": (0, {"id": "sgr-01"}),
}


@dataclass(frozen=True)
class Call:
    """One request as the provider or the backend sent it: the signing service, the operation and its parameters. For S3 the key is in ``params``."""

    service: str
    operation: str
    params: Mapping[str, Any]


@dataclass
class Recording:
    calls: list[Call] = field(default_factory=list)
    unanswered: list[Call] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)


def query_answer(operation: str, inner: str) -> str:
    return f"<{operation}Response><{operation}Result>{inner}</{operation}Result></{operation}Response>"


def item(container: str, inner: str) -> str:
    return f"<{container}><item>{inner}</item></{container}>"


def sts_answer(operation: str, params: Mapping[str, Any]) -> str | None:
    if operation != "GetCallerIdentity":
        return None
    return query_answer(operation, f"<Arn>{USER}</Arn><UserId>AIDASTANDIN</UserId><Account>{A}</Account>")


def iam_answer(operation: str, params: Mapping[str, Any]) -> str | None:
    document = quote(EMPTY_POLICY, safe="")
    role = params.get("RoleName", "")
    profile = params.get("InstanceProfileName", "")
    answers = {
        "GetRole": f"<Role><Path>/</Path><RoleName>{role}</RoleName><RoleId>AROASTANDIN</RoleId><Arn>arn:aws:iam::{A}:role/{role}</Arn>"
        f"<CreateDate>{DATE}</CreateDate>"
        f"<AssumeRolePolicyDocument>{document}</AssumeRolePolicyDocument><MaxSessionDuration>3600</MaxSessionDuration></Role>",
        "ListRolePolicies": "<PolicyNames><member>probe</member></PolicyNames><IsTruncated>false</IsTruncated>",
        "GetRolePolicy": f"<RoleName>{role}</RoleName><PolicyName>{params.get('PolicyName', '')}</PolicyName><PolicyDocument>{document}</PolicyDocument>",
        "ListAttachedRolePolicies": f"<AttachedPolicies><member><PolicyName>{P}_probe_{E}</PolicyName><PolicyArn>{POLICY_ARN}</PolicyArn></member>"
        "</AttachedPolicies>"
        "<IsTruncated>false</IsTruncated>",
        "GetPolicy": f"<Policy><PolicyName>{P}_probe_{E}</PolicyName><PolicyId>ANPASTANDIN</PolicyId><Arn>{POLICY_ARN}</Arn><Path>/</Path>"
        "<DefaultVersionId>v1</DefaultVersionId></Policy>",
        "GetPolicyVersion": f"<PolicyVersion><Document>{document}</Document><VersionId>v1</VersionId><IsDefaultVersion>true</IsDefaultVersion></PolicyVersion>",
        "ListPolicyTags": "<Tags></Tags><IsTruncated>false</IsTruncated>",
        "GetInstanceProfile": f"<InstanceProfile><Path>/</Path><InstanceProfileName>{profile}</InstanceProfileName>"
        "<InstanceProfileId>AIPASTANDIN</InstanceProfileId>"
        f"<Arn>arn:aws:iam::{A}:instance-profile/{profile}</Arn><CreateDate>{DATE}</CreateDate><Roles></Roles></InstanceProfile>",
        "GetOpenIDConnectProvider": "<Url>token.actions.githubusercontent.com</Url><ClientIDList><member>sts.amazonaws.com</member></ClientIDList>"
        f"<ThumbprintList></ThumbprintList><CreateDate>{DATE}</CreateDate>",
    }
    return query_answer(operation, answers[operation]) if operation in answers else None


def ec2_answer(operation: str, params: Mapping[str, Any]) -> str | None:
    vpc = "<vpcId>vpc-01</vpcId>"
    owner = f"<ownerId>{A}</ownerId>"
    egress = "sgr-02" in params.values()
    association = "<routeTableId>rtb-01</routeTableId><associationState><state>associated</state></associationState>"
    template = f"<launchTemplateId>lt-01</launchTemplateId><launchTemplateName>{HOST}</launchTemplateName>"
    answers = {
        "DescribeInstanceTypeOfferings": "<instanceTypeOfferingSet>"
        + "".join(
            f"<item><instanceType>r7g.xlarge</instanceType><locationType>availability-zone</locationType><location>{R}{zone}</location></item>"
            for zone in "abc"
        )
        + "</instanceTypeOfferingSet>",
        "DescribeAvailabilityZones": "<availabilityZoneInfo>"
        + "".join(f"<item><zoneName>{R}{zone}</zoneName><zoneState>available</zoneState><zoneId>zone-{zone}</zoneId></item>" for zone in "abc")
        + "</availabilityZoneInfo>",
        "DescribeVpcs": item("vpcSet", f"{vpc}{owner}<state>available</state><cidrBlock>10.40.0.0/16</cidrBlock><instanceTenancy>default</instanceTenancy>"),
        "DescribeVpcAttribute": f"{vpc}<enableDnsSupport><value>true</value></enableDnsSupport><enableDnsHostnames><value>true</value></enableDnsHostnames>"
        "<enableNetworkAddressUsageMetrics><value>false</value></enableNetworkAddressUsageMetrics>",
        "DescribeNetworkAcls": item("networkAclSet", f"{vpc}<networkAclId>acl-01</networkAclId><default>true</default>"),
        "DescribeRouteTables": item(
            "routeTableSet",
            f"<routeTableId>rtb-01</routeTableId>{vpc}{owner}<routeSet><item><destinationCidrBlock>0.0.0.0/0</destinationCidrBlock><gatewayId>igw-01</gatewayId>"
            "<state>active</state><origin>CreateRoute</origin></item></routeSet><associationSet>"
            f"<item><routeTableAssociationId>rtbassoc-01</routeTableAssociationId><subnetId>subnet-01</subnetId><main>false</main>{association}</item>"
            f"<item><routeTableAssociationId>rtbassoc-02</routeTableAssociationId><main>true</main>{association}</item></associationSet>",
        ),
        "DescribeSecurityGroups": item(
            "securityGroupInfo", f"{vpc}{owner}<groupId>sg-01</groupId><groupName>probe</groupName><groupDescription>probe</groupDescription>"
        ),
        "DescribeSecurityGroupRules": item(
            "securityGroupRuleSet",
            f"<securityGroupRuleId>{'sgr-02' if egress else 'sgr-01'}</securityGroupRuleId><groupId>sg-01</groupId><groupOwnerId>{A}</groupOwnerId>"
            f"<isEgress>{str(egress).lower()}</isEgress><ipProtocol>tcp</ipProtocol><fromPort>443</fromPort><toPort>443</toPort><cidrIpv4>10.40.0.0/16</cidrIpv4>",
        ),
        "DescribeSubnets": item(
            "subnetSet",
            f"{vpc}{owner}<subnetId>subnet-01</subnetId><state>available</state><cidrBlock>10.40.0.0/24</cidrBlock><availabilityZone>{R}a</availabilityZone>",
        ),
        "DescribeInternetGateways": item(
            "internetGatewaySet",
            f"<internetGatewayId>igw-01</internetGatewayId>{owner}<attachmentSet><item>{vpc}<state>available</state></item></attachmentSet>",
        ),
        "DescribeNetworkInterfaces": item(
            "networkInterfaceSet",
            f"{vpc}{owner}<networkInterfaceId>eni-01</networkInterfaceId><status>available</status><subnetId>subnet-01</subnetId><privateIpAddress>10.40.0.10</privateIpAddress>"
            f"<macAddress>00:00:00:00:00:01</macAddress><sourceDestCheck>true</sourceDestCheck><interfaceType>interface</interfaceType><availabilityZone>{R}a</availabilityZone>",
        ),
        "DescribeNetworkInterfaceAttribute": "<networkInterfaceId>eni-01</networkInterfaceId>",
        "DescribeLaunchTemplates": item(
            "launchTemplates", f"{template}<defaultVersionNumber>1</defaultVersionNumber><latestVersionNumber>1</latestVersionNumber>"
        ),
        "DescribeLaunchTemplateVersions": item(
            "launchTemplateVersionSet",
            f"{template}<versionNumber>1</versionNumber><defaultVersion>true</defaultVersion><launchTemplateData><instanceType>r7g.xlarge</instanceType></launchTemplateData>",
        ),
        "DescribeVpcEndpoints": item(
            "vpcEndpointSet",
            f"{vpc}{owner}<vpcEndpointId>vpce-01</vpcEndpointId><vpcEndpointType>Gateway</vpcEndpointType><serviceName>com.amazonaws.{R}.s3</serviceName><state>available</state>",
        ),
        "DescribePrefixLists": item(
            "prefixListSet",
            f"<prefixListId>pl-01</prefixListId><prefixListName>com.amazonaws.{R}.s3</prefixListName><cidrSet><item>10.0.0.0/8</item></cidrSet>",
        ),
    }
    return f"<{operation}Response>{answers[operation]}</{operation}Response>" if operation in answers else None


def autoscaling_answer(operation: str, params: Mapping[str, Any]) -> str | None:
    answers = {
        "DescribeAutoScalingGroups": f"<AutoScalingGroups><member><AutoScalingGroupName>{HOST}</AutoScalingGroupName>"
        f"<AutoScalingGroupARN>arn:aws:autoscaling:{R}:{A}:autoScalingGroup:0:autoScalingGroupName/{HOST}</AutoScalingGroupARN><MinSize>0</MinSize><MaxSize>1</MaxSize>"
        f"<DesiredCapacity>0</DesiredCapacity><DefaultCooldown>300</DefaultCooldown><AvailabilityZones><member>{R}a</member></AvailabilityZones>"
        f"<HealthCheckType>EC2</HealthCheckType><CreatedTime>{DATE}</CreatedTime><VPCZoneIdentifier>subnet-01</VPCZoneIdentifier>"
        "<LaunchTemplate><LaunchTemplateId>lt-01</LaunchTemplateId><Version>1</Version></LaunchTemplate></member></AutoScalingGroups>",
        "DescribeInstanceRefreshes": "<InstanceRefreshes></InstanceRefreshes>",
        "DescribeLifecycleHooks": "<LifecycleHooks></LifecycleHooks>",
        "DescribeNotificationConfigurations": "<NotificationConfigurations></NotificationConfigurations>",
        "DescribePolicies": "<ScalingPolicies></ScalingPolicies>",
        "DescribeScheduledActions": "<ScheduledUpdateGroupActions></ScheduledUpdateGroupActions>",
        "DescribeTags": "<Tags></Tags>",
        "DescribeTrafficSources": "<TrafficSources></TrafficSources>",
        "DescribeWarmPool": "",
    }
    return query_answer(operation, answers[operation]) if operation in answers else None


def sns_answer(operation: str, params: Mapping[str, Any]) -> str | None:
    attributes = {"TopicArn": TOPIC_ARN, "Owner": A, "Policy": EMPTY_POLICY}
    answers = {
        "GetTopicAttributes": "<Attributes>"
        + "".join(f"<entry><key>{key}</key><value>{escape(value)}</value></entry>" for key, value in attributes.items())
        + "</Attributes>",
        "ListTagsForResource": "<Tags></Tags>",
        "GetDataProtectionPolicy": "<DataProtectionPolicy></DataProtectionPolicy>",
    }
    return query_answer(operation, answers[operation]) if operation in answers else None


def ssm_answer(operation: str, params: Mapping[str, Any]) -> str | None:
    name = params.get("Name", "")
    document = {"Name": name, "DocumentType": "Session", "DocumentFormat": "JSON", "Status": "Active", "DocumentVersion": "1"}
    answers: dict[str, object] = {
        "GetParameter": {"Parameter": {"Name": name, "Type": "String", "Value": "ami-0123456789abcdef0", "Version": 1}},
        "DescribeDocument": {"Document": {**document, "DefaultVersion": "1", "LatestVersion": "1", "Owner": A}},
        "GetDocument": {**document, "Content": "{}"},
        "DescribeDocumentPermission": {"AccountIds": []},
        "ListTagsForResource": {"TagList": []},
    }
    return json.dumps(answers[operation]) if operation in answers else None


def glue_answer(operation: str, params: Mapping[str, Any]) -> str | None:
    answers: dict[str, object] = {"GetDatabase": {"Database": {"Name": DATABASE, "CatalogId": A}}, "GetTags": {"Tags": {"Project": P}}}
    return json.dumps(answers[operation]) if operation in answers else None


def athena_answer(operation: str, params: Mapping[str, Any]) -> str | None:
    answers: dict[str, object] = {
        "GetWorkGroup": {"WorkGroup": {"Name": WORKGROUP, "State": "ENABLED", "Configuration": {}}},
        "ListTagsForResource": {"Tags": []},
    }
    return json.dumps(answers[operation]) if operation in answers else None


def budgets_answer(operation: str, params: Mapping[str, Any]) -> str | None:
    budget = {"BudgetName": BUDGET_NAME, "BudgetType": "COST", "TimeUnit": "QUARTERLY", "BudgetLimit": {"Amount": "150", "Unit": "USD"}}
    answers: dict[str, object] = {
        "DescribeBudget": {"Budget": {**budget, "TimePeriod": {"Start": 1700000000, "End": 3700000000}}},
        "DescribeNotificationsForBudget": {"Notifications": [{"NotificationType": "ACTUAL", "ComparisonOperator": "GREATER_THAN", "Threshold": 80}]},
        "DescribeSubscribersForNotification": {"Subscribers": [{"SubscriptionType": "SNS", "Address": TOPIC_ARN}]},
        "ListTagsForResource": {"ResourceTags": []},
    }
    return json.dumps(answers[operation]) if operation in answers else None


ANSWERS = {
    "athena": athena_answer,
    "autoscaling": autoscaling_answer,
    "budgets": budgets_answer,
    "ec2": ec2_answer,
    "glue": glue_answer,
    "iam": iam_answer,
    "sns": sns_answer,
    "ssm": ssm_answer,
    "sts": sts_answer,
}


class Server(ThreadingHTTPServer):
    daemon_threads = True
    recording: Recording
    objects: dict[str, bytes]
    guard: threading.Lock


class Handler(BaseHTTPRequestHandler):
    """Answer one AWS request and record it. The signing service comes from the SigV4 credential scope, the operation from the target header or the form."""

    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def reply(self, status: int, body: bytes = b"", content_type: str = "text/xml") -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("ETag", '"stand-in"')
        self.send_header("Content-Length", "0" if self.command == "HEAD" else str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def handle_any(self) -> None:
        server = cast(Server, self.server)
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        scope = self.headers.get("Authorization", "").split("/")
        service = scope[3] if len(scope) > 3 else "unsigned"
        with server.guard:
            if service == "s3":
                self.object_call(server, body)
                return
            target = self.headers.get("X-Amz-Target")
            if target:
                call = Call(service, target.rsplit(".", 1)[-1], json.loads(body or b"{}"))
            else:
                params = {key: values[0] for key, values in parse_qs(body.decode()).items()}
                call = Call(service, params.pop("Action", ""), params)
            server.recording.calls.append(call)
            answer = ANSWERS[service](call.operation, call.params) if service in ANSWERS else None
            if answer is None:
                server.recording.unanswered.append(call)
                self.reply(400)
                return
            self.reply(200, answer.encode(), "application/x-amz-json-1.1" if target else "text/xml")

    def object_call(self, server: Server, body: bytes) -> None:
        parts = urlsplit(self.path)
        query = parse_qs(parts.query)
        bucket, _, key = parts.path.lstrip("/").partition("/")
        if "list-type" in query:
            server.recording.calls.append(Call("s3", "ListObjectsV2", {"bucket": bucket, "prefix": (query.get("prefix") or [""])[0]}))
            self.reply(
                200,
                f"<ListBucketResult><Name>{bucket}</Name><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>".encode(),
            )
            return
        operation = {"GET": "GetObject", "HEAD": "HeadObject", "PUT": "PutObject", "DELETE": "DeleteObject"}.get(self.command, self.command)
        call = Call("s3", operation, {"bucket": bucket, "key": key})
        server.recording.calls.append(call)
        if not key or set(query) - {"x-id"}:
            server.recording.unanswered.append(call)
            self.reply(400)
        elif self.command == "PUT":
            server.objects[key] = body
            self.reply(200)
        elif self.command == "DELETE":
            server.objects.pop(key, None)
            self.reply(204)
        elif key in server.objects:
            self.reply(200, server.objects[key], "application/octet-stream")
        else:
            self.reply(404, b"<Error><Code>NoSuchKey</Code></Error>")


for method in ("GET", "POST", "PUT", "HEAD", "DELETE"):
    setattr(Handler, f"do_{method}", Handler.handle_any)


@contextlib.contextmanager
def stand_in(objects: dict[str, bytes]) -> Iterator[tuple[str, Recording]]:
    server = Server(("127.0.0.1", 0), Handler)
    server.recording, server.objects, server.guard = Recording(), objects, threading.Lock()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", server.recording
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


def state_document(resources: Mapping[str, tuple[int, Mapping[str, str]]]) -> bytes:
    """A state with one resource of each type, at an address the configuration does not use: the plan refreshes each and then plans its removal."""
    entries = [
        {
            "mode": "managed",
            "type": kind,
            "name": "plan_path",
            "provider": AWS_PROVIDER,
            "instances": [{"schema_version": version, "attributes": {"region": R, **attributes}}],
        }
        for kind, (version, attributes) in resources.items()
    ]
    return json.dumps(
        {"version": 4, "terraform_version": "1.16.4", "serial": 1, "lineage": LINEAGE, "outputs": {}, "resources": entries, "check_results": None}
    ).encode()


def backend_profile(work: Path) -> tuple[str, list[str]]:
    """The profile ``state_migration`` signs the IAM stack's backend with. A refusal is a problem and the plan signs as the project."""
    root = work / "settings"
    root.mkdir()
    (root / ".env").write_text(
        f"AWS_REGION={R}\nAWS_PROFILE={PROFILE}\nAWS_ACCOUNT_ID={A}\nPROJECT_NAME={P}\nS3_BUCKET={B}\nENVIRONMENT={E}\n", encoding="utf-8"
    )
    try:
        # The key of the caller's environment belongs to its own deployment, not to this one.
        with mock.patch.dict(os.environ):
            os.environ.pop(data_key.VARIABLE, None)
            profile = state_migration.load_settings(root, "iam").profile
    except state_migration.Stopped as stop:
        return PROFILE, [f"IAM plan path: the state migration does not sign the iam backend as the project profile ({stop.line})"]
    return profile, [] if profile == PROFILE else [f"IAM plan path: the state migration signs the iam backend as {profile}, not as the project profile"]


def declared_types(repository: Path) -> set[str]:
    addresses = terraform.graph_addresses(terraform.initialized_iam_stack(repository))
    return {address.split(".", 1)[0] for address in addresses if not address.startswith(("data.", "module."))}


@functools.cache
def recorded_plan(repository: Path = REPO_ROOT) -> Recording:
    """Plan the IAM stack of ``repository`` against the stand-in once per process and return the calls, with what kept the plan from completing."""
    declared = declared_types(repository)
    with temporary_workspace("iam_plan_path_") as work:
        profile, problems = backend_profile(work)
        terraform.copy_stack(repository, work, (STACK,))
        directory = work / STACK
        (directory / "backend.tf").write_text(state_migration.backend_text("iam"), encoding="utf-8")
        (directory / "plan_path.auto.tfvars.json").write_text(json.dumps(VARIABLES), encoding="utf-8")
        credentials, settings = work / "aws_credentials", work / "aws_config"
        credentials.write_text(f"[{PROFILE}]\naws_access_key_id=AKIASTANDIN\naws_secret_access_key=stand-in\n", encoding="utf-8")
        settings.write_text(f"[profile {PROFILE}]\nregion={R}\n", encoding="utf-8")
        with stand_in({state_migration.state_key("iam"): state_document(RESOURCES)}) as (endpoint, recording):
            recording.problems += problems
            recording.problems += [
                f"IAM plan path: the stack declares {kind} and RESOURCES holds no instance of it" for kind in sorted(declared - RESOURCES.keys())
            ]
            recording.problems += [f"IAM plan path: RESOURCES holds {kind}, which the stack no longer declares" for kind in sorted(RESOURCES.keys() - declared)]
            environment = {
                **terraform.environment(),
                "AWS_SHARED_CREDENTIALS_FILE": str(credentials),
                "AWS_CONFIG_FILE": str(settings),
                "AWS_ENDPOINT_URL": endpoint,
                "AWS_MAX_ATTEMPTS": "1",
            }
            init = [
                "init",
                "-input=false",
                "-no-color",
                "-lockfile=readonly",
                f"-backend-config=bucket={B}",
                f"-backend-config=region={R}",
                f"-backend-config=profile={profile}",
            ]
            plan = ["plan", "-input=false", "-no-color", "-detailed-exitcode"]
            for arguments, expected in (([*init, "-backend-config=use_path_style=true"], 0), (plan, CHANGES_PRESENT)):
                try:
                    result = run_command("terraform", [f"-chdir={directory}", *arguments], env=environment, timeout=PLAN_SECONDS)
                except TimeoutExpired:
                    recording.problems.append(f"IAM plan path: terraform {arguments[0]} did not end within {PLAN_SECONDS:.0f} seconds")
                    break
                if result.returncode != expected:
                    recording.problems.append(
                        f"IAM plan path: terraform {arguments[0]} exited {result.returncode}: {terraform.first_lines(result.stderr or result.stdout)}"
                    )
                    break
                if arguments is plan:
                    present = set(re.findall(r"# (\w+)\.plan_path will be destroyed", result.stdout))
                    recording.problems += [f"IAM plan path: the refresh did not keep {kind}" for kind in sorted(RESOURCES.keys() - present)]
            recording.problems += [f"IAM plan path: the stand-in answers no {call.service} {call.operation}" for call in recording.unanswered]
        return recording


def arn(service: str, resource: str, *, region: str = R, account: str = A) -> str:
    return f"arn:aws:{service}:{region}:{account}:{resource}"


def s3_requests(call: Call) -> list[Request]:
    bucket = f"arn:aws:s3:::{call.params['bucket']}"
    if call.operation == "ListObjectsV2":
        return [build_request("s3:ListBucket", bucket, region=R, extra={"s3:prefix": call.params["prefix"]})]
    action = {"GetObject": "GetObject", "HeadObject": "GetObject", "PutObject": "PutObject", "DeleteObject": "DeleteObject"}[call.operation]
    return [build_request(f"s3:{action}", f"{bucket}/{call.params['key']}", region=R)]


def named_resources(call: Call) -> list[str]:
    """The resources IAM authorizes one call against. ``*`` is an action without resource-level permissions. An unmapped call raises ``KeyError``."""
    params = call.params
    if call.service in ("ec2", "autoscaling"):
        if not call.operation.startswith("Describe"):
            raise KeyError(call.operation)
        return ["*"]
    if call.service == "iam":
        if "RoleName" in params:
            return [f"arn:aws:iam::{A}:role/{params['RoleName']}"]
        if "InstanceProfileName" in params:
            return [f"arn:aws:iam::{A}:instance-profile/{params['InstanceProfileName']}"]
        return [str(params.get("PolicyArn") or params["OpenIDConnectProviderArn"])]
    if call.service == "sns":
        return [str(params.get("TopicArn") or params["ResourceArn"])]
    if call.service == "ssm":
        if call.operation == "GetParameter":
            name = str(params["Name"])
            return [arn("ssm", f"parameter{name}", account="" if name.startswith("/aws/service/") else A)]
        return [arn("ssm", f"document/{params.get('Name') or params['ResourceId']}")]
    if call.service == "glue":
        if call.operation == "GetTags":
            return [str(params["ResourceArn"])]
        return [arn("glue", "catalog"), arn("glue", f"database/{params['Name']}")]
    if call.service == "athena":
        return [str(params["ResourceARN"]) if "ResourceARN" in params else arn("athena", f"workgroup/{params['WorkGroup']}")]
    if call.service == "budgets":
        return [str(params["ResourceARN"]) if "ResourceARN" in params else f"arn:aws:budgets::{A}:budget/{params['BudgetName']}"]
    raise KeyError(call.service)


# The API operations whose IAM action has another name.
ACTIONS = {
    "budgets:DescribeBudget": "budgets:ViewBudget",
    "budgets:DescribeNotificationsForBudget": "budgets:ViewBudget",
    "budgets:DescribeSubscribersForNotification": "budgets:ViewBudget",
}


def requests_of(call: Call) -> list[Request]:
    """The requests IAM decides for one call. An existing resource carries the project tag; ``sts:GetCallerIdentity`` needs no permission."""
    if call.service == "s3":
        return s3_requests(call)
    if (call.service, call.operation) == ("sts", "GetCallerIdentity"):
        return []
    name = f"{call.service}:{call.operation}"
    found = []
    for resource in named_resources(call):
        tagged = resource != "*" and resource != arn("glue", "catalog")
        found.append(build_request(ACTIONS.get(name, name), resource, region=R, extra={"aws:ResourceTag/Project": P} if tagged else None))
    return found


@functools.cache
def state_statements(repository: Path = REPO_ROOT) -> tuple[dict[str, Any], ...]:
    """The state statements of the bucket policy, as Terraform evaluates ``local.state_statements`` of the storage stack with the state prefix on."""
    with temporary_workspace("state_statements_") as work:
        # kms.tf reads the two key tables beside it. The state of this copy is a local file, so the state bucket of backend.tf stays out.
        sources = [path for path in (repository / "infra").glob("*.tf") if path.name != "backend.tf"]
        for path in [*sources, *(repository / "infra").glob("kms_key_*.json"), repository / "infra/.terraform.lock.hcl"]:
            (work / path.name).write_bytes(path.read_bytes())
        terraform.initialize(work)
        instances = [{"schema_version": 0, "attributes": {"id": B, "bucket": B, "arn": f"arn:aws:s3:::{B}"}}]
        bucket = {"mode": "managed", "type": "aws_s3_bucket", "name": "data", "provider": AWS_PROVIDER, "instances": instances}
        state = {"version": 4, "terraform_version": "1.16.4", "serial": 1, "lineage": LINEAGE, "outputs": {}, "resources": [bucket]}
        (work / "terraform.tfstate").write_text(json.dumps(state), encoding="utf-8")
        return tuple(terraform.console_json(work, "local.state_statements", STORAGE_VARIABLES))


def bucket_policy_for(statements: Sequence[Mapping[str, Any]], principal: str) -> dict[str, Any]:
    """The statements of a bucket policy that apply to ``principal``, without their Principal element, for the identity policy evaluator."""
    applying = []
    for statement in statements:
        named = statement["Principal"]
        if named == "*" or principal in as_list(named["AWS"]):
            applying.append({key: copy.deepcopy(value) for key, value in statement.items() if key != "Principal"})
    return {"Statement": applying}


def decide_as(principal: str, identity: Sequence[Mapping[str, Any]], statements: Sequence[Mapping[str, Any]], request: Request) -> Decision:
    """Decide a request of a principal in the bucket's own account: a deny of either policy wins, else an allow of either is enough."""
    if not request.action.startswith("s3:"):
        return decide(identity, request)
    signed = Request(request.action, request.resource, merged_context(request.context, {"aws:PrincipalArn": (principal,)}))
    return decide([*identity, bucket_policy_for(statements, principal)], signed)


def check_recording(recording: Recording, identity: Sequence[Mapping[str, Any]], statements: Sequence[Mapping[str, Any]]) -> list[str]:
    """One problem for each call of the recording that the project user is not allowed, and for each call without a mapping to an IAM request."""
    problems = list(recording.problems)
    for call in recording.calls:
        if call in recording.unanswered:
            continue
        try:
            requests = requests_of(call)
        except KeyError:
            problems.append(f"IAM plan path: {call.service} {call.operation} has no mapping to an IAM request")
            continue
        for request in requests:
            decision = decide_as(USER, identity, statements, request)
            if not decision.allowed:
                problems.append(
                    f"IAM plan path: the project profile is not allowed {request.action} on {request.resource} ({decision.effect} {list(decision.statements)})"
                )
    return list(dict.fromkeys(problems))


def check_iam_plan_path(documents: dict[str, dict[str, Any]], repository: Path = REPO_ROOT) -> list[str]:
    """Every AWS call of ``terraform plan`` for the IAM stack against the project user's policies and the state statements of the bucket policy."""
    return check_recording(recorded_plan(repository), pc.principals(documents)["user"], state_statements(repository))
