"""Render and plan the whole project for two sets in one AWS account and region, and refuse every name that the two would share.

A person may set the project up beside a set that exists, under another ``PROJECT_NAME``. Every value of ``.env`` then differs, but a name that a committed
file fixes does not. This run renders both sets with ``run_project_name_e2e.render_project`` (the real renderers, a real Terraform plan of every stack on a
mock provider, no call to AWS) and compares:

1. the names that AWS holds once for an account, a region or a parent, for every planned resource (``NAMED_BY``)
2. every ARN without a wildcard, every parameter name, log group and tag value in the plans, the rendered inputs and the rendered policies
3. every name that a stack exports
4. the Glue databases and the Athena workgroup that a set plans, against the names that its containers use (``glue_problems``)
5. every grant of a role, a policy, a permissions boundary and the project user of one set against the resources of the other (``reached``)
6. every bucket, key and topic policy and every trust policy of one set against the identities of the other (``let_in_by_resources``)

An ARN with a wildcard names no resource. It is a grant, and point 5 decides what a grant reaches with the project's policy evaluator. Two patterns that some
ARN matches both count as reached (``meet``). A resource belongs to the set whose name begins the part of the ARN that names it (``naming_part``), whatever
stands behind that part. A name or a policy that a plan does not give and a type that no table names are refused.

What a set must hold comes from the sources (``absent``): a plan of each stack with every resource block of its Terraform files, and every policy, boundary and
input file that the renderers write. A block that no plan makes must be on the reviewed list ``NOT_PLANNED``, both sets must make the same resources, and each
stack must make the reviewed number of them (``RESOURCES``), so an item of a repeated block cannot leave both sets unseen.

A value that both sets hold must be on the reviewed list ``SHARED``, which gives the reason of each. The list is exact: an entry that nothing uses any more is
refused, and so is a resource type that no table names. ``REACHED`` is the same kind of list for the requests of points 5 and 6. An entry holds for one kind of
identity, one statement and one place (a trust of the sign-in provider: for one role), and only while the statement holds exactly the conditions of the entry.
Only a condition of ``NARROWING`` may stand beside them. No output of one set may hold the project name or the bucket of the other.

Run: ``.venv/bin/python -m scripts.infrastructure.run_two_sets_e2e --output-directory data/e2e/<new folder>``
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from functools import cache
from pathlib import Path
from typing import Any, NamedTuple

from infra.iam.scripts.render_policy import POLICIES_DIRECTORY, TEMPLATE_PREFIX
from orchestration.interface import GLUE_NAME_VARIABLE, PLACE, glue_name
from scripts.infrastructure import terraform_eval
from scripts.infrastructure.github_stand_in import REPOSITORY
from scripts.infrastructure.policy_evaluator import POLICY_VARIABLE, Request, as_list, decide, decide_bounded, glob_match, merged_context, statement_matches
from scripts.infrastructure.policy_workspace import temporary_workspace
from scripts.infrastructure.render_project_config import GITHUB_PROVIDER_KEY, STAND_IN_GITHUB_SUBJECT
from scripts.infrastructure.run_project_name_e2e import REPO_ROOT, Deployment, ProjectNameError, render_project
from scripts.infrastructure.stack_settings import stack_resources
from scripts.infrastructure.state_migration import STACKS

ACCOUNT, REGION, ENVIRONMENT = "222222222222", "us-east-2", "dev"
PROVIDER = f"arn:aws:iam::{ACCOUNT}:oidc-provider/token.actions.githubusercontent.com"
SCALING_ROLE = f"arn:aws:iam::{ACCOUNT}:role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling"
FIRST = Deployment("infection_rates", ENVIRONMENT, ACCOUNT, REGION, "infection-rates-example")
SECOND = Deployment(
    "ward_reports", ENVIRONMENT, ACCOUNT, REGION, "ward-reports-example", key_id="4567cdef-4567-4567-89ab-456789abcdef",
    extra=(
        (GITHUB_PROVIDER_KEY, PROVIDER),
        *((f"{name}_SECRET_NAME", f"ward_reports_{name.lower()}") for name in ("DHI_TOKEN", "BLS", "CENSUS", "HUD", "JEV")),
    ),
)  # fmt: skip
HERE = f"{REGION}:{ACCOUNT}"
# The attribute that names a resource of each type, with the ARNs of that name after "arn:aws:". AWS holds the name once for an account, a region or the parent
# that it belongs to. A type with an ID in its ARN, or with the ARN of its parent, has the attribute alone.
NAMED_BY: dict[str, tuple[str, ...]] = {
    "aws_athena_workgroup": ("name", f"athena:{HERE}:workgroup/{{}}"),
    "aws_autoscaling_group": ("name", f"autoscaling:{HERE}:autoScalingGroup:*:autoScalingGroupName/{{}}"),
    "aws_budgets_budget": ("name", f"budgets::{ACCOUNT}:budget/{{}}"),
    "aws_cloudwatch_log_group": ("name", f"logs:{HERE}:log-group:{{}}", f"logs:{HERE}:log-group:{{}}:*"),
    "aws_ecr_lifecycle_policy": ("repository",),
    "aws_ecr_repository": ("name", f"ecr:{HERE}:repository/{{}}"),
    "aws_ecs_capacity_provider": ("name", f"ecs:{HERE}:capacity-provider/{{}}"),
    "aws_ecs_cluster": ("name", *(f"ecs:{HERE}:{kind}" for kind in ("cluster/{}", "container-instance/{}/*", "service/{}/*", "task/{}/*"))),
    "aws_ecs_cluster_capacity_providers": ("cluster_name",),
    "aws_ecs_service": ("cluster",),
    "aws_ecs_task_definition": ("family", f"ecs:{HERE}:task-definition/{{}}:*"),
    "aws_glue_catalog_database": ("name", f"glue:{HERE}:database/{{}}", f"glue:{HERE}:table/{{}}/*"),
    "aws_iam_instance_profile": ("name", f"iam::{ACCOUNT}:instance-profile/{{}}"),
    "aws_iam_openid_connect_provider": ("url",),
    "aws_iam_policy": ("name", f"iam::{ACCOUNT}:policy/{{}}"),
    "aws_iam_role": ("name", f"iam::{ACCOUNT}:role/{{}}"),
    "aws_iam_role_policy": ("role",),
    "aws_iam_role_policy_attachment": ("role",),
    "aws_kms_alias": ("name", f"kms:{HERE}:{{}}"),
    "aws_launch_template": ("name",),
    "aws_s3_bucket": ("bucket", "s3:::{}", "s3:::{}/*"),
    "aws_security_group": ("name",),
    "aws_sns_topic": ("name", f"sns:{HERE}:{{}}"),
    "aws_sns_topic_subscription": ("topic_arn",),
    "aws_ssm_document": ("name", f"ssm:{HERE}:document/{{}}"),
}
# The types with no name of their own. AWS gives each an ID when it is made, and the configuration reaches it through the resource it belongs to.
UNNAMED = frozenset(
    {
        *(
            "aws_dlm_lifecycle_policy",
            "aws_ebs_volume",
            "aws_eip",
            "aws_internet_gateway",
            "aws_kms_key",
            "aws_network_interface",
            "aws_route",
            "aws_route_table",
        ),
        *("aws_route_table_association", "aws_s3_bucket_lifecycle_configuration", "aws_s3_bucket_logging", "aws_s3_bucket_ownership_controls"),
        *("aws_s3_bucket_policy", "aws_s3_bucket_public_access_block", "aws_s3_bucket_server_side_encryption_configuration", "aws_s3_bucket_versioning"),
        *("aws_sns_topic_policy", "aws_subnet", "aws_vpc", "aws_vpc_endpoint", "aws_vpc_security_group_egress_rule"),
        *("aws_vpc_security_group_ingress_rule", "terraform_data"),
    }
)
# What both sets may hold, as <kind> <value>, with the reason.
SHARED = {
    f"arn arn:aws:glue:{REGION}:{ACCOUNT}:catalog": "An account and region have one Glue catalog. The names of its databases belong to the sets.",
    f"arn {PROVIDER}": "An account has one GitHub sign-in provider. The second set names it in .env and does not make it.",
    f"arn {SCALING_ROLE}": "AWS makes one such role for an account and each key policy lets it use the key of its set. No stack makes or removes it.",
    f"arn arn:aws:iam::{ACCOUNT}:root": "The key policies name the account itself. Its roles then need a grant in their own policies.",
    f"arn arn:aws:ssm:{REGION}::parameter/aws/service/ecs/optimized-ami/amazon-linux-2023/arm64/recommended/image_id": "AWS publishes it for every account.",
    "parameter /data": "A folder on the host of each set and no parameter.",
}
# The resource blocks of the sources that no plan of the two sets makes, with the reason. A block that a plan makes again must leave the list.
NOT_PLANNED = {
    **dict.fromkeys(
        (
            "aws_security_group.athena_glue_endpoint",
            "aws_vpc_endpoint.athena_glue",
            "aws_vpc_endpoint.job_interface",
            "aws_vpc_endpoint.job_s3",
            "aws_vpc_endpoint.job_ssm",
            "aws_vpc_security_group_ingress_rule.athena_glue_from_host",
            "aws_vpc_security_group_ingress_rule.job_shared_endpoints",
            "aws_vpc_security_group_ingress_rule.job_ssm",
        ),
        "The private endpoints of the jobs are off (job_endpoints_enabled).",
    ),
    "aws_iam_role_policy.airflow_launch_lineage": "The block has the count 0. It keeps an old address for the order of an apply.",
    "aws_s3_bucket_logging.data": "The access logs of the bucket are off (access_logging_enabled).",
    "aws_vpc_security_group_ingress_rule.host_owner": "No address may reach the host from outside (owner_ip_cidrs).",
}
# What only a set without the provider setting makes.
GITHUB_PROVIDER = "aws_iam_openid_connect_provider.github"
# How many resources each stack makes for a set that makes the sign-in provider too. A change that adds or removes one changes its number here.
RESOURCES = {"infra": 9, "infra/iam": 218, "infra/platform": 68, "infra/services": 28, "infra/jobs": 23, "infra/alerts": 1}
# The attribute that holds the policy of a resource or the trust of a role, which says who may use it, and the one that holds the grants of an identity.
POLICY_OF = {"aws_iam_role": "assume_role_policy", "aws_kms_key": "policy", "aws_s3_bucket_policy": "policy", "aws_sns_topic_policy": "policy"}
GRANTS_OF = {"aws_iam_policy": "policy", "aws_iam_role_policy": "policy"}


class Key(NamedTuple):
    """One allowed request: the kind of the identity or the type of the resource, the statement, the action and the place that the statement names."""

    holder: str
    sid: str
    action: str
    place: str


class Needed(NamedTuple):
    """One condition that a statement must hold: the exact operator and key, and the values that it may name. ``{project}``, ``{account}`` and ``{region}``
    stand for those of the set that the statement belongs to."""

    operator: str
    key: str
    values: tuple[str, ...]


class Reviewed(NamedTuple):
    """Why a request may reach the other set, and the conditions that keep it harmless."""

    reason: str
    needs: tuple[Needed, ...]


OWN_TAG = (Needed("StringEquals", "aws:RequestTag/Project", ("{project}",)),)
OF_THE_BUDGETS = (
    Needed("StringEquals", "aws:SourceAccount", ("{account}",)),
    Needed("ArnLike", "aws:SourceArn", ("arn:aws:budgets::{account}:*",)),
)
OF_A_TASK = (
    Needed("StringEquals", "aws:SourceAccount", ("{account}",)),
    Needed("ArnLike", "aws:SourceArn", ("arn:aws:ecs:{region}:{account}:*",)),
)
GITHUB_KEY = "token.actions.githubusercontent.com"
IMAGE_CHECKS = Needed("StringLike", f"{GITHUB_KEY}:job_workflow_ref", ("{repository}/.github/workflows/image_checks.yml@refs/heads/*",))
# Each role that GitHub may take: its environment and what else limits it.
GITHUB_ROLES: dict[str, tuple[str, tuple[Needed, ...]]] = {
    "ci_image": ("ci-image-checks", (IMAGE_CHECKS,)),
    "code_staging": ("code-staging", ()),
    "deploy": ("model-api-deploy", ()),
    "image_push": ("image-push", ()),
}


def of_the_environment(name: str) -> tuple[Needed, ...]:
    """The conditions of a role that only the jobs of one environment of the repository may take."""
    subject = f"{STAND_IN_GITHUB_SUBJECT}:environment:{name}"
    return Needed("StringEquals", f"{GITHUB_KEY}:aud", ("sts.amazonaws.com",)), Needed("StringEquals", f"{GITHUB_KEY}:sub", (subject,))


# Conditions that only make a statement narrower and are the reason of no entry.
NARROWING = {
    ("StringEquals", "aws:RequestedRegion"),
    ("ForAnyValue:StringEquals", "aws:TagKeys"),
    ("StringLikeIfExists", "ec2:CreateAction"),
}
FOR_A_DISK = (Needed("Bool", "kms:GrantIsForAWSResource", ("true",)),)
PASSED_ROLE = "The service takes a role only when a caller passes it, and iam:PassRole of each set names the roles of that set."
ONE_REPOSITORY = "GitHub's side of one repository serves one set, and the two sets of this run name the same made-up repository."
SCALING = "An account has one Auto Scaling role. It starts the hosts of every set and needs the key of each set for their disks."
# What one set may ask about the other, by the reason and the conditions that it needs: the actions, by the kind of the identity or the type of the resource,
# the statement and the place that the statement names, "" for all ("*").
REACHED_FOR: dict[tuple[str, tuple[Needed, ...]], dict[tuple[str, str, str], str]] = {
    ("AWS cannot limit the call to a resource. It lists or describes and changes nothing.", ()): {
        ("boundary", "DescribeTaskDefinitions", ""): "ecs:DescribeTaskDefinition",
        ("boundary", "DescribeTaskDefinitionsAndHostGroup", ""): "autoscaling:DescribeAutoScalingGroups ecs:DescribeTaskDefinition",
        ("boundary", "RegionalCallsWithoutResource", ""): (
            "ec2:DescribeAddresses ec2:DescribeInstances ec2:DescribeNetworkInterfaces ec2:DescribeSnapshots ec2:DescribeVolumes"
        ),
        ("boundary", "RegionalReads", ""): (
            "autoscaling:DescribeAutoScalingGroups autoscaling:DescribeAutoScalingInstances autoscaling:DescribeScalingActivities "
            "dlm:GetLifecyclePolicies ec2:DescribeAddresses ec2:DescribeAddressesAttribute ec2:DescribeAvailabilityZones ec2:DescribeInstances "
            "ec2:DescribeInternetGateways ec2:DescribeNetworkInterfaces ec2:DescribeRouteTables ec2:DescribeSecurityGroupRules "
            "ec2:DescribeSecurityGroups ec2:DescribeSnapshots ec2:DescribeSubnets ec2:DescribeTags ec2:DescribeVolumes "
            "ec2:DescribeVolumesModifications ec2:DescribeVpcs ecs:DescribeTaskDefinition ecs:ListClusters ecs:ListTaskDefinitionFamilies "
            "ecs:ListTaskDefinitions logs:DescribeLogGroups"
        ),
        ("project user", "Describe", ""): (
            "ec2:DescribeAddresses ec2:DescribeAddressesAttribute ec2:DescribeAvailabilityZones ec2:DescribeInstanceTypeOfferings "
            "ec2:DescribeInstances ec2:DescribeInternetGateways ec2:DescribeLaunchTemplateVersions ec2:DescribeLaunchTemplates "
            "ec2:DescribeNetworkAcls ec2:DescribeNetworkInterfaceAttribute ec2:DescribeNetworkInterfaces ec2:DescribePrefixLists "
            "ec2:DescribeRouteTables ec2:DescribeSecurityGroupRules ec2:DescribeSecurityGroups ec2:DescribeSnapshots ec2:DescribeSubnets "
            "ec2:DescribeTags ec2:DescribeVolumes ec2:DescribeVolumesModifications ec2:DescribeVpcEndpointServices ec2:DescribeVpcEndpoints "
            "ec2:DescribeVpcs"
        ),
        ("project user", "DescribeAutoScaling", ""): (
            "autoscaling:DescribeAutoScalingGroups autoscaling:DescribeAutoScalingInstances autoscaling:DescribeInstanceRefreshes "
            "autoscaling:DescribeLifecycleHooks autoscaling:DescribeNotificationConfigurations autoscaling:DescribePolicies "
            "autoscaling:DescribeScalingActivities autoscaling:DescribeScheduledActions autoscaling:DescribeTags autoscaling:DescribeTrafficSources "
            "autoscaling:DescribeWarmPool"
        ),
        ("project user", "DescribeLogGroups", ""): "logs:DescribeLogGroups",
        ("project user", "DescribeParameterMetadata", ""): "ssm:DescribeParameters",
        ("project user", "ListAliasesInTheProjectRegion", ""): "kms:ListAliases",
        ("project user", "ListSnapshotSchedules", ""): "dlm:GetLifecyclePolicies",
        ("project user", "Read", ""): "ecs:DescribeTaskDefinition ecs:ListClusters ecs:ListTaskDefinitionFamilies ecs:ListTaskDefinitions",
        ("role", "DescribeHostGroup", ""): "autoscaling:DescribeAutoScalingGroups",
        ("role", "DescribeHostJobRevisions", ""): "ecs:DescribeTaskDefinition",
        ("role", "DescribeTaskDefinitions", ""): "ecs:DescribeTaskDefinition",
        ("role", "FindOwnDataVolumeAndAddress", ""): "ec2:DescribeAddresses ec2:DescribeVolumes",
        ("role", "FindOwnNetworkInterface", ""): "ec2:DescribeNetworkInterfaces",
        ("role", "ReadVolumesAndSnapshots", ""): "ec2:DescribeInstances ec2:DescribeSnapshots ec2:DescribeVolumes",
    },
    ("AWS cannot limit the call to a resource. It gives the caller a sign-in, an address or a channel of its own.", ()): {
        ("boundary", "EcrToken", ""): "ecr:GetAuthorizationToken",
        ("boundary", "RegionalCallsWithoutResource", ""): (
            "ecr:GetAuthorizationToken ecs:DiscoverPollEndpoint ssmmessages:CreateControlChannel ssmmessages:CreateDataChannel ssmmessages:OpenControlChannel"
        ),
        ("boundary", "RegionalReads", ""): "ecr:GetAuthorizationToken",
        ("project user", "GetRegistryLoginToken", ""): "ecr:GetAuthorizationToken",
        ("role", "EcrToken", ""): "ecr:GetAuthorizationToken",
        ("role", "FindPollEndpoint", ""): "ecs:DiscoverPollEndpoint",
        ("role", "GetRegistryToken", ""): "ecr:GetAuthorizationToken",
        ("role", "ImageAuthentication", ""): "ecr:GetAuthorizationToken",
        ("role", "SessionManagerChannels", ""): "ssmmessages:CreateControlChannel ssmmessages:CreateDataChannel ssmmessages:OpenControlChannel",
    },
    ("The agent of the host opens the channel of a session that was sent to it. The host must name its session as * because AWS makes the name later.", ()): {
        ("boundary", "RegionalCallsWithoutResource", ""): "ssmmessages:OpenDataChannel",
        ("role", "SessionManagerChannels", ""): "ssmmessages:OpenDataChannel",
    },
    ("AWS can limit the call, but it tells only the DNS switches of a VPC or the state of an alarm, and this project makes no alarm.", ()): {
        ("boundary", "RegionalReads", ""): "cloudwatch:DescribeAlarms ec2:DescribeVpcAttribute",
        ("project user", "Describe", ""): "ec2:DescribeVpcAttribute",
        ("project user", "DescribeAlarms", ""): "cloudwatch:DescribeAlarms",
    },
    ("The call makes a new resource, which must carry the Project tag of this set. It changes no resource that exists.", OWN_TAG): {
        ("boundary", "CreateProjectSnapshots", "snapshot/*"): "ec2:CreateSnapshot",
        ("project user", "CreateAndTag", "*/*"): (
            "ec2:AllocateAddress ec2:CreateInternetGateway ec2:CreateLaunchTemplate ec2:CreateNetworkInterface ec2:CreateRouteTable "
            "ec2:CreateSecurityGroup ec2:CreateSubnet ec2:CreateVolume ec2:CreateVpc ec2:CreateVpcEndpoint"
        ),
        ("project user", "CreateTaggedMirrorDatabases", "database/*"): "glue:CreateDatabase",
        ("project user", "CreateTaggedSnapshotSchedule", ""): "dlm:CreateLifecyclePolicy",
        ("project user", "CreateTaggedWorkgroups", "workgroup/*"): "athena:CreateWorkGroup",
        ("role", "CreateTaggedSnapshots", "snapshot/*"): "ec2:CreateSnapshot",
    },
    ("An account and region have one Glue catalog. AWS asks for it beside the database and the table of the call, which belong to one set.", ()): {
        ("boundary", "ProjectCatalogTables", "catalog"): "glue:CreateTable glue:GetDatabase glue:GetDatabases glue:GetTable glue:GetTables glue:UpdateTable",
        ("project user", "UseTheCatalog", "catalog"): "glue:CreateDatabase glue:DeleteDatabase glue:GetDatabase glue:UpdateDatabase",
        ("role", "ReadMirrorDatabase", "catalog"): "glue:GetDatabase",
        ("role", "ReadMirrorRegistrations", "catalog"): "glue:GetDatabase glue:GetDatabases glue:GetTable glue:GetTables",
        ("role", "RegisterListedTables", "catalog"): "glue:CreateTable glue:GetTable glue:UpdateTable",
    },
    ("An account has one GitHub sign-in provider. The project user may only read it.", ()): {
        ("project user", "ReadGithubProvider", "oidc-provider/token.actions.githubusercontent.com"): (
            "iam:GetOpenIDConnectProvider iam:ListOpenIDConnectProviderTags"
        ),
    },
    ("AWS publishes the parameter for every account.", ()): {
        ("project user", "ReadHostImage", "parameter/aws/service/ecs/optimized-ami/amazon-linux-2023/arm64/recommended/image_id"): "ssm:GetParameter",
        ("project user", "ReadPublicEcsParameters", "parameter/aws/service/ecs/*"): "ssm:GetParameters",
    },
    (PASSED_ROLE, ()): {
        ("aws_iam_role", "", "dlm.amazonaws.com"): "sts:AssumeRole",
        ("aws_iam_role", "", "ec2.amazonaws.com"): "sts:AssumeRole",
    },
    (PASSED_ROLE, OF_A_TASK): {
        ("aws_iam_role", "", "ecs-tasks.amazonaws.com"): "sts:AssumeRole",
    },
    **{
        (ONE_REPOSITORY, (*of_the_environment(environment), *more)): {
            ("aws_iam_role", f'aws_iam_role.github["{role}"]', PROVIDER): "sts:AssumeRoleWithWebIdentity",
        }
        for role, (environment, more) in GITHUB_ROLES.items()
    },
    (SCALING, FOR_A_DISK): {
        ("aws_kms_key", "AutoScalingGrantsForHostVolumes", SCALING_ROLE): "kms:CreateGrant",
    },
    (SCALING, ()): {
        ("aws_kms_key", "AutoScalingUsesTheKeyForHostVolumes", SCALING_ROLE): "kms:Decrypt kms:DescribeKey kms:Encrypt kms:GenerateDataKey* kms:ReEncrypt*",
    },
    ("The budget service acts for every budget of the account. It can only send an alert to the topic, and it uses the key for that.", OF_THE_BUDGETS): {
        ("aws_kms_key", "BudgetsUsesTheKeyForBudgetAlerts", "budgets.amazonaws.com"): "kms:Decrypt kms:GenerateDataKey*",
        ("aws_sns_topic_policy", "BudgetAlerts", "budgets.amazonaws.com"): "SNS:Publish",
    },
}
REACHED = {
    Key(holder, sid, action, place): Reviewed(reason, needs)
    for (reason, needs), entries in REACHED_FOR.items()
    for (holder, sid, place), actions in entries.items()
    for action in actions.split()
}
# The condition keys whose value AWS takes from the resource, so a caller cannot choose it.
OF_THE_RESOURCE = re.compile(r"(?:aws|ec2|ecs|iam|kms|s3|ssm|secretsmanager|autoscaling):resourcetag/.*|ecs:cluster|aws:resourceaccount", re.IGNORECASE)
# AWS sends these keys only for a resource that the same request makes, so no request about a resource that exists holds them.
OF_A_NEW_RESOURCE = frozenset({"ec2:createaction", "ecs:createaction", "ec2:islaunchtemplateresource"})
# The condition keys of a resource policy whose value AWS takes from the caller or from the resource that the caller uses the service for.
OF_THE_CALLER = re.compile(r"aws:source(?!ip|vpc).*|aws:principal.*|aws:userid|aws:username|kms:encryptioncontext:.*arn", re.IGNORECASE)
SAMPLE = "sample1"
ARN = re.compile(r"arn:aws:[^\s\"',]+")
# Where a document holds a parameter name: the secret of a container, the names of the secrets stack and the inputs of a stack.
PARAMETER = re.compile(r"/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*/?")
PARAMETER_PLACES = ("infra/", "parameter names")
TAG = re.compile(r"(?:.*Tag/)?(?:Project|Name)")
# The keys of an output that hold a name of AWS. The container definitions hold paths of the host and are read by the rules above.
EXPORTED = re.compile(r"(?:.*_)?(?:name|names|arn|arns|databases|workgroup|topic|url|urls|email|bucket|user)")
CONTAINERS = re.compile(r".*container_definitions|task_definition_settings")


def leaves(node: object, path: tuple[str, ...] = ()) -> Iterator[tuple[tuple[str, ...], str]]:
    """Every text of a document with its path. A text that is itself a JSON object or list, such as a policy, is read as one."""
    if isinstance(node, Mapping):
        for key, value in node.items():
            yield from leaves(value, (*path, str(key)))
    elif isinstance(node, list):
        for value in node:
            yield from leaves(value, path)
    elif isinstance(node, str):
        if node[:1] in "{[" and node:
            try:
                yield from leaves(json.loads(node), path)
                return
            except ValueError:
                pass
        yield path, node


def planned(rendered: Mapping[str, Any]) -> Iterator[tuple[str, dict[str, Any]]]:
    """Every resource that a plan of the set makes, with its stack."""
    for name, document in rendered.items():
        if name.startswith("plan of "):
            for change in document.get("resource_changes", []):
                if change["mode"] == "managed":
                    yield name.removeprefix("plan of "), change


def absent(rendered: Mapping[str, Any], own: Deployment) -> list[str]:
    """What the sources of the project name and the outputs of the set do not hold: the plan of a stack, a resource block of it, a policy or an input file."""
    problems, off = [], NOT_PLANNED.keys() | ({GITHUB_PROVIDER} if GITHUB_PROVIDER_KEY in own.settings() else set())
    items = {stack.folder: {change["address"] for folder, change in planned(rendered) if folder == stack.folder} for stack in STACKS.values()}
    made = {folder: {address.partition("[")[0] for address in addresses} for folder, addresses in items.items()}
    sources = {folder: stack_resources(REPO_ROOT / folder) for folder in made}
    problems += [f"no stack holds this any more, remove it from the reviewed list: {address}" for address in sorted(off - set().union(*sources.values()))]
    for folder, addresses in made.items():
        wanted = RESOURCES[folder] - (GITHUB_PROVIDER in off & sources[folder])
        if len(items[folder]) != wanted:
            problems.append(
                f"the plan of {folder} for {own.project} makes {len(items[folder])} resources and not the reviewed {wanted}: read which, then correct RESOURCES"
            )
        if not addresses:
            problems.append(f"the plan of {folder} for {own.project} is missing or makes nothing, so its names were not compared")
        problems += [f"the plan of {folder} for {own.project} makes no {address}" for address in sorted(sources[folder] - addresses - off)]
    back = sorted(off & set().union(*made.values()))
    problems += [f"a plan of {own.project} makes this again, remove it from the reviewed list: {address}" for address in back]
    files = [f"{folder}/deployment.auto.tfvars.json" for folder in made] + ["parameter names of infra/secrets"]
    problems += [f"the output {name} of {own.project} is missing or empty" for name in files if not rendered.get(name)]
    for kind, templates in {"policies": POLICIES_DIRECTORY, "boundaries": POLICIES_DIRECTORY.parent / "boundary"}.items():
        for path in sorted(templates.glob(f"{TEMPLATE_PREFIX}*_policy.json")):
            name = f"{kind} of {own.project}/{own.project}_{path.name.removeprefix(TEMPLATE_PREFIX)}"
            if not (rendered.get(name) or {}).get("Statement"):
                problems.append(f"the output {name} is missing or holds no statement, so what it allows is unknown")
    return problems


def one_sided(sets: Sequence[Mapping[str, Any]]) -> list[str]:
    """Each output and each planned resource that only one of the two sets has."""
    held_by = [
        {of_other(item, own, FIRST) for item in (*rendered, *(f"{stack} {change['address']}" for stack, change in planned(rendered)))}
        for rendered, own in zip(sets, (FIRST, SECOND), strict=True)
    ]
    return [f"only one of the two sets has {item}" for item in sorted(held_by[0] ^ held_by[1]) if f" {GITHUB_PROVIDER}[" not in item]


def known(change: Mapping[str, Any], attribute: str) -> str:
    """The text that a plan gives an attribute, or "" when it gives none or AWS would only give it later."""
    value = (change["change"].get("after") or {}).get(attribute)
    return value if isinstance(value, str) and not (change["change"].get("after_unknown") or {}).get(attribute) else ""


def held(rendered: Mapping[str, Any]) -> tuple[dict[str, str], list[str]]:
    """What a set holds, as <kind> <value> with one place of each, and why a planned resource could not be compared."""
    found: dict[str, str] = {}
    refused: set[str] = set()
    for stack, change in planned(rendered):
        kind = change["type"]
        if kind in NAMED_BY:
            if value := known(change, NAMED_BY[kind][0]):
                found.setdefault(f"{kind} {value}", f"{stack} {change['address']}")
            else:
                refused.add(f"the plan of {stack} gives {change['address']} no {NAMED_BY[kind][0]}, so its name was not compared")
        elif kind not in UNNAMED:
            refused.add(f"the resource type {kind} is in no table: add the attribute that names it")
    for name, document in rendered.items():
        for path, text in leaves(document):
            place = f"{name} {'.'.join(path)}"[:200]
            for arn in ARN.findall(text):
                if not set("*?$") & set(arn):
                    found.setdefault(f"arn {arn}", place)
            if PARAMETER.fullmatch(text) and (name.startswith(PARAMETER_PLACES) or path[-1:] == ("valueFrom",)):
                found.setdefault(f"parameter {text}", place)
            if path and TAG.fullmatch(path[-1]) and "Null" not in path:
                found.setdefault(f"tag {path[-1]}={text}", place)
            if path[-1:] == ("awslogs-group",):
                found.setdefault(f"log_group {text}", place)
            if path[:1] == ("output_changes",) and path[-1] != "actions" and not CONTAINERS.fullmatch(path[1]) and any(map(EXPORTED.fullmatch, path[1:])):
                found.setdefault(f"output {text}", place)
    return found, sorted(refused)


def shared_names(first: Mapping[str, Any], second: Mapping[str, Any], reviewed: Mapping[str, str]) -> list[str]:
    """What both sets hold and the reviewed list does not, and each entry of the list that no longer applies."""
    ours, refused = held(first)
    theirs, also_refused = held(second)
    both = ours.keys() & theirs.keys()
    return [
        *sorted({*refused, *also_refused}),
        *(f"both sets hold {item}, first at {ours[item]}" for item in sorted(both - reviewed.keys())),
        *(f"the two sets no longer share this, remove it from the reviewed list: {item}" for item in sorted(reviewed.keys() - both)),
    ]


def foreign_names(rendered: Mapping[str, Any], other: Deployment) -> list[str]:
    """The texts of one set that name the project or the bucket of the other."""
    return [
        f"{name} {'.'.join(path)} names {word}"
        for name, document in rendered.items()
        for path, text in [((), name), *leaves(document)]
        for word in (other.project, other.bucket)
        if word in text
    ]


def glue_problems(rendered: Mapping[str, Any], own: Deployment) -> list[str]:
    """The Glue and Athena names that a set plans and its code would not use, and each container of a job or of Airflow that lacks the form of the names."""
    form = f"{own.project}_{PLACE}_{own.environment}"
    mirror = json.loads((REPO_ROOT / "config/lakehouse/athena_mirror.json").read_text(encoding="utf-8"))
    wanted = {
        glue_name(short, {GLUE_NAME_VARIABLE: form}) for short in [mirror["workgroup"]["name"], *(spec["database"] for spec in mirror["layers"].values())]
    }
    names, without, seen = set(), [], 0
    for _, change in planned(rendered):
        after = change["change"]["after"] or {}
        if change["type"] in ("aws_glue_catalog_database", "aws_athena_workgroup"):
            names.add(after["name"])
        for container in json.loads(after.get("container_definitions") or "[]"):
            values = {item["name"]: item["value"] for item in container.get("environment", [])}
            if change["address"].startswith("aws_ecs_task_definition.host[") or "HAI_LAUNCH_POOL" in values:
                seen += 1
                if values.get(GLUE_NAME_VARIABLE) != form:
                    without.append(f"the container {container['name']} of {after['family']} has no {GLUE_NAME_VARIABLE} of {own.project}")
    unused = [f"{own.project} plans the Glue or Athena name {name}, which its code does not use" for name in sorted(names - wanted)]
    missing = [f"the code of {own.project} uses the Glue or Athena name {name}, which no stack makes" for name in sorted(wanted - names)]
    return [*unused, *missing, *sorted(set(without)), *([] if seen else [f"no container of {own.project} uses the Glue names, so nothing was checked"])]


def words(deployment: Deployment) -> tuple[str, ...]:
    """What makes a text one of a set: its project name, its bucket or its data key."""
    return deployment.project, deployment.bucket, deployment.key_id


def of_other(text: str, own: Deployment, other: Deployment) -> str:
    """The text with each word of ``own`` replaced by the word of the other set."""
    for word, replacement in zip(words(own), words(other), strict=True):
        text = text.replace(word, replacement)
    return text


class Principal(NamedTuple):
    """The policy documents of one identity, and those of its permissions boundary: AWS allows what both allow. ``holder`` is its kind in ``Key``."""

    holder: str
    documents: Sequence[Mapping[str, Any]]
    boundary: Sequence[Mapping[str, Any]] = ()

    def allowed(self, request: Request) -> bool:
        return (decide_bounded(self.documents, self.boundary, request) if self.boundary else decide(self.documents, request)).allowed


class Found(NamedTuple):
    """A request about resources of the other set that a statement of a policy allows."""

    how: str
    statement: Mapping[str, Any]

    def lacks(self, needs: Sequence[Needed], holder: Deployment) -> list[str]:
        """The conditions in which the statement of the set ``holder`` differs from the reviewed ones."""
        given = {(operator, key): set(as_list(value)) for operator, keys in self.statement.get("Condition", {}).items() for key, value in keys.items()}
        own = {"project": holder.project, "account": holder.account, "region": holder.region, "repository": REPOSITORY}
        reviewed = {(operator, key): {value.format(**own) for value in values} for operator, key, values in needs}
        changed = {place for place in given.keys() | reviewed.keys() if given.get(place) != reviewed.get(place)}
        return sorted(" ".join(place) for place in changed if place in reviewed or place not in NARROWING)


def principals(rendered: Mapping[str, Any], own: Deployment) -> dict[str, Principal]:
    """The project user, each role within its boundary, and each boundary and each other policy on its own."""
    boundaries = {
        name.rsplit("/", 1)[-1].removesuffix("_policy.json"): document for name, document in rendered.items() if re.match("boundaries of .*json$", name)
    }
    found = {f"the boundary {name}": Principal("boundary", [document]) for name, document in boundaries.items()}
    found["the project user"] = Principal("project user", [document for name, document in rendered.items() if re.match("policies of .*json$", name)])
    limits: dict[str, list[dict[str, Any]]] = {}
    inline: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for _, change in planned(rendered):
        after = change["change"]["after"]
        if change["type"] == "aws_iam_role":
            limit = after["permissions_boundary"].rsplit("/", 1)[-1].replace(f"{own.project}_{own.environment}_", f"{own.project}_")
            limits[after["name"]] = [boundaries[limit]]
        elif change["type"] == "aws_iam_role_policy" and known(change, "policy"):
            inline[after["role"]].append(json.loads(after["policy"]))
        elif change["type"] == "aws_iam_policy" and known(change, "policy"):
            found[f"the policy {after['name']}"] = Principal("policy", [json.loads(after["policy"])])
    return found | {f"the role {name}": Principal("role", documents, limits[name]) for name, documents in inline.items()}


def allows(documents: Sequence[Mapping[str, Any]]) -> Iterator[Mapping[str, Any]]:
    yield from (statement for document in documents for statement in document["Statement"] if statement["Effect"] == "Allow")


def user_of(own: Deployment) -> str:
    return own.settings()["AWS_PROFILE"]


def for_user(pattern: str, user: str) -> str:
    """The pattern with the caller's own name in the place of a policy variable."""
    return POLICY_VARIABLE.sub(user, pattern)


def sample(pattern: str, user: str) -> str:
    """One text that a pattern matches, with the name of a user in the place of a policy variable."""
    return for_user(pattern, user).replace("*", SAMPLE).replace("?", "x")


def meet(one: str, other: str) -> str | None:
    """One text that two patterns both match, or None. A ``*`` stands for any run of characters and a ``?`` for one."""

    @cache
    def rest(first: int, second: int) -> str | None:
        left, right = one[first : first + 1], other[second : second + 1]
        if left == right == "":
            return ""
        if "*" in (left, right):
            start = SAMPLE if left == right else ""
            ends = [(first + 1, second)] if left == "*" else []
            ends += [(first, second + 1)] if right == "*" else []
            found = next((text for text in (rest(*end) for end in ends) if text is not None), None)
            if found is not None:
                return start + found
            if left != "*" and left:
                taken, tail = left, rest(first + 1, second)
            elif right != "*" and right:
                taken, tail = right, rest(first, second + 1)
            else:
                return None
            return None if tail is None else taken.replace("?", "x") + tail
        if not left or not right or (left != right and "?" not in (left, right)):
            return None
        tail = rest(first + 1, second + 1)
        return None if tail is None else (right if left == "?" else left).replace("?", "x") + tail

    return rest(0, 0)


def naming_part(arn: str) -> str:
    """The part of an ARN or of a pattern that names the resource for its service: the bucket, the database, the cluster, the role or the first folder of a
    parameter. What stands behind it, such as an object key or a table, says nothing about the owner. The name of an Auto Scaling group stands behind an
    ID, so such an ARN counts as nobody's and is reported."""
    _, _, service, _, _, resource = (arn.split(":", 5) + [""] * 5)[:6]
    parts = [part for part in re.split("[:/]", resource) if part]
    # A bucket and a topic have no word for their kind in front of the name.
    return "".join(parts[0 if service in ("s3", "sns") else 1 :][:1])


def belongs(arn: str, own: Deployment) -> bool:
    """Whether the name of the resource begins with the project name, the bucket or the data key of the set."""
    return naming_part(arn).startswith(words(own))


@cache
def fixed_start(pattern: str) -> str:
    return re.split(r"[*?]", pattern, maxsplit=1)[0]


def matches(pattern: str, targets: Sequence[str], apart_from: Deployment) -> tuple[str, ...]:
    """An ARN for each target that the pattern can name, apart from the resources of one set. A target is a name or itself a pattern."""
    start = fixed_start(pattern)
    near = (target for target in targets if start.startswith(fixed_start(target)) or fixed_start(target).startswith(start))
    found = {arn for target in near if (arn := meet(pattern, target)) is not None}
    return tuple(sorted(arn for arn in found if not belongs(arn, apart_from)))


def identities(rendered: Mapping[str, Any], own: Deployment) -> list[str]:
    """The ARNs of the project user and the roles of a set."""
    roles = [f"role/{name}" for _, change in planned(rendered) if change["type"] == "aws_iam_role" and (name := known(change, "name"))]
    return [f"arn:aws:iam::{own.account}:{name}" for name in (f"user/{user_of(own)}", *roles)]


def resources(rendered: Mapping[str, Any], own: Deployment, other: Deployment) -> list[str]:
    """What names the resources of the set ``own``: the ARNs of its outputs, identities, planned names and parameters, and the patterns of its own grants, which
    cover what has an ID and no name, such as a volume."""
    items = held(rendered)[0]
    found = {item.removeprefix("arn ") for item in items if item.startswith("arn ") and belongs(item, own)}
    found |= {f"arn:aws:ssm:{HERE}:parameter{item.removeprefix('parameter ')}" for item in items if item.startswith(f"parameter /{own.project}/")}
    found |= set(identities(rendered, own))
    for _, change in planned(rendered):
        attribute, *forms = NAMED_BY.get(change["type"], ("",))
        found |= {f"arn:aws:{form.format(known(change, attribute))}" for form in forms if known(change, attribute)}
    for principal in principals(rendered, own).values():
        for statement in allows(principal.documents):
            found |= {for_user(pattern, user_of(own)) for pattern in as_list(statement.get("Resource", [])) if pattern != "*"}
    return sorted(arn for arn in found if not belongs(arn, other))


def value_for(operator: str, expected: Any, user: str) -> tuple[str, ...] | None:
    """The value of a condition key with which the condition holds, or None when the request must not send the key."""
    first = str(as_list(expected)[0])
    if operator.endswith("Null"):
        return None if first.lower() == "true" else (SAMPLE,)
    if "Not" in operator:
        return (SAMPLE,)
    return (sample(first, user) if "Like" in operator or "Arn" in operator else for_user(first, user),)


def request_context(principal: Principal, statement: Mapping[str, Any], action: str, user: str) -> dict[str, tuple[str, ...]]:
    """The condition keys of a caller who wants the statement to allow ``action`` and no Deny of the same principal to hold."""
    context: dict[str, tuple[str, ...]] = {}
    # A condition that asks for a value comes first, then the value that a Deny asks for, then a condition that only asks for some value.
    conditions = [(operator, key, expected) for operator, keys in statement.get("Condition", {}).items() for key, expected in keys.items()]
    some = [item for item in conditions if "Null" in item[0] or "Not" in item[0]]
    refusing = [
        (operator, key, expected)
        for document in (*principal.documents, *principal.boundary)
        for deny in document["Statement"]
        if deny["Effect"] == "Deny" and any(glob_match(pattern, action, ignore_case=True) for pattern in as_list(deny.get("Action", "*")))
        for operator, keys in deny.get("Condition", {}).items()
        for key, expected in keys.items()
        if "Not" in operator
    ]
    for operator, key, expected in (item for item in conditions if item not in some):
        if (value := value_for(operator, expected, user)) is not None:
            context.setdefault(key.lower(), value)
    for _, key, expected in refusing:
        context.setdefault(key.lower(), (sample(str(as_list(expected)[0]), user),))
    for operator, key, expected in some:
        if (value := value_for(operator, expected, user)) is not None:
            context.setdefault(key.lower(), value)
    return merged_context(context)


def base_context(own: Deployment) -> dict[str, tuple[str, ...]]:
    user = (user_of(own),)
    return {"aws:username": user, "aws:userid": user, "aws:requestedregion": (own.region,), "aws:securetransport": ("true",)}


def reached(rendered: Mapping[str, Any], other_rendered: Mapping[str, Any], own: Deployment, other: Deployment) -> dict[Key, list[Found]]:
    """Every request about a resource of the other set that an identity policy or a boundary of ``own`` allows."""
    targets = resources(other_rendered, other, own)
    user = user_of(own)
    found: dict[Key, list[Found]] = defaultdict(list)
    for who, principal in principals(rendered, own).items():
        for statement in allows(principal.documents):
            sid = str(statement.get("Sid", ""))
            if {"NotAction", "NotResource"} & statement.keys():
                how = f"{who} allows all but a list (statement {sid})"
                found[Key(principal.holder, sid, "all but a list", "")].append(Found(how, statement))
                continue
            for action_pattern in as_list(statement["Action"]):
                action = sample(action_pattern, user)
                context = base_context(own) | request_context(principal, statement, action, user)
                about = {
                    key: tuple(of_other(value, own, other) for value in values) if OF_THE_RESOURCE.fullmatch(key) else values
                    for key, values in context.items()
                    if key not in OF_A_NEW_RESOURCE
                }
                about["aws:resourcetag/project"] = (other.project,)
                for pattern in as_list(statement["Resource"]):
                    if not statement_matches(statement, Request(action, sample(pattern, user), context)):
                        raise ProjectNameError(f"no request could be made for the statement {sid} of {who}, so what it reaches is unknown")
                    service = f"arn:aws:{action.split(':')[0]}:"
                    if pattern == "*":
                        names = tuple(sample(arn, user) for arn in targets if arn.startswith(service)) or (f"{service}::{other.project}",)
                    else:
                        names = matches(for_user(pattern, user), targets, own)
                    if arn := next((name for name in names if principal.allowed(Request(action, name, about))), None):
                        place = "" if pattern == "*" else (pattern.split(":", 5)[5:] or [pattern])[0]
                        how = f"{who} may call {action_pattern} on {arn} (statement {sid})"
                        found[Key(principal.holder, sid, action_pattern, place)].append(Found(how, statement))
    return found


def let_in(principal: Any, callers: Sequence[str], account: str) -> Iterator[str]:
    """Who of a set the ``Principal`` of a resource policy names: its identities, everyone, a service, a service role of the account or a sign-in provider.

    The account itself is none: AWS then asks the policies of the identity, which ``reached`` reads.
    """
    for kind, named in (principal if isinstance(principal, Mapping) else {"AWS": principal}).items():
        for name in as_list(named):
            # A session of a role is the role.
            name = re.sub(r":sts::(\d+):assumed-role/([^/]+)/.*", r":iam::\1:role/\2", name)
            of_all = kind != "AWS" or ":role/aws-service-role/" in name
            if of_all or (name not in (account, f"arn:aws:iam::{account}:root") and any(glob_match(name, caller) for caller in callers)):
                yield name


def denied(principal: Any, who: str, callers: Sequence[str], account: str) -> bool:
    """Whether a Deny is sure to concern the caller. A Deny that names no ``Principal`` or only a part of them does not count."""
    return principal == "*" or (principal is not None and who in let_in(principal, callers, account))


def let_in_by_resources(rendered: Mapping[str, Any], other_rendered: Mapping[str, Any], own: Deployment, other: Deployment) -> dict[Key, list[Found]]:
    """Every request that a resource policy or a trust policy of the other set allows for an identity of ``own`` or for a service that acts for ``own``."""
    callers, sources, user = identities(rendered, own), resources(rendered, own, other), user_of(own)
    found: dict[Key, list[Found]] = defaultdict(list)
    for _, change in planned(other_rendered):
        kind = change["type"]
        if kind not in POLICY_OF or not (text := known(change, POLICY_OF[kind])):
            continue
        statements = json.loads(text)["Statement"]
        for statement in statements:
            sid = str(statement.get("Sid", ""))
            if {"NotPrincipal", "NotAction", "NotResource"} & statement.keys() and statement["Effect"] == "Allow":
                how = f"{change['address']} allows all but a list (statement {sid})"
                found[Key(kind, sid, "all but a list", "")].append(Found(how, statement))
                continue
            for who in let_in(statement["Principal"], callers, own.account) if statement["Effect"] == "Allow" else ():
                # The statements that concern this caller, without the element that names it. The statement of a role names no resource.
                document = {
                    "Statement": [
                        {"Resource": "*", **{key: value for key, value in item.items() if key != "Principal"}}
                        for item in statements
                        if item is statement or (item["Effect"] == "Deny" and denied(item.get("Principal"), who, callers, own.account))
                    ]
                }
                principal = Principal(kind, [document])
                [allow] = [item for item in document["Statement"] if item["Effect"] == "Allow"]
                for action_pattern in as_list(statement["Action"]):
                    action = sample(action_pattern, user)
                    context = base_context(own) | request_context(principal, allow, action, user)
                    for keys in statement.get("Condition", {}).values():
                        for key, expected in keys.items():
                            if OF_THE_CALLER.fullmatch(key) and (wanted := [text for text in map(str, as_list(expected)) if text.startswith("arn:")]):
                                sent = [arn for text in wanted for arn in matches(text, sources, other)]
                                context[key.lower()] = (sent[0] if sent else of_other(sample(wanted[0], user), other, own),)
                    names = tuple(sample(pattern, user) for pattern in as_list(allow["Resource"]))
                    if any(principal.allowed(Request(action, name, context)) for name in names):
                        how = f"{change['address']} lets {who} call {action_pattern} (statement {sid})"
                        found[Key(kind, change["address"] if who == PROVIDER else sid, action_pattern, who)].append(Found(how, allow))
    return found


def unread_policies(rendered: Mapping[str, Any]) -> list[str]:
    """Each policy that a plan does not give as text, and each resource that holds a policy where ``POLICY_OF`` and ``GRANTS_OF`` name none."""
    refused = []
    for stack, change in planned(rendered):
        attribute = POLICY_OF.get(change["type"]) or GRANTS_OF.get(change["type"])
        if attribute and not known(change, attribute):
            refused.append(f"the plan of {stack} gives {change['address']} no {attribute}, so what it allows is unknown")
        for path, _ in leaves(change["change"].get("after") or {}):
            if "Statement" in path[1:] and path[0] != attribute:
                refused.append(f"{change['address']} holds a policy in {path[0]}: add the type and the attribute to a table")
    return sorted(set(refused))


def reach_problems(sets: Sequence[Mapping[str, Any]], reviewed: Mapping[Key, Reviewed]) -> list[str]:
    """What either set reaches in the other and the reviewed list does not hold, and each entry of the list that no longer applies."""
    problems = [text for rendered in sets for text in unread_policies(rendered)]
    for index, (own, other) in enumerate(((FIRST, SECOND), (SECOND, FIRST))):
        applied = set()
        for side, holder in ((reached, own), (let_in_by_resources, other)):
            for key, requests in side(sets[index], sets[1 - index], own, other).items():
                entry = reviewed.get(key)
                applied.add(key)
                for request in requests:
                    if entry is None:
                        problems.append(f"{request.how}, a resource of the other set")
                    elif lacking := request.lacks(entry.needs, holder):
                        problems.append(f"{request.how} with another {' and '.join(lacking)} than reviewed, a resource of the other set")
        gone = sorted(reviewed.keys() - applied)
        problems += [f"nothing of {own.project} reaches this any more, remove it from the reviewed list: {' '.join(key)}" for key in gone]
    return problems


def problems_of(sets: Sequence[Mapping[str, Any]]) -> list[str]:
    """Every problem of the rendered outputs of ``FIRST`` and ``SECOND``."""
    return [
        *absent(sets[0], FIRST),
        *absent(sets[1], SECOND),
        *one_sided(sets),
        *shared_names(sets[0], sets[1], SHARED),
        *foreign_names(sets[0], SECOND),
        *foreign_names(sets[1], FIRST),
        *glue_problems(sets[0], FIRST),
        *glue_problems(sets[1], SECOND),
        *reach_problems(sets, REACHED),
    ]


def render_sets(sets: Sequence[Deployment]) -> list[dict[str, Any]]:
    rendered = []
    for deployment in sets:
        with temporary_workspace("two_sets_") as workspace:
            rendered.append(render_project(REPO_ROOT, workspace, deployment, (deployment,)))
    return rendered


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--output-directory", type=Path, required=True, help="a new folder for the rendered outputs and the report")
    arguments = parser.parse_args()
    arguments.output_directory.mkdir(parents=True)
    problems: list[str] = []
    rendered: list[dict[str, Any]] = []
    try:
        rendered = render_sets((FIRST, SECOND))
        problems += problems_of(rendered)
    except (ProjectNameError, terraform_eval.TerraformError) as error:
        problems.append(f"the project cannot be rendered for two sets: {error}")
    report = {"problems": problems, "sets": rendered}
    (arguments.output_directory / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    for problem in problems:
        sys.stdout.write(f"FAIL {problem}\n")
    sys.stdout.write(f"two sets E2E: {sum(map(len, rendered))} outputs rendered, {len(problems)} problems\n")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
