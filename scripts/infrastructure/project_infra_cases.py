"""The request cases of the project profile as the project's administrator for the non-IAM resources of ``infra/iam``.

The IAM root holds a network, a launch template, an Auto Scaling group, a budget, an Athena workgroup, Glue databases, an SNS topic and Session Manager
documents besides the roles. Every step below is one request that Terraform's AWS provider sends for one resource, on the path of an existing state that it
refreshes (``refresh``), the path of a fresh create (``create``), the path of a change (``update``) or the path of a removal (``delete``). The steps are written
here from the provider's behavior, not read from the policy files, so a policy that gains or loses an action no longer equals them. Real AWS authorization and
the provider's exact calls are untested: the first plan and apply under the project profile settle them.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

from scripts.infrastructure import policy_cases as pc
from scripts.infrastructure.policy_evaluator import Request

P, E, A, R = pc.P, pc.E, pc.A, pc.R
OWN = {"aws:ResourceTag/Project": P}
OTHER = {"aws:ResourceTag/Project": "other_project"}


@dataclass(frozen=True)
class Step:
    """One request of a path. ``kind`` is describe (every resource, by region), own (an existing resource with the project tag), new (a create with the
    project tag), tagging (CreateTags while creating) or name (a resource that the policy names)."""

    family: str
    phase: str
    service: str
    action: str
    resource: str
    kind: str
    extra: tuple[tuple[str, str], ...] = ()
    create_action: str = ""

    @property
    def label(self) -> str:
        return f"{self.phase} {self.family}: {self.action} on {self.resource.rsplit(':', 1)[-1][:50]}"

    def request(self, **override: Any) -> Request:
        extra = dict(self.extra)
        tags: dict[str, str] | None = None
        if self.kind == "own":
            extra.update(OWN)
        if self.kind in ("new", "tagging"):
            tags = {"Project": P, "Environment": E}
        if self.kind == "tagging":
            extra["ec2:CreateAction"] = self.create_action
        return pc.build_request(
            f"{self.service}:{self.action}" if ":" not in self.action else self.action,
            self.resource,
            region=pc.R if self.kind == "describe" else None,
            tags=override.get("tags", tags),
            extra=override.get("extra", extra) or None,
        )


def ec2(kind: str, name: str = "0123456789abcdef0") -> str:
    return pc.arn("ec2", f"{kind}/{name}")


VPC, SUBNET, IGW, RT = ec2("vpc", "vpc-01"), ec2("subnet", "subnet-01"), ec2("internet-gateway", "igw-01"), ec2("route-table", "rtb-01")
SG, SGR, ENDPOINT = ec2("security-group", "sg-01"), ec2("security-group-rule", "sgr-01"), ec2("vpc-endpoint", "vpce-01")
ENI, TEMPLATE = ec2("network-interface", "eni-01"), ec2("launch-template", "lt-01")
INSTANCE_ARN, VOLUME_ARN = ec2("instance", "i-01"), ec2("volume", "vol-01")
IMAGE = f"arn:aws:ec2:{R}::image/ami-0123456789abcdef0"
HOST_GROUP = pc.arn("autoscaling", f"autoScalingGroup:00000000-0000-0000-0000-000000000000:autoScalingGroupName/{P}_host_{E}", account=True)
BUDGET = pc.BUDGET
WORKGROUP = pc.arn("athena", "workgroup/mirror_workgroup")
CATALOG = pc.arn("glue", "catalog")
DATABASE = pc.arn("glue", "database/mirror_silver")
FORWARD_DOCUMENT = pc.arn("ssm", f"document/{P}_grafana_forward_{E}")
PROVIDER = f"arn:aws:iam::{A}:oidc-provider/token.actions.githubusercontent.com"
LAUNCH = (("ec2:IsLaunchTemplateResource", "true"),)

DESCRIBES = (
    "DescribeAvailabilityZones",
    "DescribeInstanceTypeOfferings",
    "DescribeInternetGateways",
    "DescribeLaunchTemplateVersions",
    "DescribeLaunchTemplates",
    "DescribeNetworkAcls",
    "DescribeNetworkInterfaceAttribute",
    "DescribeNetworkInterfaces",
    "DescribePrefixLists",
    "DescribeRouteTables",
    "DescribeSecurityGroupRules",
    "DescribeSecurityGroups",
    "DescribeSubnets",
    "DescribeTags",
    "DescribeVpcAttribute",
    "DescribeVpcEndpointServices",
    "DescribeVpcEndpoints",
    "DescribeVpcs",
)
ASG_DESCRIBES = (
    "DescribeAutoScalingGroups",
    "DescribeInstanceRefreshes",
    "DescribeLifecycleHooks",
    "DescribeNotificationConfigurations",
    "DescribePolicies",
    "DescribeScheduledActions",
    "DescribeTags",
    "DescribeTrafficSources",
    "DescribeWarmPool",
)


def steps() -> list[Step]:
    """Every step of every resource family, by path."""
    found: list[Step] = [Step("every EC2 resource", "refresh", "ec2", f"ec2:{a}", "*", "describe") for a in DESCRIBES]
    found += [Step("auto scaling group", "refresh", "autoscaling", f"autoscaling:{a}", "*", "describe") for a in ASG_DESCRIBES]

    def own(family: str, phase: str, action: str, *resources: str) -> None:
        found.extend(Step(family, phase, "ec2", f"ec2:{action}", resource, "own") for resource in resources)

    def create(family: str, action: str, resource: str, *tagging: str, parents: tuple[str, ...] = ()) -> None:
        found.append(Step(family, "create", "ec2", f"ec2:{action}", resource, "new"))
        found.extend(Step(family, "create", "ec2", f"ec2:{action}", parent, "own") for parent in parents)
        found.extend(Step(family, "create", "ec2", "ec2:CreateTags", target, "tagging", create_action=action) for target in (resource, *tagging))

    create("vpc", "CreateVpc", VPC)
    own("vpc", "update", "ModifyVpcAttribute", VPC)
    own("vpc", "delete", "DeleteVpc", VPC)
    create("subnet", "CreateSubnet", SUBNET, parents=(VPC,))
    own("subnet", "update", "ModifySubnetAttribute", SUBNET)
    own("subnet", "delete", "DeleteSubnet", SUBNET)
    create("internet gateway", "CreateInternetGateway", IGW)
    own("internet gateway", "create", "AttachInternetGateway", IGW, VPC)
    own("internet gateway", "delete", "DetachInternetGateway", IGW, VPC)
    own("internet gateway", "delete", "DeleteInternetGateway", IGW)
    create("route table", "CreateRouteTable", RT, parents=(VPC,))
    own("route table", "create", "CreateRoute", RT)
    own("route table", "create", "AssociateRouteTable", RT, SUBNET)
    own("route table", "update", "ReplaceRoute", RT)
    own("route table", "delete", "DeleteRoute", RT)
    own("route table", "delete", "DisassociateRouteTable", RT, SUBNET)
    own("route table", "delete", "DeleteRouteTable", RT)
    create("security group", "CreateSecurityGroup", SG, parents=(VPC,))
    own("security group", "create", "RevokeSecurityGroupEgress", SG)
    for direction in ("Ingress", "Egress"):
        found.append(Step("security group rule", "create", "ec2", f"ec2:AuthorizeSecurityGroup{direction}", SG, "own"))
        found.append(Step("security group rule", "create", "ec2", "ec2:CreateTags", SGR, "tagging", create_action=f"AuthorizeSecurityGroup{direction}"))
    own("security group rule", "update", "ModifySecurityGroupRules", SG, SGR)
    own("security group rule", "update", "UpdateSecurityGroupRuleDescriptionsIngress", SG, SGR)
    own("security group rule", "update", "UpdateSecurityGroupRuleDescriptionsEgress", SG, SGR)
    own("security group rule", "delete", "RevokeSecurityGroupIngress", SG, SGR)
    own("security group", "delete", "DeleteSecurityGroup", SG)
    create("vpc endpoint", "CreateVpcEndpoint", ENDPOINT, parents=(VPC, SUBNET, SG, RT))
    own("vpc endpoint", "update", "ModifyVpcEndpoint", ENDPOINT, SUBNET, SG, RT)
    own("vpc endpoint", "delete", "DeleteVpcEndpoints", ENDPOINT)
    create("network interface", "CreateNetworkInterface", ENI, parents=(SUBNET, SG))
    own("network interface", "update", "ModifyNetworkInterfaceAttribute", ENI, SG)
    own("network interface", "delete", "DeleteNetworkInterface", ENI)
    create("launch template", "CreateLaunchTemplate", TEMPLATE)
    own("launch template", "update", "CreateLaunchTemplateVersion", TEMPLATE)
    own("launch template", "update", "ModifyLaunchTemplate", TEMPLATE)
    own("launch template", "delete", "DeleteLaunchTemplateVersions", TEMPLATE)
    own("launch template", "delete", "DeleteLaunchTemplate", TEMPLATE)
    # The Auto Scaling group is created and updated with a numbered template version, and starts instances only through the project template.
    found += [
        Step(
            "auto scaling group",
            "create",
            "autoscaling",
            "autoscaling:CreateAutoScalingGroup",
            HOST_GROUP,
            "new",
            (("autoscaling:LaunchTemplateVersionSpecified", "true"),),
        ),
        Step("auto scaling group", "create", "ec2", "ec2:RunInstances", TEMPLATE, "own"),
        Step("auto scaling group", "create", "ec2", "ec2:RunInstances", INSTANCE_ARN, "launch"),
        Step("auto scaling group", "create", "ec2", "ec2:RunInstances", VOLUME_ARN, "launch"),
        Step("auto scaling group", "create", "ec2", "ec2:RunInstances", ENI, "launch"),
        Step("auto scaling group", "create", "ec2", "ec2:RunInstances", SUBNET, "own"),
        Step("auto scaling group", "create", "ec2", "ec2:RunInstances", SG, "own"),
        Step("auto scaling group", "create", "ec2", "ec2:RunInstances", IMAGE, "image", LAUNCH),
        # The launch template tags the instance, its volume and its network interface, so the launch also asks for CreateTags on each of them.
        *(
            Step("auto scaling group", "create", "ec2", "ec2:CreateTags", target, "tagging", create_action="RunInstances")
            for target in (INSTANCE_ARN, VOLUME_ARN, ENI)
        ),
        Step(
            "auto scaling group",
            "update",
            "autoscaling",
            "autoscaling:UpdateAutoScalingGroup",
            HOST_GROUP,
            "name",
            (("autoscaling:LaunchTemplateVersionSpecified", "true"),),
        ),
        Step("auto scaling group", "update", "autoscaling", "autoscaling:UpdateAutoScalingGroup", HOST_GROUP, "name"),
        Step("auto scaling group", "update", "autoscaling", "autoscaling:StartInstanceRefresh", HOST_GROUP, "name"),
        Step("auto scaling group", "update", "autoscaling", "autoscaling:CancelInstanceRefresh", HOST_GROUP, "name"),
        Step("auto scaling group", "delete", "autoscaling", "autoscaling:DeleteAutoScalingGroup", HOST_GROUP, "name"),
    ]
    found += [
        Step("budget", phase, "budgets", f"budgets:{action}", BUDGET, "name")
        for phase, actions in (
            ("refresh", ("ViewBudget", "ListTagsForResource")),
            ("create", ("ModifyBudget", "TagResource")),
            ("update", ("ModifyBudget", "UntagResource")),
            ("delete", ("ModifyBudget",)),
        )
        for action in actions
    ]
    found += [
        Step("athena workgroup", "create", "athena", "athena:CreateWorkGroup", WORKGROUP, "new"),
        *(
            Step("athena workgroup", phase, "athena", f"athena:{action}", WORKGROUP, "own")
            for phase, action in (
                ("refresh", "GetWorkGroup"),
                ("refresh", "ListTagsForResource"),
                ("create", "TagResource"),
                ("update", "UpdateWorkGroup"),
                ("update", "UntagResource"),
                ("delete", "DeleteWorkGroup"),
            )
        ),
        *(
            Step("glue database", phase, "glue", f"glue:{action}", CATALOG, "name")
            for phase, action in (("refresh", "GetDatabase"), ("create", "CreateDatabase"), ("update", "UpdateDatabase"), ("delete", "DeleteDatabase"))
        ),
        Step("glue database", "create", "glue", "glue:CreateDatabase", DATABASE, "new"),
        *(
            Step("glue database", phase, "glue", f"glue:{action}", DATABASE, "own")
            for phase, action in (
                ("refresh", "GetDatabase"),
                ("refresh", "GetTags"),
                ("create", "TagResource"),
                ("update", "UpdateDatabase"),
                ("update", "UntagResource"),
                ("delete", "DeleteDatabase"),
            )
        ),
        *(
            Step("session document", phase, "ssm", f"ssm:{action}", FORWARD_DOCUMENT, "name")
            for phase, action in (
                ("refresh", "DescribeDocument"),
                ("refresh", "DescribeDocumentPermission"),
                ("refresh", "GetDocument"),
                ("refresh", "ListTagsForResource"),
            )
        ),
    ]
    return found


# The tags that host.tf declares on the host group: the project tags, the group's name and the tag that ECS sets for its capacity provider.
HOST_GROUP_TAGS = {"Project": P, "Environment": E, "Name": f"{P}_host_{E}", "AmazonECSManaged": ""}


def tag_update(tags: dict[str, str], group: str = HOST_GROUP) -> Request:
    return pc.build_request("autoscaling:CreateOrUpdateTags", group, region=None, tags=tags, extra=OWN)


def tag_removal(*keys: str, group: str = HOST_GROUP) -> Request:
    return pc.build_request("autoscaling:DeleteTags", group, region=None, extra={**OWN, "aws:TagKeys": keys} if keys else OWN)


def host_group_tag_cases() -> Iterator[pc.Case]:
    """UpdateAutoScalingGroup takes no tags, so a tag change is its own call: only declared tags may be set, and removal needs the project tag."""
    for label, context in (("another project", OTHER), ("no project tag", {})):
        removal = pc.build_request("autoscaling:DeleteTags", HOST_GROUP, region=None, extra={**context, "aws:TagKeys": ("Environment",)})
        yield pc.Case(f"infra refused: host group removal with {label}", removal, False, implicit=True)
    declared = {key: value for key, value in HOST_GROUP_TAGS.items() if key != "AmazonECSManaged"}
    yield pc.Case("infra: update host group tags: every declared tag", tag_update(declared), True)
    yield pc.Case("infra: update host group tags: every declared tag with the ECS tag", tag_update(HOST_GROUP_TAGS), True)
    for key, value in declared.items():
        yield pc.Case(f"infra: update host group tags: {key}", tag_update({key: value}), True)
        yield pc.Case(f"infra refused: host group tag {key} with another value", tag_update({key: "other"}), False)
        yield pc.Case(f"infra refused: host group tags with {key} wrong beside the others", tag_update({**declared, key: "other"}), False)
    for key in HOST_GROUP_TAGS:
        yield pc.Case(f"infra: delete host group tag {key}", tag_removal(key), True)
    yield pc.Case("infra: delete every declared host group tag", tag_removal(*HOST_GROUP_TAGS), True)
    yield pc.Case("infra refused: host group tag with a key that is not declared", tag_update({"Owner": "x"}), False)
    yield pc.Case("infra refused: host group tags with a key that is not declared beside the others", tag_update({**declared, "Owner": "x"}), False)
    yield pc.Case("infra refused: host group tag update without tags", pc.build_request("autoscaling:CreateOrUpdateTags", HOST_GROUP, region=None), False)
    yield pc.Case("infra: delete an undeclared host group tag", tag_removal("Owner"), True, "UntagProjectHostGroup")
    yield pc.Case("infra: delete a declared and an undeclared host group tag", tag_removal("Project", "Owner"), True, "UntagProjectHostGroup")
    yield pc.Case("infra refused: delete host group tags without keys", tag_removal(), False)
    for label, group in {
        "another group name": HOST_GROUP.replace(f"{P}_host_{E}", f"{P}_other_{E}"),
        "the host group of another project": HOST_GROUP.replace(P, "other_project"),
        "the host group of another environment": HOST_GROUP.replace(f"_{E}", "_prod"),
        "the host group of another account": HOST_GROUP.replace(A, "222222222222"),
        "the host group of another region": HOST_GROUP.replace(R, "us-east-1"),
        "a group whose name starts with the host group's": f"{HOST_GROUP}_extra",
    }.items():
        yield pc.Case(f"infra refused: tag update on {label}", tag_update({"Project": P}, group), False)
        yield pc.Case(f"infra refused: tag removal on {label}", tag_removal("Project", group=group), False)


def approved_requests() -> dict[str, list[Request]]:
    """The allowed request of each step, by the service key of the policy that holds it."""
    found: dict[str, list[Request]] = {}
    for step in steps():
        found.setdefault(step.service, []).append(step_request(step))
    found["autoscaling"] += [tag_update({"Project": P}), tag_removal("Project")]
    return found


def step_request(step: Step) -> Request:
    if step.kind == "launch":
        return pc.build_request(step.action, step.resource, region=None, tags={"Project": P, "Environment": E}, extra=dict(LAUNCH))
    return step.request()


def positive_cases() -> Iterator[pc.Case]:
    for step in steps():
        yield pc.Case(f"infra: {step.label}", step_request(step), True)
    # Existing resources that the provider only reads in the IAM root and that other policies already allow: the alert topic, the provider of GitHub.
    for action in ("CreateTopic", "GetTopicAttributes", "SetTopicAttributes", "ListTagsForResource", "TagResource", "DeleteTopic"):
        extra = {"aws:ResourceTag/Project": P} if action in ("TagResource",) else None
        tags = pc.TAG if action in ("CreateTopic", "TagResource") else None
        yield pc.Case(
            f"infra: sns {action} of the budget alerts topic", pc.build_request(f"sns:{action}", pc.BUDGET_TOPIC, region=None, tags=tags, extra=extra), True
        )
    for action in ("GetOpenIDConnectProvider", "ListOpenIDConnectProviderTags"):
        yield pc.Case(f"infra: refresh the GitHub provider: {action}", pc.build_request(f"iam:{action}", PROVIDER, region=None), True)
    yield pc.Case(
        "infra: host role passes to EC2 for the launch template",
        pc.build_request("iam:PassRole", pc.role("ecs_host"), region=None, extra={"iam:PassedToService": "ec2.amazonaws.com"}),
        True,
    )


# The documents that the project user starts sessions with restrict what those sessions reach, so only the administrator writes them.
DOCUMENT_CHANGES = (
    "AddTagsToResource",
    "CreateDocument",
    "DeleteDocument",
    "ModifyDocumentPermission",
    "RemoveTagsFromResource",
    "UpdateDocument",
    "UpdateDocumentDefaultVersion",
)


def session_document_cases() -> Iterator[pc.Case]:
    """The session caller cannot write a document it starts sessions with: not its content, its default version, its tags or its sharing."""
    for document in pc.FORWARD_DOCUMENTS:
        name = document.rsplit("/", 1)[-1]
        yield pc.Case(f"infra: session StartSession with {name}", pc.build_request("ssm:StartSession", document, region=None), True)
        for action in DOCUMENT_CHANGES:
            yield pc.Case(
                f"infra refused: session caller ssm:{action} on {name}", pc.build_request(f"ssm:{action}", document, region=None, tags=pc.TAG, extra=OWN), False
            )


def launch_tag_cases() -> Iterator[pc.Case]:
    """CreateTags during a project launch reaches the three resources that the launch template tags and nothing else, and no tag is written beside a launch."""
    tags = {"Project": P, "Environment": E}
    launch = {"ec2:CreateAction": "RunInstances"}
    for kind in (
        "elastic-ip",
        "internet-gateway",
        "key-pair",
        "launch-template",
        "route-table",
        "security-group",
        "security-group-rule",
        "snapshot",
        "subnet",
        "vpc",
        "vpc-endpoint",
    ):
        yield pc.Case(
            f"infra refused: CreateTags while RunInstances on {kind}",
            pc.build_request("ec2:CreateTags", ec2(kind), region=None, tags=tags, extra=launch),
            False,
        )
    for kind, resource in (("instance", INSTANCE_ARN), ("volume", VOLUME_ARN), ("network-interface", ENI)):
        for label, bad in BAD_TAGS.items():
            yield pc.Case(
                f"infra refused: CreateTags while RunInstances on {kind} with {label}",
                pc.build_request("ec2:CreateTags", resource, region=None, tags=bad, extra=launch),
                False,
            )
        yield pc.Case(f"infra refused: CreateTags on {kind} outside a launch", pc.build_request("ec2:CreateTags", resource, region=None, tags=tags), False)
        yield pc.Case(
            f"infra refused: CreateTags on {kind} outside a launch with the project tag on the resource",
            pc.build_request("ec2:CreateTags", resource, region=None, tags=tags, extra=OWN),
            False,
        )
    for kind, resource in (("instance", INSTANCE_ARN), ("network-interface", ENI)):
        yield pc.Case(
            f"infra refused: CreateTags while RunInstances on {kind} of another region",
            pc.build_request("ec2:CreateTags", resource.replace(R, "us-east-1"), region=None, tags=tags, extra=launch),
            False,
        )
    yield pc.Case(
        "infra refused: CreateTags while CreateVolume on an instance",
        pc.build_request("ec2:CreateTags", INSTANCE_ARN, region=None, tags=tags, extra={"ec2:CreateAction": "CreateVolume"}),
        False,
    )
    yield pc.Case(
        "infra refused: CreateTags while AuthorizeClientVpnIngress on a security group rule",
        pc.build_request("ec2:CreateTags", SGR, region=None, tags=tags, extra={"ec2:CreateAction": "AuthorizeClientVpnIngress"}),
        False,
    )


BAD_TAGS = {
    "no tags": None,
    "a lowercase key": {"project": P},
    "an uppercase key": {"PROJECT": P},
    "a padded key": {"Project ": P},
    "the Project tag of another project": {"Project": "other_project"},
    "other tags only": {"Environment": E},
    "a lowercase key and another tag": {"project": P, "Environment": E},
}


def refused_cases() -> Iterator[pc.Case]:
    """Each scope of a step refuses the neighbor that it is meant to refuse: another project's tag, an untagged create and a name that is no project name."""
    for step in steps():
        base = step.label
        if step.kind == "own":
            yield pc.Case(f"infra refused: {base} on a resource of another project", step.request(extra=OTHER), False)
            yield pc.Case(f"infra refused: {base} on an untagged resource", step.request(extra={}), False)
        if step.kind == "new":
            for label, tags in BAD_TAGS.items():
                yield pc.Case(f"infra refused: {base} with {label}", step.request(tags=tags), False)
        if step.kind == "tagging":
            yield pc.Case(f"infra refused: {base} with the Project tag of another project", step.request(tags={"Project": "other_project"}), False)
            yield pc.Case(f"infra refused: {base} for another create action", step.request(extra={"ec2:CreateAction": "CreateKeyPair"}), False)
            yield pc.Case(f"infra refused: {base} after the create", step.request(extra={}), False)
            yield pc.Case(f"infra refused: {base} with another tag key", step.request(tags={"Project": P, "Owner": "x"}), True)
        if step.kind == "describe" and step.resource == "*":
            yield pc.Case(f"infra refused: {base} in another region", pc.build_request(step.action, "*", region="us-east-1"), False)
    # The names the policies give: the host group, the budget, the forward documents.
    for action in ("CreateAutoScalingGroup", "UpdateAutoScalingGroup", "DeleteAutoScalingGroup", "StartInstanceRefresh"):
        for label, group in {
            "another group name": HOST_GROUP.replace(f"{P}_host_{E}", f"{P}_other_{E}"),
            "the host group of another project": HOST_GROUP.replace(P, "other_project"),
            "the host group of another environment": HOST_GROUP.replace(f"_{E}", "_prod"),
        }.items():
            extra = {"autoscaling:LaunchTemplateVersionSpecified": "true"}
            yield pc.Case(f"infra refused: {action} on {label}", pc.build_request(f"autoscaling:{action}", group, region=None, tags=pc.TAG, extra=extra), False)
    for label, extra in {"the version not specified": {"autoscaling:LaunchTemplateVersionSpecified": "false"}}.items():
        yield pc.Case(
            f"infra refused: UpdateAutoScalingGroup with {label}",
            pc.build_request("autoscaling:UpdateAutoScalingGroup", HOST_GROUP, region=None, extra=extra),
            False,
        )
    yield pc.Case(
        "infra refused: CreateAutoScalingGroup without a numbered template version",
        pc.build_request("autoscaling:CreateAutoScalingGroup", HOST_GROUP, region=None, tags=pc.TAG),
        False,
    )
    for action in ("ViewBudget", "ModifyBudget", "TagResource", "UntagResource", "ListTagsForResource"):
        for label, budget in {
            "another budget name": BUDGET.replace("_platform_", "_other_"),
            "the budget of another project": BUDGET.replace(P, "other_project"),
            "the budget of another environment": BUDGET.replace(f"_{E}", "_prod"),
            "the budget of another account": BUDGET.replace(A, "222222222222"),
        }.items():
            yield pc.Case(f"infra refused: budgets:{action} on {label}", pc.build_request(f"budgets:{action}", budget, region=None), False)
    for action in ("DescribeDocument", "GetDocument"):
        for label, document in {
            "a document that is no forward document": FORWARD_DOCUMENT.replace("_forward_", "_other_"),
            "the generic port forward document": pc.GENERIC_FORWARD_DOCUMENT,
            "a document of another project": FORWARD_DOCUMENT.replace(P, "other_project"),
            "a document of another environment": FORWARD_DOCUMENT.replace(f"_{E}", "_prod"),
        }.items():
            yield pc.Case(
                f"infra refused: ssm:{action} on {label}",
                pc.build_request(f"ssm:{action}", document, region=None, tags=pc.TAG if action == "CreateDocument" else None),
                False,
            )
    # The launch of an instance goes only through the project template.
    for label, resource in {"an instance": INSTANCE_ARN, "a volume": VOLUME_ARN, "a network interface": ENI}.items():
        yield pc.Case(
            f"infra refused: RunInstances of {label} outside a launch template", pc.build_request("ec2:RunInstances", resource, region=None, tags=pc.TAG), False
        )
        yield pc.Case(
            f"infra refused: RunInstances of {label} from a template with the Project tag of another project",
            pc.build_request("ec2:RunInstances", resource, region=None, tags={"Project": "other_project"}, extra=dict(LAUNCH)),
            False,
        )
    yield pc.Case("infra refused: RunInstances of an image outside a launch template", pc.build_request("ec2:RunInstances", IMAGE, region=None), False)
    yield pc.Case("infra refused: RunInstances into a subnet of another project", pc.build_request("ec2:RunInstances", SUBNET, region=None, extra=OTHER), False)
    yield pc.Case(
        "infra refused: RunInstances of a template of another project", pc.build_request("ec2:RunInstances", TEMPLATE, region=None, extra=OTHER), False
    )
    for action in (
        "CreateOpenIDConnectProvider",
        "DeleteOpenIDConnectProvider",
        "AddClientIDToOpenIDConnectProvider",
        "UpdateOpenIDConnectProviderThumbprint",
        "TagOpenIDConnectProvider",
    ):
        yield pc.Case(f"infra refused: iam:{action} stays with the owner", pc.build_request(f"iam:{action}", PROVIDER, region=None), False)
    # Actions that this lane does not grant stay refused with the most helpful context.
    rich = {**OWN, "ec2:IsLaunchTemplateResource": "true", "ec2:CreateAction": "CreateVpc"}
    for action in (
        "ec2:CreateKeyPair",
        "ec2:ImportKeyPair",
        "ec2:StartInstances",
        "ec2:StopInstances",
        "ec2:TerminateInstances",
        "ec2:ModifyInstanceAttribute",
        "ec2:CreateVpcPeeringConnection",
        "ec2:CreateNatGateway",
        "ec2:CreateNetworkAcl",
        "ec2:CreateNetworkAclEntry",
        "ec2:ReplaceNetworkAclEntry",
        "ec2:CreateVpnGateway",
        "ec2:CreateTransitGateway",
        "ec2:AttachVolume",
        "ec2:AssociateAddress",
        "ec2:ModifyVpcEndpointServicePermissions",
        "ec2:CreateVpcEndpointServiceConfiguration",
        "ec2:AcceptVpcPeeringConnection",
        "ec2:AssociateVpcCidrBlock",
        "ec2:CreateFlowLogs",
    ):
        yield pc.Case(f"infra refused: {action} is not granted", pc.build_request(action, VPC, region=None, tags=pc.TAG, extra=rich), False)
    for action in (
        "autoscaling:PutScalingPolicy",
        "autoscaling:CreateLaunchConfiguration",
        "autoscaling:SuspendProcesses",
        "autoscaling:AttachInstances",
        "autoscaling:TerminateInstanceInAutoScalingGroup",
    ):
        yield pc.Case(
            f"infra refused: {action} is not granted",
            pc.build_request(action, HOST_GROUP, region=None, tags=pc.TAG, extra={"autoscaling:LaunchTemplateVersionSpecified": "true"}),
            False,
        )
    for action in ("budgets:CreateBudgetAction", "budgets:ExecuteBudgetAction", "budgets:ModifyBudgetAction", "budgets:DeleteBudgetAction"):
        yield pc.Case(f"infra refused: {action} is not granted", pc.build_request(action, BUDGET, region=None), False)
    for action in (
        "athena:StartQueryExecution",
        "athena:CreateNamedQuery",
        "athena:CreateDataCatalog",
        "athena:CreatePreparedStatement",
        "athena:GetQueryResults",
    ):
        yield pc.Case(f"infra refused: {action} is not granted", pc.build_request(action, WORKGROUP, region=None, extra=OWN), False)
    for action in (
        "glue:CreateTable",
        "glue:GetTable",
        "glue:DeleteTable",
        "glue:UpdateTable",
        "glue:CreateCrawler",
        "glue:StartJobRun",
        "glue:BatchCreatePartition",
    ):
        yield pc.Case(f"infra refused: {action} is not granted", pc.build_request(action, DATABASE, region=None, extra=OWN, tags=pc.TAG), False)


def cases() -> Iterator[pc.Case]:
    yield from positive_cases()
    yield from refused_cases()
    yield from session_document_cases()
    yield from launch_tag_cases()
    yield from host_group_tag_cases()


def edit(service: str, sid: str, change: Callable[[dict[str, Any]], None]) -> Callable[[dict[str, dict[str, Any]]], None]:
    """A planted defect: the statement ``sid`` of the policy of ``service`` after ``change``."""

    def mutate(documents: dict[str, dict[str, Any]]) -> None:
        change(pc.by_sid(documents, service, sid))

    return mutate


def without(*keys: str) -> Callable[[dict[str, Any]], None]:
    def change(statement: dict[str, Any]) -> None:
        condition = statement["Condition"]
        for key in keys:
            del condition[key]
        if not condition:
            del statement["Condition"]

    return change


def resource(value: str) -> Callable[[dict[str, Any]], None]:
    def change(statement: dict[str, Any]) -> None:
        statement["Resource"] = value

    return change


def anywhere(statement: dict[str, Any]) -> None:
    """Every region instead of the project's: the resource ARNs name no other."""
    statement["Resource"] = [item.replace(f"arn:aws:ec2:{R}:", "arn:aws:ec2:*:") for item in pc.as_list(statement["Resource"])]


def unrestricted_removal(statement: dict[str, Any]) -> None:
    statement["Resource"] = "*"
    without("StringEquals")(statement)


def security_group_pattern(value: str) -> Callable[[dict[str, Any]], None]:
    """Another value in place of the pattern that lets the two security group rule actions tag what they create."""

    def change(statement: dict[str, Any]) -> None:
        condition = statement["Condition"]["StringLikeIfExists"]
        condition["ec2:CreateAction"].remove("AuthorizeSecurityGroup*")
        condition["ec2:CreateAction"].append(value)

    return change


def plain_text(statement: dict[str, Any]) -> None:
    condition = statement["Condition"]
    condition["StringEqualsIfExists"] = condition.pop("StringLikeIfExists")


def defects() -> dict[str, tuple[str, pc.Mutation]]:
    """A planted defect for each scope of the grants of the IAM root: another project's tag, an untagged create and a name that is no project name."""
    n = "ec2"
    return {
        "network changes reach a resource of another project": (
            "infra refused: update vpc: ec2:ModifyVpcAttribute",
            edit(n, "Change", without("StringEquals")),
        ),
        "network changes reach every region": ("ec2:ModifyVpcAttribute in another region", edit(n, "Change", anywhere)),
        "network creates need no tag": (
            "infra refused: create vpc: ec2:CreateVpc",
            edit(n, "CreateAndTag", without("StringEquals", "ForAnyValue:StringEquals")),
        ),
        "network creates accept another project's tag": (
            "infra refused: create subnet: ec2:CreateSubnet",
            edit(n, "CreateAndTag", without("StringEquals")),
        ),
        "network creates accept a key that is not Project": (
            "infra refused: create vpc: ec2:CreateVpc",
            edit(n, "CreateAndTag", without("ForAnyValue:StringEquals")),
        ),
        "network tags go on any create action": (
            "infra refused: create vpc: ec2:CreateTags",
            edit(n, "CreateAndTag", without("StringLikeIfExists")),
        ),
        "tags go on while any action creates": (
            "infra refused: create vpc: ec2:CreateTags",
            edit(n, "CreateAndTag", security_group_pattern("*")),
        ),
        "tags go on while any authorize action creates": (
            "infra refused: CreateTags while AuthorizeClientVpnIngress",
            edit(n, "CreateAndTag", security_group_pattern("Authorize*")),
        ),
        "tags go on while an ingress rule is created only": (
            "infra: create security group rule: ec2:CreateTags",
            edit(n, "CreateAndTag", security_group_pattern("AuthorizeSecurityGroupIngress")),
        ),
        "the pattern of the security group rules is plain text": ("infra: create security group rule: ec2:CreateTags", edit(n, "CreateAndTag", plain_text)),
        "creates need a lowercase project key": (
            "infra: create vpc: ec2:CreateVpc",
            edit(n, "CreateAndTag", lambda s: s["Condition"]["ForAnyValue:StringEquals"].update({"aws:TagKeys": "project"})),
        ),
        "the tag key denial asks for a lowercase project key": (
            "ec2:CreateVolume with a lowercase key is denied",
            edit(n, "DenyTagKey", lambda s: s["Condition"]["ForAllValues:StringNotEquals"].update({"aws:TagKeys": "project"})),
        ),
        "network tags accept the Project tag of another project": (
            "infra refused: create security group: ec2:CreateTags",
            edit(n, "CreateAndTag", lambda s: s["Condition"]["StringEquals"].pop("aws:RequestTag/Project")),
        ),
        "network tags go on later": (
            "infra refused: create launch template: ec2:CreateTags",
            lambda documents: pc.drop(documents, "ec2", "DenyLateTags"),
        ),
        "an instance starts outside a template": (
            "infra refused: RunInstances of an instance outside a launch template",
            edit(n, "LaunchNew", without("Bool")),
        ),
        "an image is used outside a template": (
            "infra refused: RunInstances of an image outside a launch template",
            edit(n, "LaunchImage", without("Bool")),
        ),
        "an instance starts in a subnet of another project": (
            "infra refused: RunInstances into a subnet of another project",
            edit(n, "LaunchUses", without("StringEquals")),
        ),
        "an instance starts from a template of another project": (
            "infra refused: RunInstances of a template of another project",
            edit(n, "LaunchUses", without("StringEquals")),
        ),
        "the host group is created without a numbered template version": (
            "infra refused: CreateAutoScalingGroup without a numbered template version",
            edit("autoscaling", "CreateProjectHostGroup", without("Bool")),
        ),
        "the host group is created without the project tag": (
            "infra refused: create auto scaling group: autoscaling:CreateAutoScalingGroup",
            edit("autoscaling", "CreateProjectHostGroup", without("StringEquals", "ForAnyValue:StringEquals")),
        ),
        "the host group is updated with an unspecified template version": (
            "infra refused: UpdateAutoScalingGroup with the version not specified",
            edit("autoscaling", "UpdateProjectHostGroup", without("BoolIfExists")),
        ),
        "any group name is managed": (
            "infra refused: DeleteAutoScalingGroup on another group name",
            edit("autoscaling", "DeleteOrRefreshProjectHostGroup", resource(f"arn:aws:autoscaling:{R}:{A}:autoScalingGroup:*:autoScalingGroupName/*")),
        ),
        "host group tags take any value": (
            "infra refused: host group tag Environment with another value",
            edit("autoscaling", "TagProjectHostGroup", without("StringEqualsIfExists")),
        ),
        "host group tags take any key": (
            "infra refused: host group tag with a key that is not declared",
            edit("autoscaling", "TagProjectHostGroup", without("ForAllValues:StringEquals")),
        ),
        "host group removal ignores ownership": (
            "infra refused: host group removal with another project",
            edit("autoscaling", "UntagProjectHostGroup", unrestricted_removal),
        ),
        "the tags of any group are removed": (
            "infra refused: tag removal on another group name",
            edit("autoscaling", "UntagProjectHostGroup", resource(f"arn:aws:autoscaling:{R}:{A}:autoScalingGroup:*:autoScalingGroupName/*")),
        ),
        "any budget is managed": (
            "infra refused: budgets:ModifyBudget on another budget name",
            edit("budgets", "ManageProjectBudget", resource(f"arn:aws:budgets::{A}:budget/*")),
        ),
        "the budget of another project is managed": (
            "infra refused: budgets:ViewBudget on the budget of another project",
            edit("budgets", "ManageProjectBudget", resource(f"arn:aws:budgets::{A}:budget/*_platform_{E}")),
        ),
        "a workgroup is created without the project tag": (
            "infra refused: create athena workgroup: athena:CreateWorkGroup",
            edit("athena", "CreateTaggedWorkgroups", without("StringEquals", "ForAnyValue:StringEquals")),
        ),
        "a workgroup of another project is managed": (
            "infra refused: refresh athena workgroup: athena:GetWorkGroup",
            edit("athena", "ManageProjectWorkgroups", without("StringEquals")),
        ),
        "a database is created with the tag of another project": (
            "infra refused: create glue database: glue:CreateDatabase",
            edit("glue", "CreateTaggedMirrorDatabases", without("StringEquals")),
        ),
        "a database of another project is managed": (
            "infra refused: refresh glue database: glue:GetTags",
            edit("glue", "ManageProjectMirrorDatabases", without("StringEquals")),
        ),
        "any document is read": (
            "infra refused: ssm:GetDocument on a document that is no forward document",
            edit("ssm", "ReadProjectForwardDocuments", resource(f"arn:aws:ssm:{R}:{A}:document/*")),
        ),
        "the session caller changes a forward document": (
            "infra refused: session caller ssm:UpdateDocument on",
            edit("ssm", "ReadProjectForwardDocuments", lambda s: s["Action"].append("ssm:UpdateDocument")),
        ),
        "the session caller picks the version of a forward document": (
            "infra refused: session caller ssm:UpdateDocumentDefaultVersion on",
            edit("ssm", "ReadProjectForwardDocuments", lambda s: s["Action"].append("ssm:UpdateDocumentDefaultVersion")),
        ),
        "tags at a launch go on any resource type": (
            "infra refused: CreateTags while RunInstances on vpc",
            lambda documents: pc.drop(documents, "ec2", "DenyLaunchTags"),
        ),
        "tags on an instance need no launch": (
            "infra refused: CreateTags while CreateVolume on an instance",
            lambda documents: pc.drop(documents, "ec2", "DenyInstances"),
        ),
    }
