"""Check that every IAM resource of the project is a bounded role or a policy that the plan test decides, and plant the defects that break it.

Terraform is the only evaluator: this check never reads Terraform source. It asks Terraform for three things in a scratch copy of the repository's ``infra/``.

1. The inventory: ``terraform graph -type=plan`` of every root (and of every folder of Terraform files that no root includes) lists the address of each
   resource, module resources included. An IAM resource outside ``infra/iam``, an IAM resource of a type that no boundary check decides, any other resource of
   ``infra/iam`` whose type is not known to grant nothing (``PLAIN_TYPES``) and a decided resource that the plan below does not create each fail the check.
   Terraform reads every file format, label form, escape and comment, so the check does not.
2. The contribution: ``role_boundary_matrix`` plans the cases that ``config/iam/activation_cases.json`` declares (the smallest and the largest plan, each
   documented feature profile and every other value of every input that changes a count) in each supported environment (``local.supported_environments``,
   as Terraform evaluates it), on the mock provider without a role mock, and hands each plan to the boundary evaluator (``tests/boundary_requests``). A case
   that the stack refuses must be declared refused with its precondition, and an input that changes a count and has no domain is found by planning it
   unknown, so a state that no plan reached is reported, never counted as covered. The check holds each planned instance to the outputs of its own plan that
   hand the decisions to the plan test ``project_role_boundaries``, so an instance that one environment or one case creates is judged in the plan that
   creates it, and so is each grant. Each created role is a key of ``project_role_boundaries`` with its planned boundary, which a family boundary of
   ``project_boundary_policies`` names. A delivery role that holds a data key grant is a key too, with its planned boundary. Each planned inline policy
   is an exact (role, policy) pair of ``project_role_policies``, and so is each planned
   attachment, resolved to the planned ``aws_iam_policy`` that its ``policy_arn`` names (each planned policy has its own mock ARN in the fixture). A
   reference that drops an instance, a comment, a string or an unrelated output does not count: only the instance in the output does. An attachment of a
   policy that the stack does not plan and a role, inline policy, managed policy or attachment whose relied attribute is not known at plan time fail: an
   unknown value decides nothing. That no role holds a grant itself (``inline_policy``, or ``managed_policy_arns``) is established by the plan of the
   omitted run alone (``check_omitted``). The fixture gives no resource but a role and those policies a mock value, so a grant that names the ARN of any
   other resource is unknown at plan time and fails.
3. The families: ``terraform console`` reports ``local.project_boundary_families``. Each family names a boundary file that exists, no boundary file writes a
   name that an input can move, and Terraform's own plan errors report a role that takes a family nothing defines.

``role_boundary_shards`` runs the steps as items (the graph, the names and one item for each declared case) and plants each defect in a copy of the initialized
scratch workspace (``defect_row``), here in a pool or as CI shards, and records whether the check, or the plan test that owns the defect, fails on it.
Run it with Terraform initialized offline: ``TF_CLI_ARGS_init=-plugin-dir=<providers folder>`` (a hosted run sets ``TF_PLUGIN_CACHE_DIR``).
"""

from __future__ import annotations

import json
import re
import shutil
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from scripts.infrastructure import role_boundary_matrix as matrix
from scripts.infrastructure import secret_read_grants
from scripts.infrastructure import terraform_eval as terraform
from scripts.project_names import DEFAULT_PROJECT

REPO_ROOT = Path(__file__).resolve().parents[2]
IAM = Path("infra/iam")
PREPARATION = Path("config/aws/iam_preparation.json")
MIRROR = Path("config/lakehouse/athena_mirror.json")
FIXTURE = matrix.FIXTURE
BOUNDARIES_TEST = "tests/project_role_boundaries.tftest.hcl"
PREPARATION_TEST = "tests/project_role_preparation.tftest.hcl"
# The delivery roles of github_oidc.tf carry their own boundaries and have their own plan test and check (run_policy_e2e.check_delivery_roles).
DELIVERY_RESOURCES = frozenset({"aws_iam_role.github", "aws_iam_role_policy.github"})
ROLE, ROLE_POLICY, POLICY, ATTACHMENT = "aws_iam_role", "aws_iam_role_policy", "aws_iam_policy", "aws_iam_role_policy_attachment"
# The IAM resource types that the plan decides. Any other type can grant a role what no decision reads.
DECIDED_TYPES = (ROLE, ROLE_POLICY, POLICY, ATTACHMENT)
UNGRANTING_TYPES = ("aws_iam_instance_profile", "aws_iam_openid_connect_provider")
# The other resource types of infra/iam. None gives a role or a user a policy. secret_read_grants reads the policy text that an endpoint or a topic holds. The
# check refuses every type that is not named here.
PLAIN_TYPES = (
    "aws_athena_workgroup",
    "aws_autoscaling_group",
    "aws_budgets_budget",
    "aws_glue_catalog_database",
    "aws_internet_gateway",
    "aws_launch_template",
    "aws_network_interface",
    "aws_route",
    "aws_route_table",
    "aws_route_table_association",
    "aws_security_group",
    "aws_sns_topic",
    "aws_sns_topic_policy",
    "aws_ssm_document",
    "aws_subnet",
    "aws_vpc",
    "aws_vpc_endpoint",
    "aws_vpc_security_group_egress_rule",
    "aws_vpc_security_group_ingress_rule",
    "terraform_data",
)
# The attributes that the check relies on, by type. A plan that does not know one of them decides nothing about the instance.
RELIED_ATTRIBUTES = {
    ROLE: ("name", "permissions_boundary"),
    ROLE_POLICY: ("role", "policy"),
    POLICY: ("policy", "arn"),
    ATTACHMENT: ("role", "policy_arn"),
}
# What the role mock of the mock providers omitted and formatted of the fixture returns for a role that leaves managed_policy_arns out: a known value that
# no role sets itself. The plan run has no role mock, so a computed value of a role stays unknown there; every root plan is judged.
OMITTED_MANAGED_POLICIES = ["arn:aws:iam::111111111111:policy/omitted_managed_policy_arns_sentinel"]
STACK_VARIABLES = matrix.STACK_VARIABLES
# A resource of one of these kinds names something an input of the stack chooses, so a family boundary writes it with a placeholder.
INPUT_NAMED_RESOURCE = re.compile(r'"(arn:[^"]*:(?:(?:database|table|workgroup)/|parameter|secret:)[^"]*)"')
# Every resource part that a family boundary may write for those kinds, whole: the input's placeholder and nothing written around it.
INPUT_NAMED_PARTS = frozenset(
    {
        "workgroup/${BOUNDARY_ATHENA_WORKGROUP}",
        "database/${BOUNDARY_GLUE_DATABASE}",
        "table/${BOUNDARY_GLUE_DATABASE}/*",
        "parameter${BOUNDARY_BOT_TOKEN_NAME}",
        "parameter${BOUNDARY_PARAMETER_PATH}",
        "parameter${BOUNDARY_PSEUDONYM_KEY_NAME}",
    }
)
PROBLEM_CHARACTERS = 600
ADMIN_ATTACHMENT = (
    'resource "aws_iam_role_policy_attachment" "extra" {\n  role       = "extra"\n  policy_arn = "arn:aws:iam::aws:policy/AdministratorAccess"\n}'
)
OUTSIDE_PARAMETER_POLICY = (
    'resource "aws_iam_role_policy" "extra" {\n  name = "extra"\n  role = "example_project_job_serve_task_dev"\n'
    '  policy = jsonencode({ Version = "2012-10-17", Statement = ['
    '{ Effect = "Allow", Action = "ssm:GetParameter", Resource = "arn:aws:ssm:*:*:parameter/outside/token" }] })\n}'
)
PRODUCTION_PARAMETER_POLICY = (
    'resource "aws_iam_role_policy" "extra" {\n  count = var.environment == "prod" && var.serve_prepared ? 1 : 0\n  name  = "extra"\n'
    '  role  = format(local.platform_name, "job_serve_task")\n'
    '  policy = jsonencode({ Version = "2012-10-17", Statement = ['
    '{ Effect = "Allow", Action = "ssm:GetParameter", Resource = "arn:aws:ssm:*:*:parameter/outside/token" }] })\n}'
)
COMPUTED_MANAGED_POLICIES = '\nresource "terraform_data" "arns" {\n  input = []\n}\n'
COMMENTED_HEADER_ROLE = (
    'resource "aws_iam_role" /* a comment\n   that spans lines */ "extra_commented" {\n  name = "extra"\n  assume_role_policy = local.ecs_tasks_trust\n}'
)


@dataclass(frozen=True)
class Workspace:
    """A scratch copy of ``infra/`` and the files it reads, with every root initialized."""

    root: Path
    roots: tuple[str, ...]

    @property
    def iam(self) -> Path:
        return self.root / IAM

    def folder(self, relative: str) -> Path:
        return self.root / "infra" / relative if relative else self.root / "infra"


def terraform_folders(infra: Path) -> list[Path]:
    """Every folder under infra/ that holds Terraform files, in either format. Terraform's file names decide this, not the text of a file."""
    found = {path.parent for pattern in ("*.tf", "*.tf.json") for path in infra.rglob(pattern) if ".terraform" not in path.parts}
    return sorted(found)


def included_folders(root: Path) -> set[Path]:
    """The folders that Terraform installed as modules of an initialized root, from the module manifest that ``terraform init`` wrote."""
    manifest = root / ".terraform" / "modules" / "modules.json"
    if not manifest.is_file():
        return set()
    return {(root / entry["Dir"]).resolve() for entry in json.loads(manifest.read_text(encoding="utf-8")).get("Modules", []) if entry.get("Dir")}


def build_workspace(repository: Path, scratch: Path) -> Workspace:
    """Copy the stacks into ``scratch`` and initialize each root, and each folder of Terraform files that no root includes."""
    terraform.copy_stack(repository, scratch)
    infra = scratch / "infra"
    folders = terraform_folders(infra)
    roots = [folder for folder in folders if (folder / ".terraform.lock.hcl").is_file()]
    for root in roots:
        terraform.initialize(root)
    covered = {included for root in roots for included in included_folders(root)}
    orphans = [folder for folder in folders if folder not in roots and folder.resolve() not in covered]
    for orphan in orphans:
        terraform.initialize(orphan)
    return Workspace(scratch, tuple(folder.relative_to(infra).as_posix() for folder in [*roots, *orphans]))


def shorten(text: str) -> str:
    return text if len(text) <= PROBLEM_CHARACTERS else text[:PROBLEM_CHARACTERS] + "..."


def split_address(address: str) -> tuple[list[str], str, str]:
    """The module path, the mode (``managed`` or ``data``) and the type of a resource address: ``module.<name>.`` pairs, ``data.`` or not, a type and a name."""
    parts = address.split(".")
    modules = []
    while len(parts) > 2 and parts[0] == "module":
        modules.append(parts[1])
        parts = parts[2:]
    mode = "data" if parts[0] == "data" else "managed"
    return modules, mode, parts[1] if mode == "data" and len(parts) > 1 else parts[0]


def ungranting_at_root(address: str) -> bool:
    """Whether ``address`` is a managed instance profile or identity provider of a stack's root module: it grants nothing, so no boundary decides it."""
    modules, mode, kind = split_address(address)
    return not modules and mode == "managed" and kind in UNGRANTING_TYPES


def unread_type(address: str) -> bool:
    """Whether ``address`` is a managed resource of infra/iam that is no IAM resource and whose type is not known to grant nothing."""
    _, mode, kind = split_address(address)
    return mode == "managed" and not kind.startswith("aws_iam_") and kind not in PLAIN_TYPES


# The IAM resources that infra/iam keeps only to order a later delete, each with the literal count 0 (airflow_launch_lineage: infra/iam/airflow_launch.tf,
# removed once the owner has applied step 3 there). No case creates one and it grants nothing, so no boundary decides it. A listed address that a declared
# case creates, or that the inventory no longer holds, is a problem: the list never hides a live resource and never outlives its block.
RETIRED_RESOURCES = frozenset({"aws_iam_role_policy.airflow_launch_lineage"})


def retired_created_problem(address: str) -> str:
    """The problem of a resource listed as retired that a declared case creates."""
    return f"{address} is listed in RETIRED_RESOURCES but a declared case creates it: remove it from the list, so the plan decides it"


def check_graphs(workspace: Workspace, selected: Sequence[str] | None = None) -> tuple[list[str], set[str]]:
    """Every IAM resource of the selected roots is a decided resource of infra/iam. Returns the problems and the decided addresses of infra/iam."""
    problems: list[str] = []
    decided: set[str] = set()
    for relative in workspace.roots:
        if selected is not None and relative not in selected:
            continue
        shown = relative.removeprefix("infra/")
        try:
            addresses = terraform.graph_addresses(workspace.folder(relative))
        except terraform.TerraformError as error:
            problems.append(f"{shown}: {error}")
            continue
        if relative == IAM.name:
            problems += [
                f"{shown}: {address} is listed in RETIRED_RESOURCES but the stack no longer declares it: remove it from the list"
                for address in sorted(RETIRED_RESOURCES - set(addresses))
            ]
            unread = [address for address in addresses if unread_type(address)]
            if unread:
                problems.append(
                    f"{shown}: {', '.join(unread)}: no boundary check reads a resource of this type, which may grant what no decision reads: use a policy "
                    "resource that the plan decides, or add a type that grants nothing to PLAIN_TYPES"
                )
        for address in addresses:
            modules, mode, kind = split_address(address)
            if mode != "managed" or not kind.startswith("aws_iam_") or (relative == IAM.name and address in RETIRED_RESOURCES):
                continue
            if relative != IAM.name or modules:
                problems.append(f"{shown}: {address} is outside infra/iam, where no boundary decides it")
            elif address in DELIVERY_RESOURCES or ungranting_at_root(address):
                continue
            elif kind not in DECIDED_TYPES:
                problems.append(f"{shown}: {address} is an IAM resource that no boundary check decides")
            else:
                decided.add(address)
    return problems, decided


def output_after(plan: Mapping[str, Any], name: str) -> Any:
    """The planned value of a root output, or None when the plan has no known value for it."""
    change = (plan.get("output_changes") or {}).get(name)
    if not isinstance(change, dict) or change.get("after_unknown"):
        return None
    return change.get("after")


def instance_base(address: str) -> str:
    """The address of the resource of an instance: ``aws_iam_role.job["x"]`` is ``aws_iam_role.job``."""
    return address.split("[", 1)[0]


def all_created_iam(plan: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """The IAM instances that a plan creates, the delivery roles included."""
    return [
        change
        for change in plan.get("resource_changes", [])
        if change.get("mode") == "managed"
        and str(change.get("type", "")).startswith("aws_iam_")
        and "create" in (change.get("change") or {}).get("actions", [])
    ]


def created_iam(plan: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """The IAM instances that a plan creates, without the delivery roles and their policies, whose own plan test decides their boundaries and grants."""
    return [change for change in all_created_iam(plan) if instance_base(change["address"]) not in DELIVERY_RESOURCES]


def created_delivery_roles(plan: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """The delivery roles that a plan creates: one is in project_role_boundaries while it holds a data key grant."""
    return [change for change in all_created_iam(plan) if change["type"] == ROLE and instance_base(change["address"]) in DELIVERY_RESOURCES]


def attributes(change: Mapping[str, Any]) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    """The planned values of an instance and the marks of the values that are not known until apply."""
    return change["change"].get("after") or {}, change["change"].get("after_unknown") or {}


def is_unknown(marker: Any) -> bool:
    """Whether a mark of ``after_unknown`` says that a value, or any part of it, is not known until apply."""
    if isinstance(marker, dict):
        return any(is_unknown(part) for part in marker.values())
    if isinstance(marker, list):
        return any(is_unknown(part) for part in marker)
    return marker is True


def unknown_attributes(change: Mapping[str, Any]) -> list[str]:
    """The attributes of an instance that the check relies on and that the plan does not know. A value that is unknown decides nothing."""
    after, unknown = attributes(change)
    return [name for name in RELIED_ATTRIBUTES.get(change["type"], ()) if is_unknown(unknown.get(name))]


def plan_environment(created: Sequence[Mapping[str, Any]]) -> str | None:
    """The environment that a plan is for, from the Environment tag that Terraform plans on every created role of the stack."""
    found = {(attributes(change)[0].get("tags") or {}).get("Environment") for change in created if change["type"] == ROLE} - {None}
    return next(iter(found)) if len(found) == 1 else None


def check_roles(
    created: Sequence[Mapping[str, Any]], delivery: Sequence[Mapping[str, Any]], boundaries: Mapping[Any, Any], documents: Mapping[Any, Any]
) -> list[str]:
    """Each created role has a known boundary of a family, is a key of project_role_boundaries and grants nothing itself. A delivery role of ``delivery`` may be
    listed too, only with the boundary that it carries."""
    problems: list[str] = []
    roles = {}
    for change in created:
        if change["type"] != ROLE:
            continue
        after, unknown = attributes(change)
        address, name, boundary = change["address"], after.get("name"), after.get("permissions_boundary")
        roles[name] = address
        problems += [f"{address}: {attribute} is not known at plan time, so the plan cannot decide it" for attribute in unknown_attributes(change)]
        if not boundary and not unknown.get("permissions_boundary"):
            problems.append(f"{address} has no permissions_boundary")
        elif boundary and boundary not in documents:
            problems.append(f"{address} has the permissions_boundary {boundary}, which no family boundary of project_boundary_policies names")
        if name not in boundaries:
            problems.append(f"{address} is not read by project_role_boundaries, so the plan test does not decide it")
        elif boundaries[name] != boundary:
            problems.append(f"{address} carries {boundary} but project_role_boundaries lists {boundaries[name]}")
        if after.get("inline_policy"):
            problems.append(f"{address}: inline_policy grants outside the decided policies")
        if after.get("managed_policy_arns") not in (None, OMITTED_MANAGED_POLICIES):
            problems.append(f"{address}: managed_policy_arns grants outside the decided policies")
    for change in delivery:
        after, _ = attributes(change)
        address, name, boundary = change["address"], after.get("name"), after.get("permissions_boundary")
        if name not in boundaries:
            continue
        roles[name] = address
        if boundaries[name] != boundary:
            problems.append(f"{address} carries {boundary} but project_role_boundaries lists {boundaries[name]}")
        elif boundary not in documents:
            problems.append(f"{address} has the permissions_boundary {boundary}, which no boundary of project_boundary_policies names")
    problems += [f"project_role_boundaries lists {name}, which no planned role has" for name in sorted(set(boundaries) - set(roles), key=str)]
    return problems


def unknown_policy_problems(created: Sequence[Mapping[str, Any]]) -> list[str]:
    """Each planned policy, managed policy or attachment whose relied attribute is not known at plan time: an unknown value decides nothing."""
    problems: list[str] = []
    for change in created:
        for name in unknown_attributes(change):
            if change["type"] == POLICY and name == "arn":
                problems.append(f"{change['address']} has no mock ARN in {FIXTURE}: give it its own override_resource arn there, so an attachment names it")
            elif change["type"] != ROLE:
                problems.append(f"{change['address']}: {name} is not known at plan time, so the plan cannot decide it")
    return problems


def check_policies(created: Sequence[Mapping[str, Any]], policies: list[Any]) -> list[str]:
    """Each planned inline policy and each planned attachment is one (role, policy) pair of project_role_policies, one pair for each instance.

    An attachment is resolved to the policy that its ``policy_arn`` names: each planned ``aws_iam_policy`` has its own mock ARN in the fixture.
    """
    problems = unknown_policy_problems(created)
    by_arn: dict[Any, list[Mapping[str, Any]]] = defaultdict(list)
    for change in created:
        if change["type"] == POLICY and not unknown_attributes(change):
            by_arn[attributes(change)[0].get("arn")].append(change)
    problems += [
        f"{' and '.join(change['address'] for change in changes)} share the mock ARN {arn}: each planned policy needs its own"
        for arn, changes in by_arn.items()
        if len(changes) > 1
    ]
    planned: list[tuple[str, Any, Any, str | None]] = []
    attached: set[Any] = set()
    for change in created:
        if unknown_attributes(change):
            continue
        after, _ = attributes(change)
        if change["type"] == ROLE_POLICY:
            planned.append((change["address"], after.get("role"), after.get("policy"), None))
        elif change["type"] == ATTACHMENT:
            arn = after.get("policy_arn")
            if arn not in by_arn:
                problems.append(f"{change['address']} attaches a policy_arn that is not a planned aws_iam_policy")
                continue
            attached.add(arn)
            policy = by_arn[arn][0]
            planned.append((change["address"], after.get("role"), attributes(policy)[0].get("policy"), policy["address"]))
    problems += [f"{changes[0]['address']} is attached to no role, so no decision reads it" for arn, changes in by_arn.items() if arn not in attached]
    remaining = Counter((entry.get("role"), entry.get("policy")) for entry in policies if isinstance(entry, dict))
    for address, role, text, policy_address in planned:
        if remaining[(role, text)] > 0:
            remaining[(role, text)] -= 1
        elif policy_address is None:
            problems.append(f"{address} is not read by project_role_policies, so the plan test does not decide its grant")
        else:
            problems.append(f"{address} attaches {policy_address}, which project_role_policies does not list for {role}")
    problems += [f"project_role_policies lists a policy of {role} that no planned inline or managed policy has" for role, _ in (+remaining).elements()]
    return problems


def check_contribution(plan: Mapping[str, Any]) -> list[str]:
    """Hold every IAM instance of one plan to the outputs of that same plan that hand the decisions to the plan test, and every secret
    that a policy reads, those of the delivery roles included, to the list of ``create_project_secrets``."""
    boundaries, policies, documents = (output_after(plan, name) for name in ("project_role_boundaries", "project_role_policies", "project_boundary_policies"))
    created, reads = created_iam(plan), secret_read_grants.read_problems(plan, STACK_VARIABLES)
    if not isinstance(boundaries, dict) or not isinstance(policies, list) or not isinstance(documents, dict):
        unknown = [
            name
            for name, value in (("project_role_boundaries", boundaries), ("project_role_policies", policies), ("project_boundary_policies", documents))
            if value is None
        ]
        return [
            *unknown_policy_problems(created),
            *reads,
            f"the plan holds no known {', '.join(unknown) or 'decision'} output, so no grant of it was decided: an unknown policy or ARN decides nothing",
        ]
    return check_roles(created, created_delivery_roles(plan), boundaries, documents) + check_policies(created, policies) + reads


def hold(plan: Mapping[str, Any], environment: str) -> tuple[list[str], set[str]]:
    """The problems of one plan held to its own instances, boundaries and environment, and the addresses of the IAM instances that it creates."""
    created = created_iam(plan)
    actual = plan_environment(created)
    problems = [f"plans the environment {actual}, not {environment}"] if actual != environment else []
    return problems + check_contribution(plan), {change["address"] for change in created}


def check_omitted(plan: Mapping[str, Any]) -> list[str]:
    """The plan of the omitted run: every created role, the delivery roles included, has the known value that the role mock gives an omitted
    ``managed_policy_arns`` and a known empty list of inline policies.

    This one assertion establishes that no role names managed policies or inline policies, by a plan of its own. A role that sets either argument, from a known
    value or from one that is unknown at plan time, has another value there. The plan run never decides it: it has no role mock.
    """
    problems: list[str] = []
    for change in all_created_iam(plan):
        if change["type"] != ROLE:
            continue
        after, unknown = attributes(change)
        holds = {"inline_policy": bool(after.get("inline_policy")), "managed_policy_arns": after.get("managed_policy_arns") != OMITTED_MANAGED_POLICIES}
        held = [name for name, given in holds.items() if given or is_unknown(unknown.get(name))]
        if held:
            verb = "is" if len(held) == 1 else "are"
            problems.append(
                f"{change['address']}: {' and '.join(held)} {verb} not omitted or {verb} not known at plan time, so the role may hold a policy that no "
                "decision reads"
            )
    return problems


JUDGE = matrix.Judge(root=hold, omitted=check_omitted)


def test_problems(test_file: str, status: int, events: Sequence[Mapping[str, Any]]) -> list[str]:
    """No problem when the test file passed and at least one run executed: a filter that matches no run passes with no summary of runs."""
    if status != 0:
        failed = {event.get("@testrun") for event in events if (event.get("test_run") or {}).get("status") in ("fail", "error")}
        shown = terraform.diagnostics([event for event in events if not event.get("@testrun") or event.get("@testrun") in failed])
        return [shorten(f"{test_file} fails: {' | '.join(shown) or f'status {status}'}")]
    if terraform.executed_runs(events) == 0:
        return [f"{test_file} ran no test: the filter matched no file or no run, so its passing proves nothing"]
    return []


def uncovered_problem(address: str) -> str:
    """The problem of a decided resource that no declared case creates."""
    return f"{address} is not created by any declared case of {matrix.REGISTRY}: add the case that sets the input that creates it, so the plan decides it"


def check_plan(workspace: Workspace, decided: set[str], report: dict[str, Any] | None = None, selected: Sequence[str] | None = None) -> list[str]:
    """Plan the declared cases in each supported environment and hold every plan to its own decided outputs and its own boundaries.

    The registry (config/iam/activation_cases.json) must fit the stack. ``selected`` names the cases to plan (all of them when omitted), and then a decided
    resource that no planned case creates is not a problem: only the full run answers that.
    """
    iam = workspace.iam
    try:
        registry = matrix.load_registry(workspace.root)
        variables = terraform.variable_values(iam, STACK_VARIABLES)
        environments = terraform.console_json(iam, "local.supported_environments", STACK_VARIABLES)
        problems = matrix.registry_problems(registry, variables, environments)
        if problems:
            return problems
        outcome = matrix.plan_cases(iam, registry, variables, environments, JUDGE, selected)
    except (terraform.TerraformError, OSError, ValueError, KeyError) as error:
        return [str(error)]
    if report is not None:
        report["activation_cases"] = outcome.report
    created = {instance_base(address) for item in outcome.planned for address in item.instances}
    missing = sorted(decided - created) if selected is None else []
    return (
        outcome.problems
        + [uncovered_problem(address) for address in missing]
        + [retired_created_problem(address) for address in sorted(RETIRED_RESOURCES & created)]
    )


def check_test(workspace: Workspace, test_file: str) -> list[str]:
    """One plan test file passes in the workspace, and at least one of its runs executed."""
    try:
        status, events = terraform.test_events(workspace.iam, test_file, plans=False)
    except terraform.TerraformError as error:
        return [str(error)]
    return test_problems(test_file, status, events)


def check_names(workspace: Workspace) -> list[str]:
    """Every family names an existing boundary file and no family boundary writes a name an input can move."""
    problems: list[str] = []
    try:
        families = terraform.console_json(workspace.iam, "local.project_boundary_families", STACK_VARIABLES)
    except terraform.TerraformError as error:
        return [str(error)]
    if not isinstance(families, dict) or "role" not in families:
        return ["project_boundaries.tf defines no role family"]
    preparation = json.loads((workspace.root / PREPARATION).read_text(encoding="utf-8"))
    mirror = json.loads((workspace.root / MIRROR).read_text(encoding="utf-8"))
    moved = [preparation.get("model_api_manifest_prefix"), mirror["workgroup"]["results_prefix"].rstrip("/")]
    for key, family in families.items():
        path = workspace.iam / "boundary" / family["file"]
        if not path.is_file():
            problems.append(f"the family {key} names the boundary file {family['file']}, which does not exist")
            continue
        text = path.read_text(encoding="utf-8")
        for resource in INPUT_NAMED_RESOURCE.findall(text):
            if resource.split(":", 5)[5] not in INPUT_NAMED_PARTS:
                problems.append(f"{family['file']}: {resource}, which must take its name from an input")
        problems += [f"{family['file']}: writes {name}, an input of the stack" for name in moved if name and f"/{name}/" in text]
    return problems


STEPS = ("graph", "matrix", "names")
AFTER_CONTROL = "after the control: "
CASE_SEPARATOR = "|"


def evaluate(workspace: Workspace, steps: Sequence[str] = STEPS, report: dict[str, Any] | None = None) -> list[str]:
    """Run the named steps in the workspace.

    ``graph`` (every root) or ``graph:<root>``; ``plan`` (the cases that the registry lists under ``smoke``, in each environment); ``matrix`` (every declared
    case, which takes minutes) or ``matrix:<case>|<case>`` (those cases); ``names``; ``test:<plan test file>``.
    """
    problems: list[str] = []
    decided: set[str] | None = None
    for step in steps:
        name, _, argument = step.partition(":")
        if name == "graph":
            found, listed = check_graphs(workspace, [argument] if argument else None)
            problems += found
            decided = listed if not argument or argument == IAM.name else decided
        elif name in ("plan", "matrix"):
            if decided is None:
                found, decided = check_graphs(workspace, [IAM.name])
                problems += found
            if name == "plan":
                selected: list[str] | None = list(matrix.load_registry(workspace.root)["smoke"])
            else:
                selected = argument.split(CASE_SEPARATOR) if argument else None
            problems += check_plan(workspace, decided, report, selected)
        elif name == "names":
            problems += check_names(workspace)
        elif name == "test":
            problems += check_test(workspace, argument)
        else:
            raise ValueError(f"unknown step {step}")
    return problems


def planted(directory: Path, name: str, change: Callable[[str], str]) -> None:
    """Rewrite one file of the copied stack."""
    path = directory / name
    text = path.read_text(encoding="utf-8")
    changed = change(text)
    if changed == text:
        raise RuntimeError(f"the planted defect changes nothing in {name}")
    path.write_text(changed, encoding="utf-8")


INGEST_BOUNDARY = "healthcare_hai_prediction_ingest_boundary_policy.json"
MISSING_BOUNDARY = "healthcare_hai_prediction_no_such_boundary_policy.json"


def missing_boundary_file(directory: Path) -> None:
    """Point the ingest family at a boundary file that is not in the copied stack."""
    if (directory / "boundary" / MISSING_BOUNDARY).exists():
        raise RuntimeError(f"the planted boundary file {MISSING_BOUNDARY} exists")
    planted(directory, "project_boundaries.tf", lambda text: text.replace(INGEST_BOUNDARY, MISSING_BOUNDARY, 1))


def added(directory: Path, name: str, text: str) -> None:
    """Write one new file into the copied stack."""
    (directory / name).write_text(text, encoding="utf-8")


def appended(block: str) -> Callable[[str], str]:
    """The change that adds one resource to a file."""
    return lambda text: f"{text}\n{block}\n"


EXTRA_POLICY = (
    'resource "aws_iam_policy" "extra" {\n  name   = "extra"\n'
    '  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "s3:GetObject", Resource = "*" }] })\n}'
)


DELIVERY_ATTACHMENT = (
    'resource "aws_iam_role_policy_attachment" "github_extra" {\n  role       = aws_iam_role.github["deploy"].name\n'
    '  policy_arn = "arn:aws:iam::aws:policy/AdministratorAccess"\n}'
)


def role_in_environment(environment: str | None) -> str:
    """A bounded role that is in no decided output and that the plan creates in one environment, or while the alerts topic input is off."""
    count = f'var.environment == "{environment}"' if environment else "var.alerts_topic_arn == null"
    return (
        f'resource "aws_iam_role" "extra_environment" {{\n  count                = {count} ? 1 : 0\n  name                 = "extra_environment"\n'
        "  assume_role_policy   = local.ecs_tasks_trust\n  permissions_boundary = local.project_boundary_arn.role\n}"
    )


def inline_policy(name: str = "extra", count: str | None = None) -> str:
    """A valid inline policy of a role that exists, for the plan to create (``count`` is its count expression, one instance when omitted)."""
    return (
        f'resource "aws_iam_role_policy" "{name}" {{\n{f"  count  = {count} ? 1 : 0\n" if count else ""}  name   = "{name}"\n'
        '  role   = "example_project_job_train_task_dev"\n'
        '  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "s3:GetObject", Resource = "*" }] })\n}'
    )


def second_instance_with_training_off(directory: Path) -> None:
    """A second instance of the features image grant that only a state with training off creates, which the decided list leaves out."""
    pull = "aws_iam_role_policy.job_features_image_pull"
    header = 'resource "aws_iam_role_policy" "job_features_image_pull" {\n  count = var.job_features_image_prepared ? 1 : 0'
    count = 'resource "aws_iam_role_policy" "job_features_image_pull" {\n  count = var.job_features_image_prepared ? (var.training_prepared ? 1 : 2) : 0'
    planted(directory, "job_writer.tf", lambda text: text.replace(header, count, 1))
    planted(directory, "project_boundaries.tf", lambda text: text.replace(f"    {pull},\n", f"    slice({pull}, 0, min(1, length({pull}))),\n", 1))


def hyphenated_flag_policy() -> str:
    """An inline policy that a flag input with a hyphen in its name creates, with the input declared beside it."""
    return f'variable "review-extra-flag" {{\n  type    = bool\n  default = false\n}}\n\n{inline_policy(count="var.review-extra-flag")}'


REGISTRY_FILE = f"../../{matrix.REGISTRY.as_posix()}"
POLICY_JSON = 'jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "s3:GetObject", Resource = "*" }] })'
TASK_ROLE = "example_project_job_train_task_dev"
REVIEW_GATE = (
    'resource "terraform_data" "review_gate" {\n  input = "gate"\n\n  lifecycle {\n    precondition {\n      condition     = var.monitoring_enabled\n'
    '      error_message = "The review gate needs monitoring."\n    }\n  }\n}'
)
COMPUTED_ARN_INLINE_POLICY = (
    '  max_session_duration = 3600\n  dynamic "inline_policy" {\n    for_each = startswith(aws_iam_role.task_execution.arn, "arn:") ? [1] : []\n'
    f'    content {{\n      name   = "hidden"\n      policy = {POLICY_JSON}\n    }}\n  }}\n'
)


ONE_GOLD_FAMILY = 'var.airflow_launch_prepared && length(var.airflow_launch_families) == 1 && contains(var.airflow_launch_families, "gold")'


def registry_change(edit: Callable[[dict[str, Any]], None]) -> Callable[[Path], None]:
    """The plant that edits the registry of the copied repository."""

    def plant(directory: Path) -> None:
        def change(text: str) -> str:
            registry = json.loads(text)
            edit(registry)
            return json.dumps(registry, indent=2, ensure_ascii=False) + "\n"

        planted(directory, REGISTRY_FILE, change)

    return plant


def third_environment_role(directory: Path) -> None:
    """The stack supports a third environment, and a role that only that environment creates is in no decided output."""
    planted(
        directory, "variables.tf", lambda text: text.replace('supported_environments = ["dev", "prod"]', 'supported_environments = ["dev", "prod", "qa"]', 1)
    )
    planted(directory, "serve.tf", appended(role_in_environment("qa")))


def refused_domain_value(registry: dict[str, Any]) -> None:
    """A value in a domain that only a refused case takes, so no planned case uses it."""
    registry["inputs"]["alerts_topic_arn"].append("not-an-arn")
    registry["refused"]['alerts_topic_arn="not-an-arn"'] = {"precondition": "an ARN", "why": "a stand-in"}


def with_refusing_gate(edit: Callable[[dict[str, Any]], None] | None = None) -> Callable[[Path], None]:
    """The plant that adds a precondition that refuses every case with monitoring off, and edits the registry when ``edit`` is given."""

    def plant(directory: Path) -> None:
        planted(directory, "serve.tf", appended(REVIEW_GATE))
        if edit is not None:
            registry_change(edit)(directory)

    return plant


def unknown_value_policy(resource: str) -> str:
    """A parameter grant of the serve role whose resource is ``resource``, an expression that is unknown at plan time, for the plan to create."""
    return (
        'resource "terraform_data" "review_stamp" {\n  input = timestamp()\n}\n\nresource "aws_iam_role_policy" "extra" {\n  name = "extra"\n'
        '  role = "example_project_job_serve_task_dev"\n  policy = jsonencode({ Version = "2012-10-17", Statement = ['
        f'{{ Effect = "Allow", Action = "ssm:GetParameter", Resource = {resource} }}] }})\n}}'
    )


def decided_extra(text: str) -> str:
    """The change to project_boundaries.tf that adds the policy ``extra`` to the decided list."""
    return text.replace("    aws_iam_role_policy.athena_reader,\n", "    aws_iam_role_policy.athena_reader,\n    [aws_iam_role_policy.extra],\n", 1)


def keyed_policy(arguments: str) -> str:
    """An inline policy of the train role that Terraform creates for each key of ``arguments``."""
    return f'resource "aws_iam_role_policy" "extra" {{\n{arguments}  name   = "extra"\n  role   = "{TASK_ROLE}"\n  policy = {POLICY_JSON}\n}}'


def role_without_boundary(label: str = '"extra_task"', body: str = "") -> str:
    """A valid role block with no permissions boundary, whose header the caller may write in any form."""
    return f'resource "aws_iam_role" {label} {{\n  name               = "extra"\n  assume_role_policy = local.ecs_tasks_trust\n{body}}}'


def with_extra_policy(change: Callable[[str], str], policy: str | None = None) -> Callable[[Path], None]:
    """The plant that adds an inline policy (``policy``, or a valid one) to serve.tf and changes project_boundaries.tf by ``change``."""

    def plant(directory: Path) -> None:
        planted(directory, "serve.tf", appended(policy or inline_policy()))
        planted(directory, "project_boundaries.tf", change)

    return plant


@dataclass(frozen=True)
class Defect:
    """A change to a copy of the stack, the steps that must fail on it and the text of the problem that names it."""

    plant: Callable[[Path], None]
    expected: str
    steps: tuple[str, ...] = ("plan",)
    # A repair of the planted copy after which the same steps must report no problem, for a problem whose text does not name its cause.
    control: Callable[[Path], object] | None = None


SSM_PARAMETER = f"arn:aws:ssm:us-west-2:111111111111:parameter/{DEFAULT_PROJECT}/"
SHARED_ARN = "arn:aws:secretsmanager:us-west-2:111111111111:secret:"
UNLISTED = ", which create_project_secrets does not list"
# Each statement of the planted policy and what the check must say that it reads: the action, the resource as Terraform text and the text of the problem.
UNLISTED_READS = (
    ('Action = "ssm:GetParameters"', f'Resource = "{SSM_PARAMETER}new_password"', f"{SSM_PARAMETER}new_password"),
    ('Action = "ssm:GetParameters"', 'Resource = [join("/", [local.review_folder, "joined_password"])]', f"{SSM_PARAMETER}joined_password"),
    ('Action = "ssm:GetParameters"', f'Resource = "{SSM_PARAMETER}redis_password."', f"{SSM_PARAMETER}redis_password."),
    ('Action = "ssm:GetParameters"', f'Resource = "{SSM_PARAMETER}redis_password-2"', f"{SSM_PARAMETER}redis_password-2"),
    ('Action = "ssm:GetParameters"', f'Resource = "{SSM_PARAMETER}pseudonym_key_other"', f"{SSM_PARAMETER}pseudonym_key_other"),
    ('Action = "ssm:GetParameters"', f'Resource = "{SSM_PARAMETER}*"', f"{SSM_PARAMETER}*"),
    ('Action = "ssm:Get*"', 'Resource = "*"', "*"),
    ('Action = ["SSM:*"]', f'Resource = "{SSM_PARAMETER}other_password"', f"{SSM_PARAMETER}other_password"),
    ('Action = "secretsmanager:GetSecretValue"', f'Resource = "{SHARED_ARN}epa_api_key-??????"', f"{SHARED_ARN}epa_api_key-??????"),
    ('Action = "ssm:GetParameters"', f'NotResource = "{SSM_PARAMETER}new_password"', "what NotResource leaves open"),
    ('NotAction = "s3:*"', 'Resource = "*"', "what NotAction leaves open"),
)


SSM_ENDPOINT = '  service_name        = "com.amazonaws.${var.aws_region}.ssm"\n'
ENDPOINT_GRANT = (
    '  policy = jsonencode({ Version = "2012-10-17", Statement = '
    f'[{{ Effect = "Allow", Principal = "*", Action = "ssm:GetParameter", Resource = "{SSM_PARAMETER}new_password" }}] }})\n'
)
DELIVERY_TRUST = "  assume_role_policy   = local.github_trust[each.key]\n"
HELD_GRANTS = (
    '  managed_policy_arns  = each.key == "ci_image" ? ["arn:aws:iam::aws:policy/SecretsManagerReadWrite"] : null\n'
    '  dynamic "inline_policy" {\n    for_each = each.key == "ci_image" ? [1] : []\n    content {\n      name   = "hidden"\n'
    '      policy = jsonencode({ Version = "2012-10-17", Statement = '
    f'[{{ Effect = "Allow", Action = "ssm:GetParameter", Resource = "{SSM_PARAMETER}new_password" }}] }})\n    }}\n  }}\n'
)
# The types of the locked AWS provider outside aws_iam_ that give a role or a user a policy, let one read a secret, or create IAM resources from a template.
GRANTING_TYPES = (
    "aws_budgets_budget_action",
    "aws_cloudcontrolapi_resource",
    "aws_cloudformation_stack",
    "aws_cloudformation_stack_set",
    "aws_kms_grant",
    "aws_quicksight_iam_policy_assignment",
    "aws_ram_resource_share",
    "aws_secretsmanager_secret",
    "aws_secretsmanager_secret_policy",
    "aws_serverlessapplicationrepository_cloudformation_stack",
    "aws_servicecatalog_provisioned_product",
    "aws_ssoadmin_account_assignment",
    "aws_ssoadmin_customer_managed_policy_attachment",
    "aws_ssoadmin_customer_managed_policy_attachments_exclusive",
    "aws_ssoadmin_managed_policy_attachment",
    "aws_ssoadmin_managed_policy_attachments_exclusive",
    "aws_ssoadmin_permission_set_inline_policy",
)


def hidden_grant_defects() -> dict[str, Defect]:
    """Grants outside the policy resources that the plan decides. Each row holds every form, and its expected text names each one, so a missed form fails it."""
    return {
        "a delivery role holds an inline policy and names managed policy ARNs": Defect(
            lambda root: planted(root, "github_oidc.tf", lambda text: text.replace(DELIVERY_TRUST, DELIVERY_TRUST + HELD_GRANTS, 1)),
            'aws_iam_role.github["ci_image"]: inline_policy and managed_policy_arns are not omitted',
            ("matrix:delivery_roles_only",),
        ),
        "resources of other types grant what no policy resource holds": Defect(
            lambda root: planted(root, "serve.tf", appended("\n".join(f'resource "{kind}" "extra" {{}}' for kind in GRANTING_TYPES))),
            f"iam: {', '.join(f'{kind}.extra' for kind in GRANTING_TYPES)}: no boundary check reads",
            ("graph:iam",),
        ),
    }


def secret_read_defects() -> dict[str, Defect]:
    """Read grants that the list of ``create_project_secrets`` does not cover, planted in the case with every flag. One policy holds every form of
    a grant, because each row plans the whole stack; the expected text names each form, so a form that is missed fails the row."""
    statements = ", ".join(f'{{ Effect = "Allow", {action}, {resource} }}' for action, resource, _ in UNLISTED_READS)
    policy = (
        f'locals {{\n  review_folder = "{SSM_PARAMETER.rstrip("/")}"\n}}\n\n'
        f'resource "aws_iam_role_policy" "extra" {{\n  name   = "extra"\n  role   = "{TASK_ROLE}"\n'
        f'  policy = jsonencode({{ Version = "2012-10-17", Statement = [{statements}] }})\n}}\n'
    )
    every_flag = ("matrix:every_flag",)
    return {
        "a role reads secrets that the list of the project does not hold": Defect(
            lambda root: planted(root, "serve.tf", appended(policy)),
            f"aws_iam_role_policy.extra reads {', '.join(text for *_, text in UNLISTED_READS)}{UNLISTED}",
            every_flag,
        ),
        "a policy file that reads secrets names one more": Defect(
            lambda root: planted(root, "owner_policies/task_execution.json", one_more_secret),
            f"aws_iam_role_policy.task_execution reads {SSM_PARAMETER}new_password{UNLISTED}",
            every_flag,
        ),
        "a delivery role reads a shared secret under another name": Defect(
            lambda root: planted(root, "variables.tf", lambda text: text.replace('= "dhi_token"', '= "other_token"', 1)),
            f'aws_iam_role_policy.github["ci_image"] reads {SHARED_ARN}other_token-??????{UNLISTED}',
            every_flag,
        ),
        "the policy of an endpoint names a secret that the list does not hold": Defect(
            lambda root: planted(root, "job_network.tf", lambda text: text.replace(SSM_ENDPOINT, SSM_ENDPOINT + ENDPOINT_GRANT, 1)),
            f"aws_vpc_endpoint.job_ssm[0] reads {SSM_PARAMETER}new_password{UNLISTED}",
            every_flag,
        ),
    }


def one_more_secret(text: str) -> str:
    """The change that adds a new secret to the list of a policy file, beside the database password."""
    listed = '"arn:aws:ssm:${AWS_REGION}:${AWS_ACCOUNT_ID}:parameter${POSTGRES_PASSWORD_NAME}",'
    return text.replace(listed, f'{listed}\n        "arn:aws:ssm:${{AWS_REGION}}:${{AWS_ACCOUNT_ID}}:parameter/{DEFAULT_PROJECT}/new_password",', 1)


def defects() -> dict[str, Defect]:
    """Every planted defect, by description."""
    boundaries = "project_boundaries.tf"
    return {
        "a role has no permissions boundary": Defect(
            lambda root: planted(root, "training.tf", lambda text: re.sub(r"\n\s*permissions_boundary = lookup\([^\n]*mlflow_task[^\n]*", "", text, count=1)),
            "aws_iam_role.mlflow_task[0] has no permissions_boundary",
        ),
        "a role boundary line does not use the family map": Defect(
            lambda root: planted(
                root,
                "serve.tf",
                lambda text: re.sub(r"permissions_boundary = lookup\(local\.project_role_boundary, [^\n]*", "permissions_boundary = null", text, count=1),
            ),
            "aws_iam_role.serve_task[0] has no permissions_boundary",
        ),
        "a role is left out of the boundary list": Defect(
            lambda root: planted(root, boundaries, lambda text: text.replace("    aws_iam_role.mlflow_task,\n", "", 1)),
            "aws_iam_role.mlflow_task[0] is not read by project_role_boundaries",
        ),
        "a role policy is left out of the decided policies": Defect(
            lambda root: planted(root, boundaries, lambda text: text.replace("    aws_iam_role_policy.job_features_image_pull,\n", "", 1)),
            "aws_iam_role_policy.job_features_image_pull[0] is not read by project_role_policies",
        ),
        "a role policy is filtered out of the decided policies by a for expression": Defect(
            lambda root: planted(
                root,
                boundaries,
                lambda text: text.replace(
                    "    aws_iam_role_policy.job_features_image_pull,\n",
                    "    [for policy in aws_iam_role_policy.job_features_image_pull : policy if false],\n",
                    1,
                ),
            ),
            "aws_iam_role_policy.job_features_image_pull[0] is not read by project_role_policies",
        ),
        "a role is filtered out of the boundary list by a for expression": Defect(
            lambda root: planted(
                root,
                boundaries,
                lambda text: text.replace("    aws_iam_role.mlflow_task,\n", "    [for role in [aws_iam_role.mlflow_task] : role if false],\n", 1),
            ),
            "aws_iam_role.mlflow_task[0] is not read by project_role_boundaries",
        ),
        "a managed policy attachment is filtered out of the decided policies": Defect(
            lambda root: planted(
                root,
                boundaries,
                lambda text: text.replace(
                    "aws_iam_policy.bronze_writer[key].policy }]", 'aws_iam_policy.bronze_writer[key].policy } if key != "owner_notice"]', 1
                ),
            ),
            'bronze_writer["owner_notice"] attaches aws_iam_policy.bronze_writer["owner_notice"], which project_role_policies does not list',
        ),
        "a new role without a boundary": Defect(
            lambda root: planted(root, "serve.tf", appended(role_without_boundary())), "aws_iam_role.extra_task has no permissions_boundary"
        ),
        "a role takes a family that is not defined": Defect(
            lambda root: planted(root, boundaries, lambda text: text.replace('athena_reader           = "catalog"', 'athena_reader           = "missing"', 1)),
            "Invalid index",
        ),
        "a family names a boundary file that does not exist": Defect(
            missing_boundary_file,
            # A summary keeps Terraform's detail only for refusals that the configuration writes, so the control proves the missing file is the cause.
            f"Invalid function argument ({boundaries}:",
            control=lambda root: shutil.copyfile(root / "boundary" / INGEST_BOUNDARY, root / "boundary" / MISSING_BOUNDARY),
        ),
        "an AWS managed policy is attached to a project role": Defect(
            lambda root: planted(
                root,
                "serve.tf",
                appended(ADMIN_ATTACHMENT),
            ),
            "aws_iam_role_policy_attachment.extra attaches a policy_arn that is not a planned aws_iam_policy",
        ),
        "a decided attachment attaches a policy that no decision reads": Defect(
            lambda root: planted(
                root,
                "bronze_writer.tf",
                lambda text: text.replace("policy_arn = each.value.arn", 'policy_arn = "arn:aws:iam::aws:policy/AdministratorAccess"', 1),
            ),
            'aws_iam_role_policy_attachment.bronze_writer["owner_notice"] attaches a policy_arn that is not a planned aws_iam_policy',
        ),
        "a role holds an inline policy block": Defect(
            lambda root: planted(
                root,
                "serve.tf",
                lambda text: text.replace("  max_session_duration = 3600\n", '  max_session_duration = 3600\n  inline_policy {\n    name = "x"\n  }\n', 1),
            ),
            "aws_iam_role.serve_task[0]: inline_policy grants outside the decided policies",
        ),
        "a role names managed policy ARNs": Defect(
            lambda root: planted(
                root,
                "serve.tf",
                lambda text: text.replace("  max_session_duration = 3600\n", "  max_session_duration = 3600\n  managed_policy_arns  = []\n", 1),
            ),
            "aws_iam_role.serve_task[0]: managed_policy_arns grants outside the decided policies",
        ),
        "a role takes its managed policy ARNs from a value that is unknown at plan time": Defect(
            lambda root: planted(
                root,
                "serve.tf",
                lambda text: (
                    text.replace("  max_session_duration = 3600\n", "  max_session_duration = 3600\n  managed_policy_arns  = terraform_data.arns.output\n", 1)
                    + COMPUTED_MANAGED_POLICIES
                ),
            ),
            "aws_iam_role.serve_task[0]: managed_policy_arns is not omitted",
        ),
        "an IAM resource of another type attaches policies": Defect(
            lambda root: planted(root, "serve.tf", appended('resource "aws_iam_role_policy_attachments_exclusive" "extra" {\n  role_name = "extra"\n}')),
            "aws_iam_role_policy_attachments_exclusive.extra is an IAM resource that no boundary check decides",
            ("graph:iam",),
        ),
        "an inline policy sits in another Terraform root": Defect(
            lambda root: planted(root, "../services/main.tf", appended('resource "aws_iam_role_policy" "extra" {\n  role = "extra"\n}')),
            "services: aws_iam_role_policy.extra is outside infra/iam",
            ("graph:services",),
        ),
        "a managed policy is attached in another Terraform root": Defect(
            lambda root: planted(root, "../jobs/host.tf", appended('resource "aws_iam_role_policy_attachment" "extra" {\n  role = "extra"\n}')),
            "jobs: aws_iam_role_policy_attachment.extra is outside infra/iam",
            ("graph:jobs",),
        ),
        "an attachment takes its policy from a map that is not a policy resource": Defect(
            lambda root: planted(
                root,
                "bronze_writer.tf",
                lambda text: text.replace(
                    "for_each = aws_iam_policy.bronze_writer", 'for_each = { x = { arn = "arn:aws:iam::aws:policy/AdministratorAccess" } }', 1
                ),
            ),
            "Invalid index",
        ),
        "a role without a boundary is written on one line": Defect(
            lambda root: planted(root, "serve.tf", appended('resource "aws_iam_role" "extra" { assume_role_policy = local.ecs_tasks_trust }')),
            "aws_iam_role.extra has no permissions_boundary",
        ),
        "a role is created in a module of another root": Defect(
            lambda root: planted(root, "../services/tests/flow/main.tf", appended('resource "aws_iam_role" "extra" {\n  name = "extra"\n}')),
            "jobs: module.host_flow.aws_iam_role.extra is outside infra/iam",
            ("graph:jobs",),
        ),
        "a project role without a boundary sits beside the delivery roles": Defect(
            lambda root: planted(root, "github_oidc.tf", appended(role_without_boundary('"extra"'))), "aws_iam_role.extra has no permissions_boundary"
        ),
        "a boundary writes a mirror workgroup literally": Defect(
            lambda root: planted(
                root,
                "boundary/healthcare_hai_prediction_catalog_boundary_policy.json",
                lambda text: text.replace("workgroup/${BOUNDARY_ATHENA_WORKGROUP}", "workgroup/${BOUNDARY_ATHENA_WORKGROUP}_hai_mirror", 1),
            ),
            "workgroup/${BOUNDARY_ATHENA_WORKGROUP}_hai_mirror, which must take its name from an input",
            ("names",),
        ),
        "a boundary writes the deployment prefix literally": Defect(
            lambda root: planted(
                root,
                "boundary/healthcare_hai_prediction_role_boundary_policy.json",
                lambda text: text.replace("${BOUNDARY_DEPLOYMENT_PREFIX}", "serving/deployments", 1),
            ),
            "serving/deployments, an input of the stack",
            ("names",),
        ),
        "a parameter name input that a run moves is missing from the boundary folders": Defect(
            lambda root: planted(root, boundaries, lambda text: text.replace("var.aws_polaris_reader_client_id_name, ", "", 1)),
            "moved input",
            (f"test:{BOUNDARIES_TEST}",),
        ),
        "the preparation holds an input that the plan test does not map": Defect(
            lambda root: planted(root, "../../config/aws/iam_preparation.json", lambda text: text.replace("{\n", '{\n  "extra_prepared": true,\n', 1)),
            "config/aws/iam_preparation.json and the inputs of this test differ",
            (f"test:{PREPARATION_TEST}",),
        ),
        "an inline policy is read only by an unrelated output": Defect(
            with_extra_policy(appended('output "unrelated" {\n  value = aws_iam_role_policy.extra\n}')),
            "aws_iam_role_policy.extra is not read by project_role_policies",
        ),
        "an inline policy is named only in a comment after the decided list": Defect(
            with_extra_policy(
                lambda text: text.replace("aws_iam_role_policy.athena_reader,\n", "aws_iam_role_policy.athena_reader, # aws_iam_role_policy.extra\n", 1)
            ),
            "aws_iam_role_policy.extra is not read by project_role_policies",
        ),
        "an inline policy is named only in a block comment and a string": Defect(
            with_extra_policy(
                lambda text: (
                    text.replace("aws_iam_role_policy.athena_reader,\n", "aws_iam_role_policy.athena_reader, /* aws_iam_role_policy.extra */ [],\n", 1)
                    + '\nlocals {\n  extra_name = "aws_iam_role_policy.extra"\n}\n'
                )
            ),
            "aws_iam_role_policy.extra is not read by project_role_policies",
        ),
        "a role without a boundary is declared in a Terraform JSON file": Defect(
            lambda root: added(root, "extra_role.tf.json", '{"resource": {"aws_iam_role": {"extra": {"name": "extra", "assume_role_policy": "{}"}}}}'),
            "aws_iam_role.extra has no permissions_boundary",
        ),
        "a managed attachment is declared in a Terraform JSON file": Defect(
            lambda root: added(
                root,
                "extra_attachment.tf.json",
                '{"resource": [{"aws_iam_role_policy_attachment": [{"extra": [{"role": "extra", "policy_arn": "arn:aws:iam::aws:policy/Administrator"}]}]}]}',
            ),
            "aws_iam_role_policy_attachment.extra attaches a policy_arn that is not a planned aws_iam_policy",
        ),
        "an inline policy is declared in a Terraform JSON file of another root": Defect(
            lambda root: added(root, "../jobs/extra.tf.json", '{"resource": {"aws_iam_role_policy": {"extra": {"role": "extra"}}}}'),
            "jobs: aws_iam_role_policy.extra is outside infra/iam",
            ("graph:jobs",),
        ),
        "a Terraform JSON file cannot be read": Defect(lambda root: added(root, "broken.tf.json", '{"resource": '), "broken.tf.json", ("graph:iam", "plan")),
        "a role without a boundary has a hyphen in its name": Defect(
            lambda root: planted(root, "serve.tf", appended(role_without_boundary('"extra-task"'))), "aws_iam_role.extra-task has no permissions_boundary"
        ),
        "a role without a boundary has bare block labels": Defect(
            lambda root: planted(root, "serve.tf", appended(role_without_boundary("extra_bare"))), "aws_iam_role.extra_bare has no permissions_boundary"
        ),
        "a role without a boundary is declared after a block comment of several lines in its header": Defect(
            lambda root: planted(
                root,
                "serve.tf",
                appended(COMMENTED_HEADER_ROLE),
            ),
            "aws_iam_role.extra_commented has no permissions_boundary",
        ),
        "a role without a boundary has an escaped quoted label": Defect(
            lambda root: planted(root, "serve.tf", appended(role_without_boundary('"extra\\u005Fescaped"'))),
            "aws_iam_role.extra_escaped has no permissions_boundary",
        ),
        "a role without a boundary has a bare Unicode label": Defect(
            lambda root: planted(root, "serve.tf", appended(role_without_boundary("éxtra"))), "aws_iam_role.éxtra has no permissions_boundary"
        ),
        "a role boundary lookup falls back to no boundary": Defect(
            lambda root: planted(
                root,
                "serve.tf",
                lambda text: text.replace(
                    'format(local.platform_name, "job_serve_task"), local.project_boundary_arn.role)', 'format(local.platform_name, "job_serve_task"), null)', 1
                ),
            ),
            "aws_iam_role.serve_task[0] has no permissions_boundary",
        ),
        "an override file replaces the decided list": Defect(
            lambda root: added(root, "project_boundaries_override.tf", "locals {\n  project_role_policies = []\n}\n"), "is not read by project_role_policies"
        ),
        "an output stops handing the role boundaries to the plan test": Defect(
            lambda root: planted(root, boundaries, lambda text: text.replace("  value       = local.project_role_boundaries", "  value       = {}", 1)),
            "plan holds no project role",
        ),
        "a prefix input is left out of the prefix list": Defect(
            lambda root: planted(
                root, boundaries, lambda text: text.replace("project_parameter_prefixes = [var.pseudonym_key_prefix]", "project_parameter_prefixes = []", 1)
            ),
            "moved input",
            (f"test:{BOUNDARIES_TEST}",),
        ),
        "a root pseudonym prefix is the default of the input": Defect(
            lambda root: planted(
                root,
                "bronze_writer_variables.tf",
                lambda text: text.replace('default     = "/healthcare_hai_prediction/pseudonym_key_"', 'default     = "/"', 1),
            ),
            "Use a parameter path prefix that starts with a slash",
        ),
        "an empty pseudonym prefix is the default of the input": Defect(
            lambda root: planted(
                root,
                "bronze_writer_variables.tf",
                lambda text: text.replace('default     = "/healthcare_hai_prediction/pseudonym_key_"', 'default     = ""', 1),
            ),
            "Use a parameter path prefix that starts with a slash",
        ),
        "an attachment is redirected to another planned managed policy": Defect(
            lambda root: planted(
                root,
                "bronze_writer.tf",
                lambda text: text.replace("policy_arn = each.value.arn", 'policy_arn = aws_iam_policy.bronze_writer["source_lists"].arn', 1),
            ),
            'attaches aws_iam_policy.bronze_writer["source_lists"], which project_role_policies does not list',
        ),
        "a managed policy has no mock ARN of its own": Defect(
            lambda root: planted(root, "serve.tf", appended(EXTRA_POLICY)), "aws_iam_policy.extra has no mock ARN"
        ),
        "a role holds an inline policy that is unknown at plan time": Defect(
            lambda root: planted(
                root,
                "serve.tf",
                lambda text: (
                    text.replace(
                        "  max_session_duration = 3600\n",
                        '  max_session_duration = 3600\n  dynamic "inline_policy" {\n    for_each = terraform_data.arns.output\n'
                        "    content {\n      name = inline_policy.key\n    }\n  }\n",
                        1,
                    )
                    + COMPUTED_MANAGED_POLICIES
                ),
            ),
            "aws_iam_role.serve_task[0]: inline_policy is not omitted or is not known at plan time",
        ),
        "a role that only production creates is left out of the boundary list": Defect(
            lambda root: planted(root, "serve.tf", appended(role_in_environment("prod"))),
            "aws_iam_role.extra_environment[0] is not read by project_role_boundaries",
        ),
        "a role that exists only while the optional inputs are off is left out of the boundary list": Defect(
            lambda root: planted(root, "serve.tf", appended(role_in_environment(None))),
            "aws_iam_role.extra_environment[0] is not read by project_role_boundaries",
        ),
        "a role that only a third environment creates is left out of the boundary list": Defect(
            third_environment_role, "aws_iam_role.extra_environment[0] is not read by project_role_boundaries"
        ),
        "a policy is attached to a delivery role": Defect(
            lambda root: planted(root, "github_oidc.tf", appended(DELIVERY_ATTACHMENT)),
            "aws_iam_role_policy_attachment.github_extra attaches a policy_arn that is not a planned aws_iam_policy",
        ),
        "a granted parameter outside every boundary path is decided against the boundary": Defect(
            with_extra_policy(
                lambda text: text.replace(
                    "    aws_iam_role_policy.athena_reader,\n", "    aws_iam_role_policy.athena_reader,\n    [aws_iam_role_policy.extra],\n", 1
                ),
                OUTSIDE_PARAMETER_POLICY,
            ),
            "outside the role's boundary",
            (f"test:{BOUNDARIES_TEST}",),
        ),
        "a decided parameter grant outside the boundary exists only in production": Defect(
            with_extra_policy(
                lambda text: text.replace(
                    "    aws_iam_role_policy.athena_reader,\n", "    aws_iam_role_policy.athena_reader,\n    aws_iam_role_policy.extra,\n", 1
                ),
                PRODUCTION_PARAMETER_POLICY,
            ),
            "outside the role's boundary",
        ),
        "a second instance of a decided policy exists only with the features image prepared and training off": Defect(
            second_instance_with_training_off, "aws_iam_role_policy.job_features_image_pull[1] is not read by project_role_policies", ("matrix:training_off",)
        ),
        "an inline policy exists only with a flag of an input that a hyphen names": Defect(
            lambda root: planted(root, "serve.tf", appended(hyphenated_flag_policy())),
            "var.review-extra-flag can change the IAM instances",
        ),
        "an instance exists only when an input with a non-empty default is switched off, and the input has no domain": Defect(
            lambda root: planted(
                root,
                "serve.tf",
                appended(f'variable "review_extra_flag" {{\n  type    = bool\n  default = true\n}}\n\n{inline_policy(count="!var.review_extra_flag")}'),
            ),
            "var.review_extra_flag can change the IAM instances",
        ),
        "an input that holds a list changes how many instances a for_each creates and has no domain": Defect(
            lambda root: planted(
                root,
                "serve.tf",
                appended(
                    'variable "review_extra_modes" {\n  type    = list(string)\n  default = ["a"]\n}\n\n'
                    + keyed_policy("  for_each = toset(var.review_extra_modes)\n").replace('name   = "extra"', 'name   = "extra_${each.key}"')
                ),
            ),
            "var.review_extra_modes can change the IAM instances",
        ),
        "a precondition refuses a case and the registry does not declare the refusal": Defect(
            with_refusing_gate(), "does not declare it: name the precondition that makes the case impossible"
        ),
        "a declared refusal names another precondition than the stack's": Defect(
            with_refusing_gate(lambda registry: registry["refused"].update({"defaults": {"precondition": "another precondition", "why": "a stand-in"}})),
            "but not for the precondition that config/iam/activation_cases.json names",
        ),
        "a declared refusal is one that the stack does not make": Defect(
            registry_change(lambda registry: registry["refused"].update({"defaults": {"precondition": "no such precondition", "why": "a stand-in"}})),
            "is declared refused in config/iam/activation_cases.json",
        ),
        "a domain value has no planned case": Defect(registry_change(refused_domain_value), "is in its domain but no planned case uses it"),
        "the default of an input is outside its domain": Defect(
            registry_change(lambda registry: registry["inputs"].update({"github_oidc_enabled": [False]})), "is not in its domain"
        ),
        "the registry lists an input that the stack does not have": Defect(
            registry_change(lambda registry: registry["inputs"].update({"no_such_input": [False, True]})), "which is not an input of the stack"
        ),
        "a refusal does not name the precondition": Defect(
            registry_change(lambda registry: registry["refused"]["training_prepared=false"].update({"precondition": ""})),
            "does not name the precondition that makes the case impossible",
        ),
        "a declared refusal names no environment": Defect(
            registry_change(lambda registry: registry["refused"]["training_prepared=false"].update({"environments": []})), "names no environment"
        ),
        "a flag lists numbers as its domain": Defect(
            registry_change(lambda registry: registry["inputs"].update({"github_oidc_enabled": [0, 1]})), "is not in its domain"
        ),
        "a provider block is declared in a Terraform JSON file of the stack": Defect(
            lambda root: added(root, "provider_extra.tf.json", json.dumps({"provider": {"aws": [{"alias": "extra", "region": "us-west-2"}]}})),
            "declares a provider in provider_extra.tf.json",
        ),
        **{
            f"a decided policy names the ARN of {about}": Defect(
                with_extra_policy(decided_extra, unknown_value_policy(reference)), "aws_iam_role_policy.extra: policy is not known at plan time"
            )
            for about, reference in (
                ("the budget alerts topic", "aws_sns_topic.budget_alerts.arn"),
                ("the host autoscaling group", "aws_autoscaling_group.host.arn"),
                ("the host instance profile", "aws_iam_instance_profile.ecs_host.arn"),
                ("the GitHub OIDC provider", "one(aws_iam_openid_connect_provider.github[*].arn)"),
            )
        },
        "a role takes an inline policy that waits for the ARN of a role": Defect(
            lambda root: planted(root, "serve.tf", lambda text: text.replace("  max_session_duration = 3600\n", COMPUTED_ARN_INLINE_POLICY, 1)),
            "aws_iam_role.serve_task[0]: inline_policy",
        ),
        "a decided policy is unknown at plan time": Defect(
            with_extra_policy(decided_extra, unknown_value_policy("terraform_data.review_stamp.output")),
            "aws_iam_role_policy.extra: policy is not known at plan time",
        ),
        "a decided policy names the ARN of a role that the plan does not know": Defect(
            with_extra_policy(decided_extra, unknown_value_policy("aws_iam_role.task_execution.arn")),
            "aws_iam_role_policy.extra: policy is not known at plan time",
        ),
        "an instance exists only when the launch families are exactly one named family": Defect(
            lambda root: planted(
                root,
                "serve.tf",
                appended(keyed_policy(f"  count  = {ONE_GOLD_FAMILY} ? 1 : 0\n")),
            ),
            "aws_iam_role_policy.extra[0] is not read by project_role_policies",
            ('matrix:airflow_launch_families=["gold"]',),
        ),
        "an instance exists for each pair of an owner address and a host port": Defect(
            lambda root: planted(
                root,
                "serve.tf",
                appended(
                    keyed_policy(
                        "  for_each = length(var.owner_ip_cidrs) > 1 && length(var.host_ingress_ports) > 1 ? "
                        '{ for pair in setproduct(var.owner_ip_cidrs, var.host_ingress_ports) : replace("${pair[0]}_${pair[1]}", "/", "_") => pair } : {}\n'
                    ).replace('name   = "extra"', 'name   = "extra_${each.key}"')
                ),
            ),
            "is not read by project_role_policies",
            ("matrix:ingress_pairs",),
        ),
        "the plan no longer refuses a family boundary over the managed policy limit": Defect(
            lambda root: planted(
                root,
                boundaries,
                lambda text: re.sub(
                    r"\n  precondition \{\n    condition     = alltrue\(\[for size in values\(local\.project_boundary_size\).*?\n  \}\n",
                    "\n",
                    text,
                    count=1,
                    flags=re.DOTALL,
                ),
            ),
            "Missing expected failure",
            (f"test:{BOUNDARIES_TEST}",),
        ),
        **hidden_grant_defects(),
        **secret_read_defects(),
        "a plan test filter matches no test file": Defect(lambda root: None, "ran no test", ("test:tests/no_such_plan_test.tftest.hcl",)),
    }


def copy_workspace(workspace: Workspace, scratch: Path) -> Workspace:
    """A copy of an initialized workspace: provider links stay links, so no provider is copied or initialized again."""
    shutil.copytree(workspace.root, scratch, symlinks=True, dirs_exist_ok=True)
    return Workspace(scratch, workspace.roots)


def defect_evidence(name: str, row: Mapping[str, Any]) -> bool:
    """Whether a row shows what its defect requires. A pool item, a shard and the combine step all judge a row with this.

    Every row records ``control_passed``. The baseline found nothing and ran no control (None). A defect found a problem with its expected diagnostic, and
    a defect with a control repair also passed that repair (True); one without a control records None.
    """
    found = row.get("found")
    if (
        row.get("defect") != name
        or "control_passed" not in row
        or not isinstance(found, list)
        or not all(isinstance(item, str) and item.strip() for item in found)
    ):
        return False
    if name == "baseline":
        return not found and row["control_passed"] is None
    defect = defects().get(name)
    if defect is None or row["control_passed"] is not (None if defect.control is None else True):
        return False
    return any(defect.expected in item for item in found) and not any(item.startswith(AFTER_CONTROL) for item in found)


def baseline_row(workspace: Workspace) -> dict[str, Any]:
    """The unchanged workspace must pass every step but ``matrix``."""
    found = evaluate(workspace, ("graph", "plan", "names"))
    return {"defect": "baseline", "caught": not found, "found": found, "control_passed": None}


def defect_row(copy: Workspace, description: str, defect: Defect) -> dict[str, Any]:
    """Plant ``defect`` in the copy and record whether its steps fail with its text; a control repair must then pass the same steps.

    A row shows the first three problems, and the one that holds the expected diagnostic when it is not among them.
    """
    defect.plant(copy.iam)
    found = evaluate(copy, defect.steps)
    match = next((problem for problem in found if defect.expected in problem), None)
    shown = found[:3]
    if match is not None and match not in shown:
        shown.append(match)
    control_passed: bool | None = None
    if match is not None and defect.control is not None:
        defect.control(copy.iam)
        repaired = evaluate(copy, defect.steps)
        control_passed = not repaired
        shown += [f"{AFTER_CONTROL}{problem}" for problem in repaired[:3]]
    caught = match is not None and control_passed is not False
    return {"defect": description, "caught": caught, "found": shown, "control_passed": control_passed}
