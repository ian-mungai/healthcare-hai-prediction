"""Every command that finds a resource by tag, name or list sees only its own set, in an account and region that hold two.

The commands and the shell code run as they are, with the stand-in account of ``scripts/infrastructure/two_set_stand_ins.py`` as their ``aws``. The two project
names are as close as the settings allow: the first begins the second.

The last part plants a mistake for each check of ``scripts/infrastructure/run_two_sets_e2e.py``, so a later change of that run cannot let one pass.
"""

from __future__ import annotations

import copy
import functools
import json
import os
import re
import shlex
import sys
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from infra.iam.scripts import manage_policies
from orchestration.ecs_adapter import FamilyNames
from scripts.acquisition.s3_store import AwsCli
from scripts.infrastructure import alert_email, host_session, open_ui, secret_metadata_apply, terraform_eval, two_set_stand_ins
from scripts.infrastructure import run_two_sets_e2e as two_sets
from scripts.infrastructure.aws_tasks import TaskCleanup
from scripts.infrastructure.github_stand_in import REPOSITORY
from scripts.infrastructure.host_launch_settle import HostLaunchSettle
from scripts.infrastructure.render_project_config import STAND_IN_GITHUB_SUBJECT
from scripts.infrastructure.run_project_name_e2e import Deployment, run_module, write_settings
from scripts.infrastructure.stack_settings import stack_resources
from scripts.infrastructure.state_migration import STACKS
from scripts.process import run_command
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
ENVIRONMENT = "dev"
FIRST, SECOND = "ward", "ward_reports"
SETS = {FIRST: 1, SECOND: 2}
BOTH_WAYS = pytest.mark.parametrize("project", SETS)


@pytest.fixture
def account(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Callable[..., None]]:
    """Put an account on ``PATH``: both sets run, unless the caller names the one that is off."""

    def install(off: str | None = None) -> None:
        held = [item for project, index in SETS.items() for item in two_set_stand_ins.resources(project, ENVIRONMENT, index, project != off)]
        two_set_stand_ins.install(tmp_path, sys.executable, held)

    install()
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    yield install


def settings(project: str) -> dict[str, str]:
    return {
        "aws_profile": f"{project}_{ENVIRONMENT}",
        "aws_region": two_set_stand_ins.REGION,
        "environment": ENVIRONMENT,
        "expected_account_id": two_set_stand_ins.ACCOUNT,
        "project_name": project,
        "data_bucket_name": f"{project.replace('_', '-')}-example",
    }


def session(project: str) -> host_session.Session:
    names = host_session.Names(
        cluster=f"{project}_cluster_{ENVIRONMENT}",
        group=f"{project}_host_{ENVIRONMENT}",
        provider=f"{project}_host_{ENVIRONMENT}",
        project_tag=project,
        services={"postgres": f"{project}_postgres_{ENVIRONMENT}"},
        one_shot={},
    )
    made = host_session.Session(AwsCli(settings(project)), names, job_names=FamilyNames.deployment(project, ENVIRONMENT))
    made.launch_settle = HostLaunchSettle(made)
    return made


def ident(project: str) -> str:
    return f"{SETS[project]:017x}"


@BOTH_WAYS
def test_a_web_interface_opens_on_the_host_of_its_own_set(account: Callable[..., None], project: str) -> None:
    client = AwsCli(settings(project))
    check(open_ui.host_instance(client, project, ENVIRONMENT) == f"i-{ident(project)}", "the instance of the set")
    account(off=project)
    with pytest.raises(open_ui.OpenUiError, match="no running instance"):
        open_ui.host_instance(client, project, ENVIRONMENT)


@BOTH_WAYS
def test_a_host_that_is_off_counts_no_instance_while_the_other_set_runs(account: Callable[..., None], project: str) -> None:
    on = session(project).status()
    check((on["desired_capacity"], on["group_instances"], on["active_container_instances"], on["absent_services"]) == (1, 1, 1, []), f"on: {on}")
    account(off=project)
    off = session(project).status()
    check((off["desired_capacity"], off["group_instances"], off["active_container_instances"]) == (0, 0, 0), f"off: {off}")


@BOTH_WAYS
def test_a_stop_finds_only_the_job_tasks_of_its_own_set(account: Callable[..., None], project: str) -> None:
    def families() -> list[str]:
        return [task.family for task in TaskCleanup(session(project), FamilyNames.deployment(project, ENVIRONMENT)).discover()]

    check(families() == [f"{project}_job_gold_host_{ENVIRONMENT}"], f"the running jobs: {families()}")
    account(off=project)
    check(families() == [], f"the running jobs of a set that is off: {families()}")


def host_name(name: str) -> str:
    """The middle part of a name of infra/iam/host.tf, followed through the locals that hold it."""
    source = (ROOT / "infra/iam/host.tf").read_text(encoding="utf-8")
    made = re.search(rf'^ *{name} *= *format\(local\.platform_name, "(\w+)"\)$', source, re.M)
    given = re.search(rf"^ *{name} *= *local\.(\w+)$", source, re.M)
    if made is not None:
        return made.group(1)
    check(given is not None, f"{name} is not found in infra/iam/host.tf")
    return host_name(given.group(1)) if given else ""


@BOTH_WAYS
def test_the_boot_of_a_host_finds_its_own_disks_and_address(account: Callable[..., None], project: str) -> None:
    """The four lookups of the boot script, with the values that infra/iam gives the script."""
    template = (ROOT / "infra/iam/host_boot.sh.tftpl").read_text(encoding="utf-8")
    lookups = re.findall(r'^(\w+)=\$\(run_within 60 "\$current_step" (aws ec2 describe-[^\n]*--filters [^\n]*)\) \|\| \{$', template, re.M)
    values = {"region": two_set_stand_ins.REGION, "project_tag": project}
    for name in ("data_volume_name", "scratch_volume_name", "address_name", "interface_name"):
        check(f'{name}="${{{name}}}"' in template, f"the boot script does not take {name}")
        values[name] = f"{project}_{host_name(name)}_{ENVIRONMENT}"
    script = "".join(f"{name}={shlex.quote(value)}\n" for name, value in values.items())
    found = {name: run_command("bash", ["-c", f"{script}{lookup}"], timeout=60).stdout.strip() for name, lookup in lookups}
    number = SETS[project]
    wanted = {
        "volume": f"vol-{ident(project)}",
        "scratch": f"vol-1{ident(project)[1:]}",
        "allocation": f"eipalloc-{ident(project)}",
        "interface": f"eni-{ident(project)}\t10.40.0.{number + 20}",
    }
    check(found == wanted, f"the boot finds {found}")


@BOTH_WAYS
@pytest.mark.parametrize("script", ["data_volume_swap.sh", "data_volume_swap_rollback.sh"])
def test_a_volume_swap_finds_the_volumes_of_its_own_set(account: Callable[..., None], project: str, script: str) -> None:
    text = (ROOT / "scripts/infrastructure/owner" / script).read_text(encoding="utf-8")
    lookup = re.search(r"^volumes_named\(\) \{\n.*?^\}\n", text, re.M | re.S)
    check(lookup is not None, f"{script} has no volumes_named")
    values = {"PROJECT": project, "PROJECT_PROFILE": "example_profile", "REGION": two_set_stand_ins.REGION}
    script_text = "".join(f"{name}={value}\n" for name, value in values.items()) + (lookup.group(0) if lookup else "")
    result = run_command("bash", ["-c", f"{script_text}volumes_named {project}_host_data_{ENVIRONMENT}"], timeout=60)
    check(result.stdout.strip() == f"vol-{ident(project)}", f"{script} finds {result.stdout!r} {result.stderr}")


@BOTH_WAYS
def test_the_alert_address_is_read_from_the_topic_of_its_own_set(account: Callable[..., None], project: str) -> None:
    other = SECOND if project == FIRST else FIRST
    topic = f"arn:aws:sns:{two_set_stand_ins.REGION}:{two_set_stand_ins.ACCOUNT}:{project}_alerts_{ENVIRONMENT}"
    config: Any = SimpleNamespace(profile="example_profile", region=two_set_stand_ins.REGION, address=f"{other}@example.com")
    check(alert_email.subscription_status(config, alert_email.Subject.ALERTS, topic) == alert_email.Status.NONE, "the address of the other set is not here")


@BOTH_WAYS
def test_the_parameter_listing_names_the_folder_of_its_own_set(project: str) -> None:
    """Parameter Store compares the start of a name, so the folder must end where the project name ends."""
    held = [f"/{name}/postgres_password" for name in SETS]

    def describe_parameters(**request: Any) -> dict[str, Any]:
        [chosen] = request["ParameterFilters"]
        check(chosen["Key"] == "Name" and chosen["Option"] == "BeginsWith", f"the filter is {chosen}")
        found = [name for name in held if name.startswith(tuple(chosen["Values"]))]
        return {"Parameters": [{"Name": name, "Type": "SecureString", "KeyId": "example", "Version": 1} for name in found]}

    client = SimpleNamespace(describe_parameters=describe_parameters)
    found = secret_metadata_apply.DeploymentReads(settings(project), lambda *_: client).secret_keys()
    check(list(found) == [f"/{project}/postgres_password"], f"the listing gives {list(found)}")


@BOTH_WAYS
def test_the_policy_tool_takes_only_the_policies_of_its_own_set(project: str) -> None:
    names = {name: manage_policies.Names(name, ENVIRONMENT) for name in SETS}
    listed = [
        {"PolicyName": policy, "Arn": f"arn:aws:iam::{two_set_stand_ins.ACCOUNT}:policy/{policy}"}
        for name in names.values()
        for policy in sorted(manage_policies.project_policy_names(name))
    ]
    iam: Any = SimpleNamespace(
        get_paginator=lambda _: SimpleNamespace(paginate=lambda **_: [{"Policies": listed}]), list_policies=lambda **_: {"Policies": listed}
    )
    found = manage_policies.local_policies(iam, names[project])
    check(set(found) == set(manage_policies.project_policy_names(names[project])), f"the tool finds {sorted(found)}")
    other = names[SECOND if project == FIRST else FIRST]
    check(not set(found) & set(manage_policies.project_policy_names(other)), "a policy of the other set")


# The checks of run_two_sets_e2e.py, each with a mistake that it must refuse. The two sets are small made-up plans with the real policies of the project user.
SETS_OF_RUN = (two_sets.FIRST, two_sets.SECOND)
ACCOUNT_ARN = f"arn:aws:iam::{two_sets.ACCOUNT}"
Rendered = list[dict[str, Any]]


def policy(*statements: dict[str, Any]) -> str:
    return json.dumps({"Version": "2012-10-17", "Statement": statements})


def change(kind: str, unknown: Mapping[str, Any] | None = None, **after: Any) -> dict[str, Any]:
    return {"address": f"{kind}.made", "mode": "managed", "type": kind, "change": {"actions": ["create"], "after": after, "after_unknown": unknown or {}}}


def statement_in(file: str, sid: str, own: Deployment) -> dict[str, Any]:
    """One statement of a policy template of infra/iam for a set."""
    values = {"PROJECT_NAME": own.project, "AWS_REGION": own.region}
    text = re.sub(r"\$\{(\w+)\}", lambda name: values.get(name[1], "none"), (ROOT / "infra/iam" / file).read_text(encoding="utf-8"))
    return next(statement for statement in json.loads(text)["Statement"] if statement.get("Sid") == sid)


def made_up(own: Deployment, policies: Mapping[str, Any]) -> dict[str, Any]:
    """The outputs of one set: a plan of every stack, a role in its boundary and the policies of the project user."""
    project, role = own.project, f"{own.project}_reader_{own.environment}"
    boundary = {"Statement": [{"Sid": "Limit", "Effect": "Allow", "Action": "ec2:*", "Resource": "arn:aws:ec2:*"}]}
    host = {"Statement": [statement_in("boundary/healthcare_hai_prediction_host_boundary_policy.json", "CreateProjectSnapshots", own)]}
    owner = {"Effect": "Allow", "Principal": {"AWS": f"{ACCOUNT_ARN}:user/{project}_{own.environment}"}}
    plans = {
        "infra": [
            change("aws_s3_bucket", bucket=own.bucket),
            change("aws_s3_bucket_policy", policy=policy({"Sid": "Own", **owner, "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::{own.bucket}/*"})),
            change("aws_kms_key", policy=policy({"Sid": "Own", **owner, "Action": "kms:Decrypt", "Resource": "*"})),
        ],
        "infra/iam": [
            change(
                "aws_iam_role",
                name=role,
                permissions_boundary=f"{ACCOUNT_ARN}:policy/{project}_{own.environment}_role_boundary",
                assume_role_policy=policy({**owner, "Action": "sts:AssumeRole"}),
            ),
            change("aws_iam_role_policy", role=role, policy=policy(statement_in("owner_policies/snapshots.json", "CreateTaggedSnapshots", own))),
            change("aws_sns_topic_policy", policy=policy({"Sid": "Own", **owner, "Action": "sns:Publish", "Resource": "*"})),
            change("aws_glue_catalog_database", name=f"{project}_gold_{own.environment}"),
        ],
        "infra/platform": [change("aws_cloudwatch_log_group", name=f"{project}_jobs_{own.environment}")],
        "infra/services": [change("aws_ecs_service", cluster=f"{project}_cluster_{own.environment}")],
        "infra/jobs": [change("aws_ecs_task_definition", family=f"{project}_job_{own.environment}")],
        "infra/alerts": [change("aws_sns_topic", name=f"{project}_alerts_{own.environment}")],
    }
    return {
        **{f"plan of {stack}": {"resource_changes": changes} for stack, changes in plans.items()},
        **{f"boundaries of {project}/{project}_{name}_boundary_policy.json": document for name, document in {"role": boundary, "host": host}.items()},
        **policies,
    }


@pytest.fixture(scope="module")
def two_rendered(tmp_path_factory: pytest.TempPathFactory) -> Rendered:
    found = []
    for own in SETS_OF_RUN:
        folder = tmp_path_factory.mktemp(own.project)
        write_settings(folder / ".env", own)
        places = ["--env-file", str(folder / ".env"), "--output-directory", str(folder / "policies"), "--data-key-arn", own.data_key]
        run_module(ROOT, terraform_eval.environment(), "infra.iam.scripts.render_policy", *places)
        files = sorted((folder / "policies").iterdir())
        found.append(made_up(own, {f"policies of {own.project}/{path.name}": json.loads(path.read_text(encoding="utf-8")) for path in files}))
    return found


def refusals(clean: Rendered, plant: Callable[[Rendered], None]) -> list[str]:
    """The problems that the planted mistake adds to those of the made-up sets, which lack most of what the reviewed lists name."""
    planted = copy.deepcopy(clean)
    plant(planted)
    return sorted(set(two_sets.problems_of(planted)) - problems_of_clean(json.dumps(clean)))


@functools.cache
def problems_of_clean(clean: str) -> frozenset[str]:
    return frozenset(two_sets.problems_of(json.loads(clean)))


def first_change(rendered: Mapping[str, Any], kind: str) -> dict[str, Any]:
    return next(change for _, change in two_sets.planned(rendered) if change["type"] == kind)["change"]


def change_statement(rendered: dict[str, Any], sid: str, edit: Callable[[dict[str, Any]], None]) -> dict[str, Any]:
    """Edit the statement of a policy or a boundary of the set by its Sid, and return it."""
    inline = first_change(rendered, "aws_iam_role_policy")["after"]
    document = json.loads(inline["policy"])
    documents = [document, *(document for name, document in rendered.items() if name.endswith("_policy.json"))]
    found = next(statement for document in documents for statement in document["Statement"] if statement.get("Sid") == sid)
    edit(found)
    inline["policy"] = json.dumps(document)
    return found


BOTH_SETS = pytest.mark.parametrize("index", [0, 1], ids=["first", "second"])


@BOTH_SETS
@pytest.mark.parametrize("stack", [stack.folder for stack in STACKS.values()])
@pytest.mark.parametrize(
    "left",
    [None, {"resource_changes": []}, {"resource_changes": [{**change("aws_iam_policy_document", json="{}"), "mode": "data"}]}],
    ids=["missing", "empty", "only_data_reads"],
)
def test_a_plan_that_is_not_there_is_refused(two_rendered: Rendered, index: int, stack: str, left: dict[str, Any] | None) -> None:
    def plant(sets: Rendered) -> None:
        del sets[index][f"plan of {stack}"]
        if left is not None:
            sets[index][f"plan of {stack}"] = left

    found = refusals(two_rendered, plant)
    wanted = f"the plan of {stack} for {SETS_OF_RUN[index].project} "
    check(any(wanted in problem for problem in found), f"the run says {found}")


@pytest.fixture(scope="module")
def whole_sets(two_rendered: Rendered) -> Rendered:
    """The made-up sets with one resource for every block of the Terraform sources."""
    found = copy.deepcopy(two_rendered)
    for own, rendered in zip(SETS_OF_RUN, found, strict=True):
        limit = f"{ACCOUNT_ARN}:policy/{own.project}_{own.environment}_role_boundary"
        for stack in STACKS.values():
            for address in sorted(stack_resources(ROOT / stack.folder)):
                kind, name = address.split(".")
                made = change(kind, name=f"{own.project}_{name}_{own.environment}", permissions_boundary=limit)
                rendered[f"plan of {stack.folder}"]["resource_changes"].append({**made, "address": address})
    return found


@BOTH_SETS
@pytest.mark.parametrize(
    ("stack", "address"),
    [
        ("infra", "aws_s3_bucket_policy.tls"),
        ("infra/platform", "aws_ecr_repository.image"),
        ("infra/iam", "aws_iam_role_policy.snapshots"),
        ("infra/services", "aws_ecs_service.service"),
    ],
)
def test_a_resource_of_the_sources_that_no_plan_makes_is_refused(whole_sets: Rendered, index: int, stack: str, address: str) -> None:
    check(address in stack_resources(ROOT / stack), f"{stack} has no {address}")

    def plant(sets: Rendered) -> None:
        changes = sets[index][f"plan of {stack}"]["resource_changes"]
        changes[:] = [item for item in changes if item["address"] != address]

    found = refusals(whole_sets, plant)
    check(any(address in problem and SETS_OF_RUN[index].project in problem for problem in found), f"the run says {found}")


def test_an_item_of_a_repeated_resource_that_leaves_both_sets_is_refused(two_rendered: Rendered) -> None:
    """One image repository less in both sets: the block still makes others and no set differs from the other."""
    stack = "infra/platform"

    def repositories(own: Deployment, number: int) -> dict[str, Any]:
        made = [change("aws_ecr_repository", name=f"{own.project}_{item}_{own.environment}") for item in range(number)]
        return {"resource_changes": [{**one, "address": f'aws_ecr_repository.image["{item}"]'} for item, one in enumerate(made)]}

    def said(number: int) -> list[str]:
        whole = [{**rendered, f"plan of {stack}": repositories(own, number)} for own, rendered in zip(SETS_OF_RUN, two_rendered, strict=True)]
        return [problem for problem in two_sets.problems_of(whole) if f"plan of {stack}" in problem and "correct RESOURCES" in problem]

    reviewed = two_sets.RESOURCES[stack]
    check(said(reviewed) == [], f"the reviewed number is refused: {said(reviewed)}")
    check(len(said(reviewed - 1)) == len(said(reviewed + 1)) == 2, f"another number passes: {said(reviewed - 1)} {said(reviewed + 1)}")


def test_an_entry_whose_block_left_the_sources_is_refused(two_rendered: Rendered, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(two_sets.NOT_PLANNED, "aws_s3_bucket_logging.gone", "Its switch is off.")
    found = two_sets.problems_of(two_rendered)
    check(any("no stack holds this any more" in problem and "aws_s3_bucket_logging.gone" in problem for problem in found), f"the run says {found}")


@BOTH_SETS
@pytest.mark.parametrize("left", ["missing", "empty"])
@pytest.mark.parametrize("service", ["athena", "s3", "ec2"])
def test_a_policy_that_was_not_rendered_is_refused(two_rendered: Rendered, index: int, service: str, left: str) -> None:
    project = SETS_OF_RUN[index].project
    name = f"policies of {project}/{project}_{service}_policy.json"

    def plant(sets: Rendered) -> None:
        del sets[index][name]
        if left == "empty":
            sets[index][name] = {"Version": "2012-10-17", "Statement": []}

    found = refusals(two_rendered, plant)
    check(any(name in problem for problem in found), f"the run says {found}")


@BOTH_SETS
def test_a_boundary_that_was_not_rendered_is_refused(two_rendered: Rendered, index: int) -> None:
    project = SETS_OF_RUN[index].project
    name = f"boundaries of {project}/{project}_host_boundary_policy.json"
    found = refusals(two_rendered, lambda sets: sets[index].pop(name))
    check(any(name in problem for problem in found), f"the run says {found}")


@BOTH_SETS
def test_a_resource_that_only_one_set_makes_is_refused(whole_sets: Rendered, index: int) -> None:
    own = SETS_OF_RUN[index]
    one = {**change("aws_ecr_repository", name=f"{own.project}_airflow_{own.environment}"), "address": 'aws_ecr_repository.image["airflow"]'}
    found = refusals(whole_sets, lambda sets: sets[index]["plan of infra/platform"]["resource_changes"].append(one))
    check(any('aws_ecr_repository.image["airflow"]' in problem for problem in found), f"the run says {found}")


@BOTH_SETS
def test_a_resource_type_that_no_table_names_is_refused(two_rendered: Rendered, index: int) -> None:
    found = refusals(two_rendered, lambda sets: sets[index]["plan of infra/platform"]["resource_changes"].append(change("aws_lambda_function", name="one")))
    check(any("the resource type aws_lambda_function is in no table" in problem for problem in found), f"the run says {found}")


@BOTH_SETS
@pytest.mark.parametrize("left", ["missing", "null", "unknown"])
def test_a_name_that_the_plan_does_not_give_is_refused(two_rendered: Rendered, index: int, left: str) -> None:
    def plant(sets: Rendered) -> None:
        planned = first_change(sets[index], "aws_cloudwatch_log_group")
        if left == "null":
            planned["after"]["name"] = None
        elif left == "missing":
            del planned["after"]["name"]
        else:
            planned["after_unknown"]["name"] = True

    found = refusals(two_rendered, plant)
    check(any("gives aws_cloudwatch_log_group.made no name" in problem for problem in found), f"the run says {found}")


RESOURCE_POLICIES = {
    "aws_s3_bucket_policy": ("policy", "s3:GetObject"),
    "aws_kms_key": ("policy", "kms:Decrypt"),
    "aws_sns_topic_policy": ("policy", "sns:Publish"),
    "aws_iam_role": ("assume_role_policy", "sts:AssumeRole"),
}
WIDE_PRINCIPALS: dict[str, Callable[[Deployment], Any]] = {
    "a_role_of_the_other_set": lambda other: {"AWS": [f"{ACCOUNT_ARN}:role/{other.project}_reader_{other.environment}"]},
    "a_session_of_the_other_set": lambda other: {"AWS": f"arn:aws:sts::{two_sets.ACCOUNT}:assumed-role/{other.project}_reader_{other.environment}/session"},
    "the_user_of_the_other_set": lambda other: {"AWS": f"{ACCOUNT_ARN}:user/{other.project}_{other.environment}"},
    "everyone": lambda _: "*",
    "everyone_in_aws": lambda _: {"AWS": "*"},
    "a_service_for_everyone": lambda _: {"Service": "events.amazonaws.com"},
}


@BOTH_SETS
@pytest.mark.parametrize("who", WIDE_PRINCIPALS)
@pytest.mark.parametrize("kind", RESOURCE_POLICIES)
def test_a_resource_that_lets_the_other_set_in_is_refused(two_rendered: Rendered, index: int, kind: str, who: str) -> None:
    attribute, action = RESOURCE_POLICIES[kind]
    principal = WIDE_PRINCIPALS[who](SETS_OF_RUN[1 - index])
    wide = {"Sid": "Wide", "Effect": "Allow", "Principal": principal, "Action": action, **({} if kind == "aws_iam_role" else {"Resource": "*"})}

    def plant(sets: Rendered) -> None:
        first_change(sets[index], kind)["after"][attribute] = policy(wide)

    found = refusals(two_rendered, plant)
    check(any(f"{kind}.made" in problem and "(statement Wide)" in problem for problem in found), f"the run says {found}")


@pytest.mark.parametrize(
    ("principal", "refused"),
    [("*", False), ({"AWS": f"{ACCOUNT_ARN}:user/someone_else"}, True), (None, True)],
    ids=["for_everyone", "for_someone_else", "with_NotPrincipal"],
)
def test_a_deny_counts_only_when_it_concerns_the_caller(two_rendered: Rendered, principal: Any, refused: bool) -> None:
    wide = {"Sid": "Wide", "Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": "*"}
    deny = {"Sid": "Deny", "Effect": "Deny", **({"NotPrincipal": "*"} if principal is None else {"Principal": principal}), "Action": "s3:*", "Resource": "*"}

    def plant(sets: Rendered) -> None:
        first_change(sets[0], "aws_s3_bucket_policy")["after"]["policy"] = policy(wide, deny)

    found = refusals(two_rendered, plant)
    check(any("(statement Wide)" in problem for problem in found) == refused, f"the run says {found}")


@BOTH_SETS
@pytest.mark.parametrize(
    ("condition", "refused"),
    [
        ({"ArnLike": {"aws:SourceArn": f"arn:aws:logs:{two_sets.HERE}:log-group:*_jobs_dev"}}, True),
        ({"ArnLike": {"aws:SourceArn": f"arn:aws:logs:{two_sets.HERE}:log-group:OWN_*_dev"}}, False),
        ({"StringEquals": {"aws:SourceAccount": two_sets.ACCOUNT}}, True),
    ],
    ids=["both_sets", "own_set", "account"],
)
def test_a_service_is_let_in_only_for_its_own_set(two_rendered: Rendered, index: int, condition: dict[str, Any], refused: bool) -> None:
    condition = json.loads(json.dumps(condition).replace("OWN", SETS_OF_RUN[index].project))
    wide = {"Sid": "Service", "Effect": "Allow", "Principal": {"Service": "logs.amazonaws.com"}, "Action": "kms:Encrypt", "Resource": "*"}

    def plant(sets: Rendered) -> None:
        first_change(sets[index], "aws_kms_key")["after"]["policy"] = policy({**wide, "Condition": condition})

    found = refusals(two_rendered, plant)
    check(any("(statement Service)" in problem for problem in found) == refused, f"the run says {found}")


@BOTH_SETS
@pytest.mark.parametrize("kind", [*RESOURCE_POLICIES, "aws_iam_role_policy"])
def test_a_policy_that_cannot_be_read_is_refused(two_rendered: Rendered, index: int, kind: str) -> None:
    attribute, _ = RESOURCE_POLICIES.get(kind, ("policy", ""))
    found = refusals(two_rendered, lambda sets: first_change(sets[index], kind)["after_unknown"].update({attribute: True}))
    check(any(f"gives {kind}.made no {attribute}" in problem for problem in found), f"the run says {found}")


def test_a_policy_of_a_type_that_no_table_names_is_refused(two_rendered: Rendered) -> None:
    def plant(sets: Rendered) -> None:
        first_change(sets[1], "aws_cloudwatch_log_group")["after"]["access"] = policy({"Effect": "Allow", "Principal": "*", "Action": "logs:*"})

    found = refusals(two_rendered, plant)
    check(any("aws_cloudwatch_log_group.made holds a policy in access" in problem for problem in found), f"the run says {found}")


@BOTH_SETS
@pytest.mark.parametrize(
    ("action", "place"),
    [
        ("glue:GetTable", f"glue:{two_sets.HERE}:table/*_gold_dev/dim_*"),
        ("glue:GetDatabase", f"glue:{two_sets.HERE}:database/*_gold_???"),
        ("iam:GetRole", f"iam::{two_sets.ACCOUNT}:role/*_reader_dev"),
        ("logs:GetLogEvents", f"logs:{two_sets.HERE}:log-group:*_jobs_dev:log-stream:app/*"),
        ("s3:GetObject", "s3:::*-example/raw/*"),
        ("sns:Publish", f"sns:{two_sets.HERE}:*alerts*"),
        # The part that names the resource is the other set's, and a part behind it holds the name of this set.
        ("s3:GetObject", "s3:::OTHER_START-*/OWN/*"),
        ("glue:GetTable", f"glue:{two_sets.HERE}:table/OTHER_START_*/OWN_*"),
        ("logs:GetLogEvents", f"logs:{two_sets.HERE}:log-group:OTHER_START_*:log-stream:OWN/*"),
        ("iam:GetRole", f"iam::{two_sets.ACCOUNT}:role/OTHER_START_*_OWN*"),
        ("ssm:GetParameter", f"ssm:{two_sets.HERE}:parameter/OTHER_START*/OWN"),
    ],
)
def test_a_pattern_that_can_name_a_resource_of_the_other_set_is_refused(two_rendered: Rendered, index: int, action: str, place: str) -> None:
    project, other = SETS_OF_RUN[index].project, SETS_OF_RUN[1 - index].project
    resource = f"arn:aws:{place}".replace("OTHER_START", other.partition("_")[0]).replace("OWN", project)
    wide = {"Sid": "Wide", "Effect": "Allow", "Action": action, "Resource": resource}
    boundary = f"boundaries of {project}/{project}_role_boundary_policy.json"
    found = refusals(two_rendered, lambda sets: sets[index][boundary]["Statement"].append(wide))
    check(any(action in problem and "(statement Wide)" in problem for problem in found), f"the run says {found}")


CREATE_STATEMENTS = (
    "CreateAndTag",
    "CreateProjectSnapshots",
    "CreateTaggedMirrorDatabases",
    "CreateTaggedSnapshotSchedule",
    "CreateTaggedSnapshots",
    "CreateTaggedWorkgroups",
)


OWN_TAG = "aws:RequestTag/Project"
CONDITION_CHANGES: dict[str, Callable[[Deployment], dict[str, Any]]] = {
    "another_tag": lambda _: {"StringEquals": {OWN_TAG: "someone_else"}},
    "both_tags": lambda own: {"StringEquals": {OWN_TAG: [own.project, "someone_else"]}},
    "a_pattern_operator": lambda own: {"StringLike": {OWN_TAG: own.project}},
    "a_wide_pattern": lambda _: {"StringLike": {OWN_TAG: "*"}},
    "only_if_it_is_sent": lambda own: {"StringEqualsIfExists": {OWN_TAG: own.project}},
    "another_key": lambda own: {"StringEquals": {"aws:RequestTag/Owner": own.project}},
}


@BOTH_SETS
@pytest.mark.parametrize("sid", CREATE_STATEMENTS)
@pytest.mark.parametrize("left", ["no_condition", "any_tag", "another_kind", "another_statement", *CONDITION_CHANGES])
def test_a_create_exception_holds_only_for_what_was_reviewed(two_rendered: Rendered, index: int, sid: str, left: str) -> None:
    """An exception ends when the statement loses its tag condition, when another kind of identity holds it and when another statement holds it."""

    def edit(statement: dict[str, Any]) -> None:
        if left in CONDITION_CHANGES:
            statement["Condition"] = CONDITION_CHANGES[left](SETS_OF_RUN[index])
        elif left == "no_condition":
            del statement["Condition"]
        elif left == "any_tag":
            statement["Condition"]["StringEquals"].pop("aws:RequestTag/Project")
            statement["Condition"].setdefault("Null", {})["aws:RequestTag/Project"] = "false"
        elif left == "another_statement":
            statement["Sid"] = f"{sid}2"

    def plant(sets: Rendered) -> None:
        statement = change_statement(sets[index], sid, edit)
        if left == "another_kind":
            wide = change("aws_iam_policy", name=f"{SETS_OF_RUN[index].project}_wide_dev", policy=policy(statement))
            sets[index]["plan of infra/iam"]["resource_changes"].append(wide)

    # A Deny of the same policy refuses a schedule with another tag, so the reviewed request is gone.
    denied = sid == "CreateTaggedSnapshotSchedule" and left in ("another_tag", "a_wide_pattern")
    wanted = f"nothing of {SETS_OF_RUN[index].project} reaches this any more" if denied else "a resource of the other set"
    found = refusals(two_rendered, plant)
    check(any(sid in problem and wanted in problem for problem in found), f"the run says {found}")


GITHUB = "token.actions.githubusercontent.com"
SUBJECT = f"{STAND_IN_GITHUB_SUBJECT}:environment:image-push"
AUDIENCE = {f"{GITHUB}:aud": "sts.amazonaws.com"}
WORKFLOW = {"StringLike": {f"{GITHUB}:job_workflow_ref": [f"{REPOSITORY}/.github/workflows/image_checks.yml@refs/heads/*"]}}


def of(environment: str) -> dict[str, Any]:
    return {"StringEquals": {**AUDIENCE, f"{GITHUB}:sub": [f"{STAND_IN_GITHUB_SUBJECT}:environment:{environment}"]}}


@BOTH_SETS
@pytest.mark.parametrize(
    ("role", "condition", "refused"),
    [
        ("image_push", of("image-push"), False),
        ("deploy", of("model-api-deploy"), False),
        ("code_staging", of("code-staging"), False),
        ("ci_image", of("ci-image-checks") | WORKFLOW, False),
        ("deploy", of("code-staging"), True),
        ("ci_image", of("ci-image-checks"), True),
        ("ci_image", of("ci-image-checks") | {"StringLike": {f"{GITHUB}:job_workflow_ref": [f"{REPOSITORY}/.github/workflows/*"]}}, True),
        ("image_push", of("image-push") | {"StringLike": {f"{GITHUB}:ref": "refs/heads/main"}}, True),
        ("terraform_plan", of("image-push"), True),
        ("image_push", {"StringEquals": {**AUDIENCE, f"{GITHUB}:sub": "repo:*"}}, True),
        ("image_push", {"StringEquals": AUDIENCE, "StringLike": {f"{GITHUB}:sub": "repo:*"}}, True),
        ("image_push", {"StringEquals": AUDIENCE, "StringLike": {f"{GITHUB}:sub": SUBJECT}}, True),
        ("image_push", {"StringEquals": {**AUDIENCE, f"{GITHUB}:sub": [SUBJECT, "repo:someone/else:environment:image-push"]}}, True),
        ("image_push", {"StringEquals": {**AUDIENCE, f"{GITHUB}:sub": f"{STAND_IN_GITHUB_SUBJECT}:pull_request"}}, True),
        ("image_push", {"StringEquals": {f"{GITHUB}:sub": SUBJECT}}, True),
        ("image_push", {"StringEquals": AUDIENCE}, True),
        ("image_push", None, True),
    ],
    ids=[
        "image_push",
        "deploy",
        "code_staging",
        "ci_image",
        "the_environment_of_another_role",
        "no_workflow",
        "any_workflow",
        "a_condition_nobody_reviewed",
        "a_role_nobody_reviewed",
        "any_text",
        "any_repository",
        "a_pattern",
        "a_second_repository",
        "another_event",
        "no_audience",
        "no_subject",
        "no_condition",
    ],
)
def test_a_github_role_trusts_only_what_was_reviewed_for_it(
    two_rendered: Rendered, index: int, role: str, condition: dict[str, Any] | None, refused: bool
) -> None:
    trust = {"Effect": "Allow", "Principal": {"Federated": two_sets.PROVIDER}, "Action": "sts:AssumeRoleWithWebIdentity"}

    def plant(sets: Rendered) -> None:
        planned = next(item for _, item in two_sets.planned(sets[index]) if item["type"] == "aws_iam_role")
        planned["address"] = f'aws_iam_role.github["{role}"]'
        planned["change"]["after"]["assume_role_policy"] = policy({**trust, **({"Condition": condition} if condition else {})})

    found = refusals(two_rendered, plant)
    check(any("AssumeRoleWithWebIdentity" in problem and "a resource of the other set" in problem for problem in found) == refused, f"the run says {found}")


SOURCE = {"StringEquals": {"aws:SourceAccount": two_sets.ACCOUNT}}
SERVICE_STATEMENTS: dict[str, tuple[str, dict[str, Any], dict[str, Any]]] = {
    "the_key_for_the_budgets": (
        "aws_kms_key",
        {"Sid": "BudgetsUsesTheKeyForBudgetAlerts", "Principal": {"Service": "budgets.amazonaws.com"}, "Action": "kms:Decrypt", "Resource": "*"},
        {**SOURCE, "ArnLike": {"aws:SourceArn": f"arn:aws:budgets::{two_sets.ACCOUNT}:*"}},
    ),
    "the_topic_for_the_budgets": (
        "aws_sns_topic_policy",
        {"Sid": "BudgetAlerts", "Principal": {"Service": "budgets.amazonaws.com"}, "Action": "SNS:Publish", "Resource": "*"},
        {**SOURCE, "ArnLike": {"aws:SourceArn": f"arn:aws:budgets::{two_sets.ACCOUNT}:*"}},
    ),
    "the_key_for_auto_scaling": (
        "aws_kms_key",
        {"Sid": "AutoScalingGrantsForHostVolumes", "Principal": {"AWS": two_sets.SCALING_ROLE}, "Action": "kms:CreateGrant", "Resource": "*"},
        {"Bool": {"kms:GrantIsForAWSResource": "true"}},
    ),
    "the_role_of_a_task": (
        "aws_iam_role",
        {"Principal": {"Service": "ecs-tasks.amazonaws.com"}, "Action": "sts:AssumeRole"},
        {**SOURCE, "ArnLike": {"aws:SourceArn": f"arn:aws:ecs:{two_sets.HERE}:*"}},
    ),
}


@BOTH_SETS
@pytest.mark.parametrize("dropped", [None, 0, -1], ids=["as_reviewed", "without_the_first", "without_the_last"])
@pytest.mark.parametrize("name", SERVICE_STATEMENTS)
def test_a_service_exception_holds_only_with_its_reviewed_condition(two_rendered: Rendered, index: int, name: str, dropped: int | None) -> None:
    kind, statement, condition = SERVICE_STATEMENTS[name]
    left = dict(condition)
    if dropped is not None:
        del left[list(condition)[dropped]]

    def plant(sets: Rendered) -> None:
        planted = {"Effect": "Allow", **statement, **({"Condition": left} if left else {})}
        first_change(sets[index], kind)["after"][RESOURCE_POLICIES[kind][0]] = policy(planted)

    found = refusals(two_rendered, plant)
    check(any("a resource of the other set" in problem for problem in found) == (dropped is not None), f"the run says {found}")


def test_every_create_exception_has_a_planted_mistake() -> None:
    tagged = {key.sid for key, entry in two_sets.REACHED.items() if OWN_TAG in str(entry.needs)}
    check(tagged == set(CREATE_STATEMENTS), f"the reviewed create exceptions are {sorted(tagged)}")
    # A call on the one catalog, a channel of the caller and a grant for a disk make no resource that could carry a tag.
    untagged = {
        " ".join(key)
        for key, entry in two_sets.REACHED.items()
        if re.search(":(Create|Allocate|Run|Register)", key.action) and OWN_TAG not in str(entry.needs) and key.place != "catalog"
    }
    wanted = {
        f"{holder} {sid} ssmmessages:Create{kind}Channel "
        for holder, sid in (("boundary", "RegionalCallsWithoutResource"), ("role", "SessionManagerChannels"))
        for kind in ("Control", "Data")
    }
    wanted.add(f"aws_kms_key AutoScalingGrantsForHostVolumes kms:CreateGrant {two_sets.SCALING_ROLE}")
    check(untagged == wanted, f"these create exceptions need no tag: {sorted(untagged)}")
