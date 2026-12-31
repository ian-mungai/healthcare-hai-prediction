"""E2E of two rules over the plans of the real IAM stack: a change to the bronze writer's managed policies updates them in place and never replaces one, and the
move of the Airflow launch role's lineage statements out of its inline policies never takes those policies over their quota.

    .venv/bin/python -m scripts.infrastructure.run_iam_upgrade_plan_e2e --output-directory <new folder> [--plugin-dir <providers folder>]

An IAM managed policy has no in-place change of its description: in the installed AWS provider the description is ForceNew, so a plan that changes it destroys
the policy and creates another under a new ARN, and the role loses its grants until the attachment catches up. An empty-state plan cannot show that, and a
mock provider does not run the provider's own diff. So this plans the real IAM stack with the real AWS provider and no AWS call (fake keys, every check
skipped, a targeted plan, no refresh) against ``tests/fixtures/bronze_writer_policies_applied_state.json``, a synthetic state of the seven managed bronze
policies as they were applied (their descriptions and documents, with synthetic names, account and ARNs and the current provider tags). The plan must:

1. update ``run_record_writes`` in place (its document gained the mirror attempt keys), update the three source read policies in place (their documents list
   the collections of the bronze table map, which now holds the tables that silver reads), update ``pseudonym_key`` in place (its document gained the
   create-once statements of the key version) and leave the two other policies untouched, with no other policy in the plan;
2. destroy, create or replace nothing, and name no ``replace_paths`` anywhere.

A second plan targets the Glue mirror grants: the bronze writer's two inline policies (the bronze and the bronze_dictionary database) and the grants of the
silver_dictionary and gold_dictionary databases are created, the three applied layer grants are untouched and no other inline policy is planned.

The planted change must show as a replacement: the check that nothing is destroyed, created or replaced fails on it.

It then plants a changed description and the plan must show the replacement, which proves that the check can see it.

The lineage move is planned against a synthetic state of the launch role as it was applied before the move (the lineage statements inline, no source_objects
family), rendered by the stack itself at a 53-character data bucket name, with a loopback stand-in that answers the provider's IAM reads with that state. Those
plans refresh, as the owner's apply does: a plan with ``-refresh=false`` keeps the dependencies the state already has and so orders nothing. The inline policies
of one role share a quota of 10,240 characters, and the policy that leaves does not fit beside the policy as it grows. So the checks read the graph of the saved
plan (``terraform graph -plan``), take every order of the inline policy changes that its edges allow and add up the characters after each step. The first,
targeted apply of the owner's order must create the managed policy and its attachment and leave every inline policy alone. The same plan without the jobs
policy's ``depends_on`` must allow an order over the quota, which proves that the check can see it.

Nothing is applied and no credential is read.
Refresh the fixture only from a plan of the revision that was applied (``terraform show -json`` of a targeted plan of the policies, with synthetic ARNs).
"""

from __future__ import annotations

import argparse
import contextlib
import itertools
import json
import os
import re
import shutil
import sys
import tempfile
import threading
from collections.abc import Iterator, Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote
from xml.sax.saxutils import escape

from scripts.process import run_command

ROOT = Path(__file__).resolve().parents[2]
STACK = ROOT / "infra" / "iam"
FIXTURE = ROOT / "tests" / "fixtures" / "bronze_writer_policies_applied_state.json"
PROVIDER_FOLDERS = (STACK / ".terraform" / "providers", ROOT / "infra" / ".terraform" / "providers")
TIMEOUT_SECONDS = 900.0
TARGET = "aws_iam_policy.bronze_writer"
GRANT_TARGET = "aws_iam_role_policy.athena_mirror_writer"
GRANT_ADDRESS = 'aws_iam_role_policy.athena_mirror_writer["{layer}"]'
CHANGED = tuple(
    f'aws_iam_policy.bronze_writer["{name}"]' for name in ("pseudonym_key", "run_record_writes", "source_lists", "source_objects_raw", "source_objects_root")
)
UNTOUCHED = tuple(f'aws_iam_policy.bronze_writer["{name}"]' for name in ("owner_notice", "run_records_read"))
GRANTS = {
    **{GRANT_ADDRESS.format(layer=layer): ["create"] for layer in ("bronze", "bronze_dictionary", "silver_dictionary", "gold_dictionary")},
    **{GRANT_ADDRESS.format(layer=layer): ["no-op"] for layer in ("silver", "gold", "features")},
}
REPLACEMENT_CHECK = "nothing is destroyed, created or replaced"
OFFLINE_PROVIDER = """provider "aws" {
  profile                     = null
  allowed_account_ids         = null
  region                      = "us-west-2"
  access_key                  = "synthetic"
  secret_key                  = "synthetic"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  skip_region_validation      = true
}
"""
VARIABLES = {
    "aws_profile": "example_project_dev",
    "environment": "dev",
    "admin_profile": "example_admin",
    "aws_region": "us-west-2",
    "expected_account_id": "111111111111",
    "data_bucket_name": "example-data-bucket",
    "project_name": "example_project",
    "github_oidc_subject_prefix": "repo:example-owner@111/example-repository@222",
    "owner_ip_cidrs": [],
    "source_raw_root_enabled": True,
    "bronze_writer_prepared": True,
    "alerts_topic_arn": "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev",
    "bronze_qualification_collection": "cms/hospitals",
    "athena_mirror_prepared": True,
    "athena_owner_user": "example_owner",
    "job_writer_layers_prepared": True,
    "bronze_live_locations": {
        "bronze": "s3://example-data-bucket/lakehouse/bronze/",
        "bronze_dictionary": "s3://example-data-bucket/lakehouse/bronze_dictionary/",
    },
}
DESCRIPTION_LINE = "description = each.value.description"
PLANTED_LINE = 'description = "${each.value.description} planted"'
INLINE_QUOTA = 10240
GUARD_BUCKET = "healthcare-hai-prediction-data-" + "x" * 22
INLINE_TYPE = "aws_iam_role_policy"
JOBS_POLICY = "aws_iam_role_policy.airflow_launch_jobs[0]"
OLD_INLINE = "aws_iam_role_policy.airflow_launch_lineage[0]"
MANAGED = "aws_iam_policy.airflow_launch_lineage_read"
LINEAGE_STATEMENT = "ReadLayerRunLineageRecords"  # the one statement of the managed policy that was inline before the move
ATTACHMENT = "aws_iam_role_policy_attachment.airflow_launch_lineage_read"
LAUNCH_INLINE = tuple(
    f"aws_iam_role_policy.airflow_launch_{name}" for name in ("jobs", "records", "code_runs", "requests", "bronze_record", "research_records", "drift_records")
)
JOBS_DEPENDENCY = "  depends_on = [aws_iam_role_policy.airflow_launch_lineage]\n"


def terraform(arguments: list[str], cwd: Path) -> tuple[int, str]:
    """Run terraform in ``cwd`` with no AWS profile or credential of the caller, and return its exit code and combined text."""
    kept = {name: os.environ[name] for name in ("PATH", "HOME", "TMPDIR", "TF_PLUGIN_CACHE_DIR") if name in os.environ}
    environment = {**kept, "TF_IN_AUTOMATION": "1", "TF_INPUT": "0", "AWS_CONFIG_FILE": "/dev/null", "AWS_SHARED_CREDENTIALS_FILE": "/dev/null"}
    result = run_command("terraform", arguments, cwd=cwd, env=environment, timeout=TIMEOUT_SECONDS)
    return result.returncode, result.stdout + result.stderr


def prepare(work: Path, plugin_directory: Path | None, planted: bool, without_dependency: bool = False) -> Path:
    """The IAM stack with the offline provider and inputs, beside the config folders and the key role table it reads, initialized. ``planted`` changes the
    policy description and ``without_dependency`` takes out the line that makes the launch role's jobs policy wait for the old lineage policy's deletion."""
    stack = work / "infra" / "iam"
    shutil.copytree(STACK, stack, ignore=shutil.ignore_patterns(".terraform", "backend.tf", "tests", "*.tfstate*", "*.tfplan", "ci.tfvars.json"))
    for folder in ("config", "data_contracts"):
        (work / folder).symlink_to(ROOT / folder, target_is_directory=True)
    (work / "infra" / "kms_key_roles.json").symlink_to(ROOT / "infra" / "kms_key_roles.json")
    (stack / "provider_override.tf").write_text(OFFLINE_PROVIDER, encoding="utf-8")
    (stack / "inputs.auto.tfvars.json").write_text(json.dumps(VARIABLES, indent=2) + "\n", encoding="utf-8")
    if planted:
        source = (stack / "bronze_writer.tf").read_text(encoding="utf-8")
        if DESCRIPTION_LINE not in source:
            raise RuntimeError("the planted defect cannot find the policy description line in bronze_writer.tf")
        (stack / "bronze_writer.tf").write_text(source.replace(DESCRIPTION_LINE, PLANTED_LINE), encoding="utf-8")
    if without_dependency:
        source = (stack / "airflow_launch.tf").read_text(encoding="utf-8")
        if JOBS_DEPENDENCY not in source:
            raise RuntimeError("the planted defect cannot find the dependency of the jobs policy in airflow_launch.tf")
        (stack / "airflow_launch.tf").write_text(source.replace(JOBS_DEPENDENCY, ""), encoding="utf-8")
    arguments = ["init", "-backend=false", "-input=false", "-no-color"]
    if plugin_directory is not None:
        arguments.append(f"-plugin-dir={plugin_directory}")
    code, text = terraform(arguments, stack)
    if code != 0:
        raise RuntimeError(f"terraform init failed:\n{text[-1500:]}")
    return stack


def plan(stack: Path, target: str) -> list[dict[str, Any]]:
    """The resource changes of a plan of target against the applied-state fixture."""
    code, text = terraform(["plan", "-refresh=false", "-input=false", "-no-color", f"-state={FIXTURE}", f"-target={target}", "-out=plan.bin"], stack)
    if code != 0:
        raise RuntimeError(f"terraform plan failed:\n{text[-1500:]}")
    code, shown = terraform(["show", "-json", "plan.bin"], stack)
    if code != 0:
        raise RuntimeError(f"terraform show failed:\n{shown[-1500:]}")
    changes: list[dict[str, Any]] = json.loads(shown)["resource_changes"]
    return changes


def grant_verdict(changes: list[dict[str, Any]]) -> Mapping[str, bool]:
    """The Glue grants: the bronze writer's two are created (the bronze database and the bronze_dictionary database), the silver and gold dictionary grants are
    created and the three applied ones are untouched. The roles that the target pulls in are not under test."""
    actions = {change["address"]: change["change"]["actions"] for change in changes if change["type"] == "aws_iam_role_policy"}
    applied = [GRANT_ADDRESS.format(layer=layer) for layer in ("silver", "gold", "features")]
    return {
        "the bronze writer's Glue grant is created": actions.get(GRANT_ADDRESS.format(layer="bronze")) == ["create"],
        "the bronze writer's dictionary Glue grant is created": actions.get(GRANT_ADDRESS.format(layer="bronze_dictionary")) == ["create"],
        "the silver and gold dictionary Glue grants are created": all(
            actions.get(GRANT_ADDRESS.format(layer=layer)) == ["create"] for layer in ("silver_dictionary", "gold_dictionary")
        ),
        "the three applied Glue grants are untouched": all(actions.get(address) == ["no-op"] for address in applied),
        "no other inline policy is planned": actions == GRANTS,
    }


def verdict(changes: list[dict[str, Any]]) -> Mapping[str, bool]:
    """The two rules over the planned changes."""
    actions = {change["address"]: change["change"]["actions"] for change in changes}
    return {
        "the five changed policies are updated in place": all(actions.get(address) == ["update"] for address in CHANGED),
        "the two other policies are untouched": all(actions.get(address) == ["no-op"] for address in UNTOUCHED),
        "no other policy is planned": set(actions) == {*CHANGED, *UNTOUCHED},
        "nothing is destroyed, created or replaced": not any(action in ("delete", "create") for value in actions.values() for action in value),
        "no resource names a replace path": not any(change["change"].get("replace_paths") for change in changes),
    }


def launch_plan(stack: Path, families: list[str], targets: tuple[str, ...], state: Path | None) -> list[dict[str, Any]]:
    """The resource changes of a plan of the launch role for ``families``: against no state, or refreshed against ``state`` through the stand-in. The saved plan
    stays as plan.bin, and the state is the folder's own, because ``terraform graph -plan`` reads no other."""
    variables = {
        **VARIABLES,
        # A synthetic name as long as the real one, so the inline policies measure the characters of the real stack.
        "project_name": "example_project_long_name",
        "aws_profile": "example_project_long_name_dev",
        "data_bucket_name": GUARD_BUCKET,
        "airflow_launch_prepared": True,
        "airflow_launch_families": families,
    }
    (stack / "inputs.auto.tfvars.json").write_text(json.dumps(variables, indent=2) + "\n", encoding="utf-8")
    own = stack / "terraform.tfstate"
    own.unlink(missing_ok=True)
    refresh = ["-refresh=false"]
    if state is not None:
        shutil.copyfile(state, own)
        refresh = []
    code, text = terraform(["plan", *refresh, "-input=false", "-no-color", *(f"-target={target}" for target in targets), "-out=plan.bin"], stack)
    if code != 0:
        raise RuntimeError(f"terraform plan failed:\n{text[-1500:]}")
    code, shown = terraform(["show", "-json", "plan.bin"], stack)
    if code != 0:
        raise RuntimeError(f"terraform show failed:\n{shown[-1500:]}")
    changes: list[dict[str, Any]] = json.loads(shown).get("resource_changes", [])
    return changes


def iam_answer(state: Mapping[str, Any], asked: Mapping[str, str]) -> tuple[int, str]:
    """The IAM answer to one read of the launch role or of one of its inline policies, from the synthetic state. Every other call is refused."""
    action = asked.get("Action", "")
    role = next(resource for resource in state["resources"] if resource["type"] == "aws_iam_role")["instances"][0]["attributes"]
    policies = {
        resource["instances"][0]["attributes"]["name"]: resource["instances"][0]["attributes"]["policy"]
        for resource in state["resources"]
        if resource["type"] == INLINE_TYPE
    }
    if asked.get("RoleName") != role["name"]:
        body = ""
    elif action == "GetRole":
        tags = "".join(f"<member><Key>{escape(key)}</Key><Value>{escape(value)}</Value></member>" for key, value in role["tags_all"].items())
        body = (
            f"<Role><Path>/</Path><RoleName>{role['name']}</RoleName><RoleId>{role['unique_id']}</RoleId><Arn>{role['arn']}</Arn>"
            f"<CreateDate>{role['create_date']}</CreateDate><AssumeRolePolicyDocument>{quote(role['assume_role_policy'], safe='')}</AssumeRolePolicyDocument>"
            f"<Description>{escape(role['description'])}</Description><MaxSessionDuration>{role['max_session_duration']}</MaxSessionDuration>"
            f"<PermissionsBoundary><PermissionsBoundaryType>Policy</PermissionsBoundaryType>"
            f"<PermissionsBoundaryArn>{role['permissions_boundary']}</PermissionsBoundaryArn></PermissionsBoundary><Tags>{tags}</Tags></Role>"
        )
    elif action == "GetRolePolicy" and asked.get("PolicyName") in policies:
        name = asked["PolicyName"]
        body = f"<RoleName>{role['name']}</RoleName><PolicyName>{name}</PolicyName><PolicyDocument>{quote(policies[name], safe='')}</PolicyDocument>"
    elif action == "ListRolePolicies":
        body = "<PolicyNames>" + "".join(f"<member>{name}</member>" for name in sorted(policies)) + "</PolicyNames><IsTruncated>false</IsTruncated>"
    elif action == "ListAttachedRolePolicies":
        body = "<AttachedPolicies></AttachedPolicies><IsTruncated>false</IsTruncated>"
    else:
        body = ""
    namespace = 'xmlns="https://iam.amazonaws.com/doc/2010-05-08/"'
    if not body:
        error = f"<Type>Sender</Type><Code>AccessDenied</Code><Message>the stand-in answers no {escape(action)}</Message>"
        return 400, f"<ErrorResponse {namespace}><Error>{error}</Error></ErrorResponse>"
    metadata = "<ResponseMetadata><RequestId>stand-in</RequestId></ResponseMetadata>"
    return 200, f"<{action}Response {namespace}><{action}Result>{body}</{action}Result>{metadata}</{action}Response>"


@contextlib.contextmanager
def applied_iam(stack: Path, state: Path) -> Iterator[None]:
    """Point the stack's provider at a loopback stand-in that answers its IAM reads from ``state``, for as long as the block runs."""
    document = json.loads(state.read_text(encoding="utf-8"))

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_: object) -> None:
            pass

        def do_POST(self) -> None:
            sent = self.rfile.read(int(self.headers["Content-Length"])).decode()
            status, text = iam_answer(document, {key: values[0] for key, values in parse_qs(sent).items()})
            payload = text.encode()
            self.send_response(status)
            self.send_header("Content-Type", "text/xml")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    address = f"http://127.0.0.1:{server.server_address[1]}"
    endpoints = f'  endpoints {{\n    iam = "{address}"\n    sts = "{address}"\n  }}\n}}\n'
    (stack / "provider_override.tf").write_text(OFFLINE_PROVIDER.removesuffix("}\n") + endpoints, encoding="utf-8")
    try:
        yield
    finally:
        server.shutdown()
        server.server_close()
        thread.join(5)
        (stack / "provider_override.tf").write_text(OFFLINE_PROVIDER, encoding="utf-8")


def characters(document: str) -> int:
    return len(json.dumps(json.loads(document), separators=(",", ":")))


def applied_before_the_move(stack: Path, families: list[str], path: Path) -> dict[str, int]:
    """Write the state of the launch role as it was applied before the move and return the characters of each of its inline policies.

    The documents are the stack's own for the families without source_objects; the lineage statement comes from its template, as an inline policy.
    The other statements of that template came after the move, so no inline policy ever held them."""
    planned = launch_plan(stack, families, (*LAUNCH_INLINE, MANAGED), None)
    after = {change["address"]: change["change"]["after"] for change in planned if change["change"]["after"]}
    role = after["aws_iam_role.airflow_launch_task[0]"]
    policies = {address: values["policy"] for address, values in after.items() if address.startswith(f"{INLINE_TYPE}.airflow_launch_")}
    managed = json.loads(after[f"{MANAGED}[0]"]["policy"])
    lineage = [statement for statement in managed["Statement"] if statement["Sid"] == LINEAGE_STATEMENT]
    if len(lineage) != 1:
        raise ValueError(f"the managed lineage policy must hold {LINEAGE_STATEMENT} once")
    policies[OLD_INLINE] = json.dumps({**managed, "Statement": lineage})
    provider = 'provider["registry.terraform.io/hashicorp/aws"]'
    # The role is applied and unchanged by the move. Without its computed values the plan would update it, and that update alone would order the jobs policy
    # after the deletion.
    known = {
        **{key: value for key, value in role.items() if value is not None},
        "id": role["name"],
        "arn": f"arn:aws:iam::{VARIABLES['expected_account_id']}:role/{role['name']}",
        "create_date": "2026-01-01T00:00:00Z",
        "unique_id": "AROSYNTHETICLAUNCHROLE",
        "managed_policy_arns": [],
    }
    role_resource = {
        "mode": "managed",
        "type": "aws_iam_role",
        "name": "airflow_launch_task",
        "provider": provider,
        "instances": [{"index_key": 0, "schema_version": 0, "attributes": known}],
    }
    resources = [role_resource]
    for address, document in sorted(policies.items()):
        name = address.removeprefix(f"{INLINE_TYPE}.").removesuffix("[0]")
        attributes = {"id": f"{role['name']}:{name}", "name": name, "name_prefix": "", "role": role["name"], "policy": document}
        instance = {"index_key": 0, "schema_version": 0, "attributes": attributes, "dependencies": ["aws_iam_role.airflow_launch_task"]}
        resources.append({"mode": "managed", "type": INLINE_TYPE, "name": name, "provider": provider, "instances": [instance]})
    state = {"version": 4, "terraform_version": "1.16.1", "serial": 1, "lineage": "00000000-0000-0000-0000-000000000000", "outputs": {}, "resources": resources}
    path.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
    return {address: characters(document) for address, document in policies.items()}


def ordered_before(graph: str, addresses: list[str]) -> set[tuple[str, str]]:
    """The pairs (first, second) of changed inline policies for which the apply graph makes the change of ``second`` wait for the change of ``first``."""
    edges: dict[str, set[str]] = {}
    for waiting, awaited in re.findall(r'"\[root\] ([^"]+)" -> "\[root\] ([^"]+)"', graph):
        edges.setdefault(waiting, set()).add(awaited)

    def reached(start: str) -> set[str]:
        seen: set[str] = set()
        queue = [start]
        while queue:
            for node in edges.get(queue.pop(), ()):
                if node not in seen:
                    seen.add(node)
                    queue.append(node)
        return seen

    nodes = {}
    for address in addresses:
        found = [node for node in (f"{address} (destroy)", address) if node in edges]
        if not found:
            raise RuntimeError(f"the apply graph has no node for {address}")
        nodes[address] = found[0]
    return {(first, second) for first in addresses for second in addresses if first != second and nodes[first] in reached(nodes[second])}


def worst_order(before: Mapping[str, int], after: Mapping[str, int], waits: set[tuple[str, str]]) -> tuple[int, list[str]]:
    """The most characters the inline policies hold after any step, over every order of the changes that ``waits`` allows, and that order."""
    worst: tuple[int, list[str]] = (sum(before.values()), [])
    for order in itertools.permutations(sorted(after)):
        if any(order.index(first) > order.index(second) for first, second in waits):
            continue
        held = dict(before)
        for address in order:
            held[address] = after[address]
            if sum(held.values()) > worst[0]:
                worst = (sum(held.values()), list(order))
    return worst


def move_plan(stack: Path, state: Path, families: list[str], before: Mapping[str, int]) -> dict[str, Any]:
    """The full plan of the move: what changes, the order the apply graph forces and the most characters any allowed order holds."""
    changes = launch_plan(stack, families, (*LAUNCH_INLINE, "aws_iam_role_policy.airflow_launch_lineage", ATTACHMENT), state)
    actions = {change["address"]: change["change"]["actions"] for change in changes}
    after = {}
    for change in changes:
        if change["type"] == INLINE_TYPE and change["change"]["actions"] != ["no-op"]:
            planned = change["change"]["after"]
            after[change["address"]] = characters(planned["policy"]) if planned else 0
    code, graph = terraform(["graph", "-plan=plan.bin"], stack)
    if code != 0:
        raise RuntimeError(f"terraform graph failed:\n{graph[-1500:]}")
    waits = ordered_before(graph, sorted(after))
    most, order = worst_order(before, after, waits)
    final = sum({**before, **after}.values())
    return {"actions": actions, "waits": sorted(waits), "before": sum(before.values()), "final": final, "worst": most, "worst_order": order}


def lineage_move(work: Path, plugin: Path | None) -> tuple[dict[str, bool], dict[str, Any]]:
    """The checks of the lineage move and the numbers behind them."""
    selected = json.loads((ROOT / "config" / "aws" / "iam_preparation.json").read_text(encoding="utf-8"))["airflow_launch_families"]
    earlier = [family for family in selected if family != "source_objects"]
    report: dict[str, Any] = {}
    for label, without_dependency in (("current_stack", False), ("planted_without_the_dependency", True)):
        folder = work / f"lineage_{label}"
        folder.mkdir()
        stack = prepare(folder, plugin, False, without_dependency)
        state = folder / "applied.tfstate"
        before = applied_before_the_move(stack, earlier, state)
        with applied_iam(stack, state):
            report[label] = move_plan(stack, state, selected, before)
            if not without_dependency:
                first = launch_plan(stack, earlier, (ATTACHMENT,), state)
                report["first_apply"] = {"actions": {change["address"]: change["change"]["actions"] for change in first}}
    current, planted = report["current_stack"], report["planted_without_the_dependency"]
    first_actions = report["first_apply"]["actions"]
    checks = {
        "the lineage move leaves the launch role itself untouched": current["actions"].get("aws_iam_role.airflow_launch_task[0]") == ["no-op"],
        "the lineage move deletes the old inline policy, attaches the managed one and widens the jobs policy": current["actions"].get(OLD_INLINE) == ["delete"]
        and current["actions"].get(f"{ATTACHMENT}[0]") == ["create"]
        and current["actions"].get(JOBS_POLICY) == ["update"],
        "the jobs policy widens only after the old inline policy is deleted": [OLD_INLINE, JOBS_POLICY] in [list(pair) for pair in current["waits"]],
        "no order the plan allows takes the launch role's inline policies over 10240 characters at a 53-character bucket": len(GUARD_BUCKET) == 53
        and current["worst"] <= INLINE_QUOTA,
        "the first, targeted apply creates the managed policy and its attachment and deletes or widens nothing": first_actions.get(f"{MANAGED}[0]")
        == ["create"]
        and first_actions.get(f"{ATTACHMENT}[0]") == ["create"]
        and not any(address.startswith(f"{INLINE_TYPE}.") and actions != ["no-op"] for address, actions in first_actions.items()),
        "the same plan without the dependency allows an order over the quota": [OLD_INLINE, JOBS_POLICY] not in [list(pair) for pair in planted["waits"]]
        and planted["worst"] > INLINE_QUOTA,
    }
    return checks, report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output-directory", type=Path, required=True, help="a new folder for report.json")
    parser.add_argument(
        "--plugin-dir", type=Path, help="the folder of the provider binaries (default: the IAM stack's or the root stack's .terraform/providers)"
    )
    args = parser.parse_args(argv)
    if args.output_directory.exists():
        sys.stderr.write(f"iam upgrade plan E2E: {args.output_directory} exists; give a new folder\n")
        return 1
    plugin = args.plugin_dir or next((folder for folder in PROVIDER_FOLDERS if folder.is_dir()), None)
    report: dict[str, Any] = {}
    with tempfile.TemporaryDirectory(prefix="iam_upgrade_") as temporary:
        for label, planted in (("current_stack", False), ("planted_description_change", True)):
            work = Path(temporary) / label
            work.mkdir()
            stack = prepare(work, plugin, planted)
            changes = plan(stack, TARGET)
            report[label] = {"actions": {change["address"]: change["change"]["actions"] for change in changes}, "checks": dict(verdict(changes))}
            if not planted:
                grants = plan(stack, GRANT_TARGET)
                report[label]["glue_grant_actions"] = {
                    change["address"]: change["change"]["actions"] for change in grants if change["type"] == "aws_iam_role_policy"
                }
                report[label]["checks"].update(grant_verdict(grants))
        move_checks, report["lineage_move"] = lineage_move(Path(temporary), plugin)
    current, planted_checks = report["current_stack"]["checks"], report["planted_description_change"]["checks"]
    current.update(move_checks)
    report["planted_description_change"]["caught"] = not planted_checks[REPLACEMENT_CHECK]
    for name, ok in current.items():
        sys.stdout.write(f"{'PASS' if ok else 'FAIL'} current stack: {name}\n")
    for label in ("current_stack", "planted_without_the_dependency"):
        measured = report["lineage_move"][label]
        sys.stdout.write(f"inline characters, {label}: before {measured['before']}, most in an allowed order {measured['worst']}, after {measured['final']}\n")
    sys.stdout.write(f"{'PASS' if report['planted_description_change']['caught'] else 'FAIL'} planted description change: the replacement is seen\n")
    args.output_directory.mkdir(parents=True)
    (args.output_directory / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    passed = all(current.values()) and report["planted_description_change"]["caught"]
    sys.stdout.write(f"iam upgrade plan E2E: {'passed' if passed else 'FAILED'}\n")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
