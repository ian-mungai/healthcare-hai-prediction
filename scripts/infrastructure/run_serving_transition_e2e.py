"""Prove that an owner apply moves the serving services to a new revision only when it must, and never rolls a release back.

The two serving services ignore ``task_definition``, so an owner apply cannot roll back a release by GitHub. Two attributes of the task definition still have to
reach a service that already runs, so the service watches them (``replace_triggered_by``):

- The execution role. An older revision names the shared task execution role and, for the model API, the shared Redis password. GitHub renders its next
  revision from the running one, and the release check refuses that password, so the first release would fail before it registers anything.
- The placement constraint. The model API listens on every host address, so it may run only on a host whose firewall restricts its port. An older revision
  has no constraint and could start on any host. The dashboard has no constraint and must stay as it is.

The run plans the services stack with the real AWS provider and no AWS call: the provider takes fake keys and skips every check, and
``-refresh=false`` keeps it off the network. Nothing is applied and no credential is read.

1. First apply: a state that holds the services with a base revision (:99, shared role, shared Redis password, no constraint). The plan must replace
   both services because of the trigger, keep the old task definition revision registered, and start the new services on the revision of the stack (serving
   execution role, the Redis user of the model API).
2. The release step of ``.github/workflows/deploy_model_api.yml`` runs as written, with a stand-in for the AWS command. On the base revision the model API step
   stops at the release check and registers nothing (the control). On the revision that the plan gives the new service the step registers the next revision,
   which keeps the placement constraint.
3. Constraint apply: a state in which both services already have the serving execution role and no definition has a constraint. The plan must replace
   the model API service only.
4. Next plan: the state that the constraint apply leaves. The plan must change neither the serving services nor their task definitions.
5. Later apply: a state with the services on a revision that GitHub registered (:100) and a task definition that the stack changes (a new
   image digest). The task definition is replaced, and the services must stay as they are.

Then each planted defect (a missing, wrong or too wide trigger, no constraint, a constraint on the dashboard too, no ignore_changes, the shared execution
role, the shared Redis password) must make one of these checks fail.

Run: ``.venv/bin/python -m scripts.infrastructure.run_serving_transition_e2e --output-directory data/e2e/<new folder>``
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import shlex
import shutil
import stat
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

from scripts.infrastructure import proof_copies
from scripts.infrastructure import run_serving_release_real_e2e as release
from scripts.process import run_command

REPO_ROOT = release.REPO_ROOT
WORKFLOW = REPO_ROOT / ".github" / "workflows" / "deploy_model_api.yml"
STEP_NAME = "Register the next revision from the running one and check it"
BASE_REVISION = 99
LATER_REVISION = 100
NEW_DIGEST = "sha256:" + "5" * 64
CHANGED_DIGEST = "sha256:" + "6" * 64
SCRATCH_PARENT = Path("data/e2e")
STAND_IN = """#!/usr/bin/env bash
# Stand-in for the AWS command: it answers the four calls of the release step from files and refuses every other call.
set -euo pipefail
fixture="$TRANSITION_FIXTURE"
group="$1 $2"
shift 2
task_definition=""
input=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --task-definition) task_definition="$2"; shift 2 ;;
    --cli-input-json) input="${2#file://}"; shift 2 ;;
    *) shift ;;
  esac
done
case "$group" in
  "sts get-caller-identity") cat "$fixture/account" ;;
  "ecs describe-services") cat "$fixture/running_arn" ;;
  "ecs describe-task-definition") cat "$fixture/definitions/$(printf '%s' "$task_definition" | tr '/:' '__').json" ;;
  "ecs register-task-definition")
    cp "$input" "$fixture/registered.json"
    arn="$(cat "$fixture/registered_arn")"
    cp "$input" "$fixture/definitions/$(printf '%s' "$arn" | tr '/:' '__').json"
    printf '%s\\n' "$arn"
    ;;
  *) echo "unexpected aws call: $group" >&2; exit 64 ;;
esac
"""


def release_step() -> str:
    """The script of the release step as the workflow file has it: the lines under ``run: |`` of the step with that name, less their indentation."""
    lines = WORKFLOW.read_text(encoding="utf-8").splitlines()
    start = next((index for index, line in enumerate(lines) if line.strip() == f"- name: {STEP_NAME}"), None)
    if start is None:
        raise RuntimeError(f"the workflow has no step named {STEP_NAME}")
    run = next(index for index in range(start, len(lines)) if lines[index].strip() == "run: |")
    indent = len(lines[run + 1]) - len(lines[run + 1].lstrip())
    body = []
    for line in lines[run + 1 :]:
        if line.strip() and len(line) - len(line.lstrip()) < indent:
            break
        body.append(line[indent:])
    return "\n".join(body).rstrip() + "\n"


def containers_of(change_after: dict[str, Any]) -> list[dict[str, Any]]:
    return json.loads(change_after["container_definitions"])


def task_definition_changes(plan: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {change["index"]: change for change in plan["resource_changes"] if change["type"] == "aws_ecs_task_definition"}


def shared_redis_secret(plan: dict[str, Any]) -> str:
    """The ARN of the shared Redis password, which the Redis container of the stack reads."""
    after = task_definition_changes(plan)["redis"]["change"]["after"]
    for container in containers_of(after):
        for secret in container.get("secrets", []):
            if secret["name"] == "REDIS_PASSWORD":
                return str(secret["valueFrom"])
    raise RuntimeError("the Redis container has no REDIS_PASSWORD secret")


def as_base(containers: list[dict[str, Any]], shared_secret: str) -> list[dict[str, Any]]:
    """The containers as the stack rendered them before this change: the shared Redis password and no Redis user name."""
    base = copy.deepcopy(containers)
    for container in base:
        for secret in container.get("secrets", []):
            if secret["name"] == "REDIS_PASSWORD":
                secret["valueFrom"] = shared_secret
        if "environment" in container:
            container["environment"] = [item for item in container["environment"] if item["name"] != "REDIS_USERNAME"]
    return base


def encode(containers: list[dict[str, Any]]) -> str:
    return json.dumps(containers, sort_keys=True, separators=(",", ":"))


def revision_arn(key: str, revision: int) -> str:
    return f"arn:aws:ecs:{release.REGION}:{release.ACCOUNT}:task-definition/example_project_{key}_dev:{revision}"


def task_definition_state(
    plan: dict[str, Any], key: str, revision: int, role: str, containers: list[dict[str, Any]], constraints: list[dict[str, Any]]
) -> dict[str, Any]:
    """A task definition instance of the state: the known values of the planned one, a revision, a role, the containers and the constraints given."""
    change = task_definition_changes(plan)[key]["change"]
    attributes = {name: value for name, value in change["after"].items() if release.fully_known(change["after_unknown"].get(name))}
    arn = revision_arn(key, revision)
    attributes.update(
        arn=arn,
        arn_without_revision=arn.rsplit(":", 1)[0],
        id=arn,
        revision=revision,
        execution_role_arn=role,
        container_definitions=encode(containers),
        placement_constraints=constraints,
        skip_destroy=True,
    )
    return {"index_key": key, "schema_version": 1, "attributes": attributes, "sensitive_attributes": []}


def serving_state(first_plan: dict[str, Any]) -> dict[str, Any]:
    """A state with the serving services as the first plan would create them, running the base revision that GitHub registered."""
    instances = []
    for change in first_plan["resource_changes"]:
        if change["type"] == "aws_ecs_service" and change.get("index") in release.SERVICES:
            key = change["index"]
            known = {name: value for name, value in change["change"]["after"].items() if release.fully_known(change["change"]["after_unknown"].get(name))}
            known["id"] = f"arn:aws:ecs:{release.REGION}:{release.ACCOUNT}:service/example-project-dev/example_project_{key}_dev"
            known["triggers"] = {}
            known["task_definition"] = revision_arn(key, BASE_REVISION)
            instances.append({"index_key": key, "schema_version": 0, "attributes": known, "sensitive_attributes": []})
    return {
        "version": 4,
        "terraform_version": "1.16.1",
        "serial": 1,
        "lineage": "00000000-0000-0000-0000-000000000000",
        "outputs": {},
        "resources": [
            {
                "mode": "managed",
                "type": "aws_ecs_service",
                "name": "serving",
                "provider": 'provider["registry.terraform.io/hashicorp/aws"]',
                "instances": instances,
            }
        ],
    }


def state_of(plan: dict[str, Any], stage: str) -> dict[str, Any]:
    """The state before one apply: ``first_apply`` (base revisions), ``constraint_apply`` (the serving role, no constraint), ``next_plan`` (what the stack
    registered) or ``later_apply`` (a revision that GitHub registered and an older image digest in the stack's own revision)."""
    state = serving_state(plan)
    service_resource = state["resources"][0]
    shared = shared_redis_secret(plan)
    revision = LATER_REVISION if stage == "later_apply" else BASE_REVISION
    role = release.role("task_execution" if stage == "first_apply" else "serving_execution")
    definitions = []
    for key in release.SERVICES:
        after = task_definition_changes(plan)[key]["change"]["after"]
        containers = containers_of(after)
        if stage == "first_apply":
            containers = as_base(containers, shared)
        if stage == "later_apply":
            containers = json.loads(encode(containers).replace(release_digest(plan, key), CHANGED_DIGEST))
        constraints = after.get("placement_constraints") or [] if stage in ("next_plan", "later_apply") else []
        definitions.append(task_definition_state(plan, key, revision, role, containers, constraints))
    for instance in service_resource["instances"]:
        instance["attributes"]["task_definition"] = revision_arn(instance["index_key"], revision)
    state["resources"].append(
        {"mode": "managed", "type": "aws_ecs_task_definition", "name": "service", "provider": service_resource["provider"], "instances": definitions}
    )
    return state


def release_digest(plan: dict[str, Any], key: str) -> str:
    """The image digest that the stack puts in the first container of a serving task definition."""
    image = containers_of(task_definition_changes(plan)[key]["change"]["after"])[0]["image"]
    return str(image.rsplit("@", 1)[-1])


def service_changes(plan: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {change["index"]: change for change in plan["resource_changes"] if change["type"] == "aws_ecs_service" and change.get("index") in release.SERVICES}


def plan_failure(text: str) -> list[str]:
    return [f"the plan failed: {text.strip().splitlines()[-1][:160] if text.strip() else 'no output'}"]


def replacement_problems(plan: dict[str, Any], keys: tuple[str, ...]) -> list[str]:
    """What is wrong with a plan that must replace the named services once and start them on the revision of the stack, and destroy nothing else."""
    found = []
    for key in keys:
        change = service_changes(plan)[key]
        if change["change"]["actions"] != ["delete", "create"] or change.get("action_reason") != "replace_by_triggers":
            found.append(
                f"{change['address']} is planned as {'+'.join(change['change']['actions'])} ({change.get('action_reason')}), not replaced by the trigger"
            )
        if not change["change"]["after_unknown"].get("task_definition"):
            found.append(f"{change['address']} does not start on the task definition of the stack")
        definition = task_definition_changes(plan)[key]
        if definition["change"]["actions"] != ["create", "delete"]:
            actions = "+".join(definition["change"]["actions"])
            found.append(f"{definition['address']} is planned as {actions}, not as a new revision registered before the old one is retired")
        if not definition["change"]["after"].get("skip_destroy"):
            found.append(f"{definition['address']} would deregister the old revision")
    for change in plan["resource_changes"]:
        if "delete" in change["change"]["actions"] and change["type"] not in ("aws_ecs_service", "aws_ecs_task_definition"):
            found.append(f"{change['address']} is destroyed or replaced")
    return found


def untouched_problems(plan: dict[str, Any], keys: tuple[str, ...]) -> list[str]:
    """The named services and their task definitions that a plan changes although nothing about them is new."""
    changes = [found[key] for found in (service_changes(plan), task_definition_changes(plan)) for key in keys]
    return [f"{change['address']} is planned as {'+'.join(change['change']['actions'])}" for change in changes if change["change"]["actions"] != ["no-op"]]


def first_apply_problems(plan: dict[str, Any]) -> list[str]:
    """What is wrong with the plan of the first apply. Empty means each service is replaced once and starts on the revision of the release."""
    return replacement_problems(plan, release.SERVICES)


def constraint_apply_problems(plan: dict[str, Any]) -> list[str]:
    """What is wrong with the apply that brings the constraint. Empty means only the model API has one, and only its service is replaced."""
    constraints = {key: task_definition_changes(plan)[key]["change"]["after"].get("placement_constraints") or [] for key in release.SERVICES}
    found = []
    if [item["type"] for item in constraints["model_api"]] != ["memberOf"]:
        found.append("the model API task definition has no placement constraint, so the API can start on a host without the firewall attribute")
    if constraints["streamlit"]:
        found.append("the dashboard task definition has a placement constraint")
    return found + replacement_problems(plan, ("model_api",)) + untouched_problems(plan, ("streamlit",))


def next_plan_problems(plan: dict[str, Any]) -> list[str]:
    """What a plan right after the constraint apply still changes in the serving services."""
    return untouched_problems(plan, release.SERVICES)


def later_apply_problems(plan: dict[str, Any]) -> list[str]:
    """What is wrong with the plan of a later apply. Empty means the stack changes a task definition and the services stay on their released revision."""
    found = []
    for change in service_changes(plan).values():
        if change["change"]["actions"] != ["no-op"]:
            found.append(f"{change['address']} is planned as {'+'.join(change['change']['actions'])}, so an owner apply would roll the release back")
    for key, change in task_definition_changes(plan).items():
        if key in release.SERVICES and change["change"]["actions"] == ["no-op"]:
            found.append(f"{change['address']} did not change, so this case proves nothing about the trigger")
    return found


def environment(scratch: Path) -> dict[str, str]:
    fixture = scratch / "fixture"
    return {
        **release.environment(),
        "PATH": f"{scratch / 'bin'}:/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin",
        "TRANSITION_FIXTURE": str(fixture),
        "CLUSTER": "example-project-dev",
        "RUNNER_TEMP": str(fixture / "tmp"),
        "GITHUB_OUTPUT": str(fixture / "github_output"),
    }


def run_step(service: str, running: dict[str, Any], revision: int) -> dict[str, Any]:
    """Run the release step on a running definition. Return its exit code, its last lines and the definition that it registered (or None).

    The step, the stand-in and the definitions live in a new folder of this call, which is the only thing it removes."""
    (REPO_ROOT / SCRATCH_PARENT).mkdir(parents=True, exist_ok=True)
    scratch = Path(tempfile.mkdtemp(prefix=".transition_", dir=REPO_ROOT / SCRATCH_PARENT))
    try:
        fixture = scratch / "fixture"
        (fixture / "definitions").mkdir(parents=True)
        (fixture / "tmp").mkdir()
        arn = revision_arn(service, revision)
        release.write(fixture / "account", release.ACCOUNT)
        release.write(fixture / "running_arn", arn)
        release.write(fixture / "registered_arn", revision_arn(service, revision + 1))
        release.write(fixture / "definitions" / (arn.replace("/", "_").replace(":", "_") + ".json"), json.dumps(running))
        release.write(scratch / "bin" / "aws", STAND_IN)
        os.chmod(scratch / "bin" / "aws", stat.S_IRWXU)
        release.write(scratch / "step.sh", f"set -euo pipefail\ncd {shlex.quote(str(REPO_ROOT))}\n" + release_step())
        env = {**environment(scratch), "SERVING_SERVICE": service, "IMAGE_DIGEST": NEW_DIGEST}
        result = run_command("bash", ["step.sh"], cwd=scratch, env=env, timeout=120.0)
        registered = fixture / "registered.json"
        return {
            "exit": result.returncode,
            "text": release.text_of(result)[-300:],
            "registered": json.loads(registered.read_text(encoding="utf-8")) if registered.is_file() else None,
        }
    finally:
        shutil.rmtree(scratch)


def chain_problems(plan: dict[str, Any] | None) -> list[str]:
    """Run the release step on what each service runs after the first apply. Empty means the base revision is refused and the service runs one the step accepts.

    A service that the plan leaves alone keeps its base revision. A service that the plan replaces or updates starts on the task definition of the release.
    """
    if plan is None:
        return ["no plan to take the new revision from"]
    found = []
    shared = shared_redis_secret(plan)
    changes = service_changes(plan)
    for key in release.SERVICES:
        new = release.planted_definition(plan, key)
        base = copy.deepcopy(new)
        base["containerDefinitions"] = as_base(new["containerDefinitions"], shared)
        base["executionRoleArn"] = release.role("task_execution")
        control = run_step(key, base, BASE_REVISION)
        if key == "model_api" and (control["exit"] != 1 or control["registered"] is not None):
            found.append(f"the release of the base {key} revision should stop at the release check (exit {control['exit']})")
        moved_on = changes[key]["change"]["actions"] != ["no-op"]
        after = run_step(key, new if moved_on else base, LATER_REVISION if moved_on else BASE_REVISION)
        if after["exit"] != 0 or after["registered"] is None:
            found.append(f"the first release of {key} after the apply fails (exit {after['exit']}): {after['text'][-160:]}")
        elif after["registered"]["executionRoleArn"] != release.role("serving_execution"):
            found.append(f"the release of {key} does not register the serving execution role")
        elif after["registered"].get("placementConstraints") != new["placementConstraints"]:
            found.append(f"the release of {key} does not register the placement constraint of the running revision")
    return found


def replace_once(text: str, old: str, new: str) -> str:
    if text.count(old) != 1:
        raise RuntimeError(f"the planted text must occur once: {old[:60]}")
    return text.replace(old, new, 1)


ROLE_REFERENCE = "aws_ecs_task_definition.service[each.key].execution_role_arn"
CONSTRAINT_REFERENCE = "aws_ecs_task_definition.service[each.key].placement_constraints"
WATCHED = f"[{ROLE_REFERENCE}, {CONSTRAINT_REFERENCE}]"
TRIGGER = f"    replace_triggered_by = {WATCHED}\n"
CONSTRAINED = 'for_each = each.key == "model_api" ? ["memberOf"] : []'
IGNORE = "    ignore_changes       = [task_definition]\n"
# (name, file, change of the text)
DEFECTS: list[tuple[str, str, Callable[[str], str]]] = [
    ("the services have no trigger", "main.tf", lambda text: replace_once(text, TRIGGER, "")),
    (
        "the trigger watches the whole task definition",
        "main.tf",
        lambda text: replace_once(text, WATCHED, "[aws_ecs_task_definition.service[each.key]]"),
    ),
    (
        "the trigger watches an attribute that never changes",
        "main.tf",
        lambda text: replace_once(text, WATCHED, "[aws_ecs_task_definition.service[each.key].family]"),
    ),
    ("the trigger does not watch the execution role", "main.tf", lambda text: replace_once(text, WATCHED, f"[{CONSTRAINT_REFERENCE}]")),
    ("the trigger does not watch the placement constraint", "main.tf", lambda text: replace_once(text, WATCHED, f"[{ROLE_REFERENCE}]")),
    ("the model API has no placement constraint", "main.tf", lambda text: replace_once(text, CONSTRAINED, "for_each = []")),
    (
        "the dashboard has the placement constraint too",
        "main.tf",
        lambda text: replace_once(text, CONSTRAINED, 'for_each = contains(local.serving_keys, each.key) ? ["memberOf"] : []'),
    ),
    ("the services no longer ignore their task definition", "main.tf", lambda text: replace_once(text, IGNORE, "    ignore_changes       = []\n")),
    (
        "the serving task definitions keep the shared execution role",
        "main.tf",
        lambda text: replace_once(
            text, "contains(local.serving_keys, each.key) ? var.serving_execution_role_arn : var.execution_role_arn", "var.execution_role_arn"
        ),
    ),
    (
        "the model API task definition keeps the shared Redis password",
        "model_api.tf",
        lambda text: replace_once(text, 'valueFrom = local.secret_arn["model_api_redis_password"] },', 'valueFrom = local.secret_arn["redis_password"] },'),
    ),
]


STAGES: dict[str, Callable[[dict[str, Any]], list[str]]] = {
    "first_apply": first_apply_problems,
    "constraint_apply": constraint_apply_problems,
    "next_plan": next_plan_problems,
    "later_apply": later_apply_problems,
}


def checks(directory: Path, output: Path, label: str) -> dict[str, list[str]]:
    """Plan the stack in ``directory`` against the state before each apply, check each plan and run the release step on what the first apply leaves."""
    first, first_text = release.plan_json(directory, None)
    if first is None:
        return {"plan": [f"the plan without a state failed: {first_text.strip().splitlines()[-1][:160]}"]}
    result: dict[str, list[str]] = {}
    for name, problems in STAGES.items():
        state = output / f"{label}_{name}.tfstate"
        state.write_text(json.dumps(state_of(first, name), indent=2) + "\n", encoding="utf-8")
        work = output / f"{label}_work.tfstate"
        shutil.copyfile(state, work)
        plan, text = release.plan_json(directory, work)
        (output / f"{label}_{name}_plan.txt").write_text(text, encoding="utf-8")
        result[name] = plan_failure(text) if plan is None else problems(plan)
        if name == "first_apply":
            result["release_step"] = chain_problems(plan)
    return result


def run(output: Path, plugin_directory: Path | None, source: Path = release.STACK) -> dict[str, Any]:
    """Prove the transition on the stack as it is, then plant each defect in a copy and require one check to fail."""
    output = output.absolute()
    output.mkdir(parents=True, exist_ok=False)
    base = output / "stack"
    release.prepare(source, base, plugin_directory)
    release.write_variables(base)
    report: dict[str, Any] = {"checks": {}, "defects": []}
    report["checks"] = proof = checks(base, output, "proof")
    proved = all(not found for found in proof.values()) and bool(proof)
    for name, file, mutate in DEFECTS if proved else []:
        planted = output / f"defect_{len(report['defects'])}"
        shutil.copytree(base, planted, ignore=shutil.ignore_patterns("plan.bin"))
        (planted / file).write_text(mutate((planted / file).read_text(encoding="utf-8")), encoding="utf-8")
        found = checks(planted, output, f"defect_{len(report['defects'])}")
        caught = {kind: items[:2] for kind, items in found.items() if items}
        # Each copy holds the provider binary: keep one at a time, and only the copy of an uncaught defect stays as evidence.
        proof_copies.discard_copy(planted, keep=not caught)
        report["defects"].append({"defect": name, "caught": bool(caught), "caught_by": caught})
    report["passed"] = proved and len(report["defects"]) == len(DEFECTS) and all(item["caught"] for item in report["defects"])
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output-directory", type=Path, required=True, help="A new folder for the plans and the report; it must not exist.")
    parser.add_argument(
        "--plugin-directory", type=Path, default=release.PROVIDERS if release.PROVIDERS.is_dir() else None, help="A folder with the AWS provider."
    )
    parser.add_argument("--stack-directory", type=Path, default=release.STACK, help="The services stack to plan; defaults to infra/services.")
    arguments = parser.parse_args()
    output = arguments.output_directory.expanduser().absolute()
    report = run(output, arguments.plugin_directory, arguments.stack_directory.expanduser().absolute())
    if (output / "stack").is_dir():
        proof_copies.discard_copy(output / "stack", keep=not report["passed"])
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    sys.stdout.write(f"event=serving_transition_e2e passed={report['passed']}\n")
    for kind, items in report["checks"].items():
        for item in items:
            sys.stdout.write(f"problem in {kind}: {item}\n")
    for item in report["defects"]:
        sys.stdout.write(f"defect caught={item['caught']}: {item['defect']}\n")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
