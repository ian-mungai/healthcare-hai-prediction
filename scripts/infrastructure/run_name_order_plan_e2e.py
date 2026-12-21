"""Prove what the services apply does when ECS services and task definition families move to the name order <project>_<name>_<environment>.

An ECS service cannot be renamed in place, so Terraform deletes each service of the old order (<project>_<environment>_<name>) and creates the new one. A task
definition family cannot be renamed either: each family of the new order is registered first, and the old family leaves the state without a deregister call,
so its revisions stay registered. Nothing else of the stack may be destroyed.

The run plans the services stack with the real AWS provider and no AWS call: the provider takes fake keys and skips every check, and ``-refresh=false`` keeps
it off the network. Nothing is applied and no credential is read.

1. Plan the stack with no state: every service and family is named in the new order.
2. Build a state that holds every service and task definition of that plan under its old-order name, and plan again. Every service must be replaced (delete,
   then create) for its name, every task definition created before the old one leaves the state with ``skip_destroy`` set, and nothing else destroyed.

Then each planted defect (the old order kept, no create-before-destroy on the definitions, the old revisions deregistered) must make a check fail.

Run: ``.venv/bin/python -m scripts.infrastructure.run_name_order_plan_e2e --output-directory data/e2e/<new folder>``
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

from scripts.infrastructure import proof_copies
from scripts.infrastructure import run_serving_release_real_e2e as release

ECS_TYPES = ("aws_ecs_service", "aws_ecs_task_definition")
OLD_REVISION = 7
CLUSTER = "example-project-dev"
PROVIDER = 'provider["registry.terraform.io/hashicorp/aws"]'
SCHEMA_VERSIONS = {"aws_ecs_service": 0, "aws_ecs_task_definition": 1}


def new_name(key: str) -> str:
    return f"{release.PROJECT}_{key}_{release.ENVIRONMENT}"


def old_name(key: str) -> str:
    return f"{release.PROJECT}_{release.ENVIRONMENT}_{key}"


def old_definition_arn(key: str) -> str:
    return f"arn:aws:ecs:{release.REGION}:{release.ACCOUNT}:task-definition/{old_name(key)}:{OLD_REVISION}"


def ecs_changes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    return [change for change in plan["resource_changes"] if change["type"] in ECS_TYPES and change["mode"] == "managed"]


def old_instance(change: dict[str, Any]) -> dict[str, Any]:
    """The state instance of one planned service or task definition as the stack of the old order left it: the known planned values under the old name."""
    after, unknown, key = change["change"]["after"], change["change"]["after_unknown"], str(change["index"])
    attributes = {name: value for name, value in after.items() if release.fully_known(unknown.get(name))}
    if change["type"] == "aws_ecs_task_definition":
        arn = old_definition_arn(key)
        attributes.update(family=old_name(key), arn=arn, arn_without_revision=arn.rsplit(":", 1)[0], id=arn, revision=OLD_REVISION)
    else:
        service = f"arn:aws:ecs:{release.REGION}:{release.ACCOUNT}:service/{CLUSTER}/{old_name(key)}"
        attributes.update(name=old_name(key), id=service, triggers={}, task_definition=old_definition_arn(key))
    return {"index_key": key, "schema_version": SCHEMA_VERSIONS[change["type"]], "attributes": attributes, "sensitive_attributes": []}


def old_state(plan: dict[str, Any]) -> dict[str, Any]:
    """A state that holds every ECS service and task definition of the plan under the old name order, and nothing else."""
    resources: dict[tuple[str, str], dict[str, Any]] = {}
    for change in ecs_changes(plan):
        resource = resources.setdefault(
            (change["type"], change["name"]), {"mode": "managed", "type": change["type"], "name": change["name"], "provider": PROVIDER, "instances": []}
        )
        resource["instances"].append(old_instance(change))
    return {
        "version": 4,
        "terraform_version": "1.16.1",
        "serial": 1,
        "lineage": "00000000-0000-0000-0000-000000000000",
        "outputs": {},
        "resources": list(resources.values()),
    }


def first_plan_problems(plan: dict[str, Any]) -> list[str]:
    """What is wrong with the plan of an empty state: an ECS service or family that is not named in the new order, or no ECS resource at all."""
    changes = ecs_changes(plan)
    found = [] if changes else ["the plan has no ECS service or task definition"]
    for change in changes:
        field = "name" if change["type"] == "aws_ecs_service" else "family"
        named = change["change"]["after"].get(field)
        if named != new_name(str(change["index"])):
            found.append(f"{change['address']} is named {named}, not {new_name(str(change['index']))}")
    return found


def rename_problems(plan: dict[str, Any] | None, text: str) -> list[str]:
    """What is wrong with the plan against the old-order state. Empty means each service is replaced for its name, each family is registered before the
    old one leaves the state with its revisions kept, and nothing else is destroyed."""
    if plan is None:
        return [f"the plan failed: {text.strip().splitlines()[-1][:160] if text.strip() else 'no output'}"]
    found = []
    services = [change for change in ecs_changes(plan) if change["type"] == "aws_ecs_service"]
    definitions = [change for change in ecs_changes(plan) if change["type"] == "aws_ecs_task_definition"]
    if not services or not definitions:
        found.append("the plan has no ECS service or task definition to rename")
    for change in services:
        actions = change["change"]["actions"]
        if actions != ["delete", "create"] or ["name"] not in (change["change"].get("replace_paths") or []):
            found.append(f"{change['address']} is planned as {'+'.join(actions)}, not replaced for its name")
    for change in definitions:
        actions = change["change"]["actions"]
        if actions != ["create", "delete"]:
            found.append(f"{change['address']} is planned as {'+'.join(actions)}, not registered before the old family leaves the state")
        if not change["change"]["after"].get("skip_destroy"):
            found.append(f"{change['address']} would deregister the revisions of the old family")
    for change in plan["resource_changes"]:
        if "delete" in change["change"]["actions"] and change["type"] not in ECS_TYPES:
            found.append(f"{change['address']} is destroyed or replaced")
    return found


def checks(directory: Path, output: Path, label: str) -> dict[str, list[str]]:
    """Plan the stack in ``directory`` with no state, then against the state of the old name order."""
    first, first_text = release.plan_json(directory, None)
    (output / f"{label}_first_plan.txt").write_text(first_text, encoding="utf-8")
    if first is None:
        return {"plan": [f"the plan without a state failed: {first_text.strip().splitlines()[-1][:160]}"]}
    state = output / f"{label}_old_order.tfstate"
    state.write_text(json.dumps(old_state(first), indent=2) + "\n", encoding="utf-8")
    work = output / f"{label}_work.tfstate"
    shutil.copyfile(state, work)
    plan, text = release.plan_json(directory, work)
    (output / f"{label}_rename_plan.txt").write_text(text, encoding="utf-8")
    return {"new_names": first_plan_problems(first), "rename": rename_problems(plan, text)}


def replace_all(text: str, old: str, new: str) -> str:
    if old not in text:
        raise RuntimeError(f"the planted text is not in the file: {old[:60]}")
    return text.replace(old, new)


# (name, files, change of the text). Each must make one check fail.
DEFECTS: list[tuple[str, tuple[str, ...], Callable[[str], str]]] = [
    (
        "the stack keeps the old name order",
        ("main.tf",),
        lambda text: replace_all(text, 'name = "${var.project_name}_%s_${var.environment}"', 'name = "${var.project_name}_${var.environment}_%s"'),
    ),
    (
        "the task definitions are not created before the old ones leave",
        ("main.tf", "one_shot.tf"),
        lambda text: replace_all(text, "create_before_destroy = true", "create_before_destroy = false"),
    ),
    (
        "the old revisions are deregistered",
        ("main.tf", "one_shot.tf"),
        lambda text: replace_all(text, "skip_destroy = true", "skip_destroy = false"),
    ),
]


def run(output: Path, plugin_directory: Path | None, source: Path = release.STACK) -> dict[str, Any]:
    """Prove the rename on the stack as it is, then plant each defect in a copy and require one check to fail."""
    output = output.absolute()
    output.mkdir(parents=True, exist_ok=False)
    base = output / "stack"
    release.prepare(source, base, plugin_directory)
    report: dict[str, Any] = {"checks": {}, "defects": []}
    report["checks"] = proof = checks(base, output, "proof")
    proved = all(not found for found in proof.values()) and bool(proof)
    for name, files, mutate in DEFECTS if proved else []:
        planted = output / f"defect_{len(report['defects'])}"
        shutil.copytree(base, planted, ignore=shutil.ignore_patterns("plan.bin"))
        for file in files:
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
    sys.stdout.write(f"event=name_order_plan_e2e passed={report['passed']}\n")
    for kind, items in report["checks"].items():
        for item in items:
            sys.stdout.write(f"problem in {kind}: {item}\n")
    for item in report["defects"]:
        sys.stdout.write(f"defect caught={item['caught']}: {item['defect']}\n")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
