"""Stand-in aws and terraform commands for the first services apply of a new account. Never contacts AWS.

``first_start_cases`` puts them first on the PATH of a scratch copy of the repository and runs the real ``terraform.sh``, renderer and ``services_apply`` there.
The world is one JSON file (``STAND_IN_STATE``):

- ``stacks`` holds the resources and outputs of the services and the outputs of the platform, and ``calls`` every call.
- ``host`` holds the wanted number and the instances of the host group.
- ``ssm`` holds the Parameter Store values by name: the launch hold and the apply lock.
- ``ecs`` holds what ECS knows of each service by name, and ``container_instances`` the container instances of the cluster.
- ``configured`` names the services of the Terraform code. An apply makes them in this order, and ``part_way`` ends it after that many.
- ``steady`` says whether a service that is made while the host runs settles.
- ``stop`` acts at one call, given by its number in ``calls``: it ends the command that a person started ``before`` or ``after`` the call took effect, the
  call is ``refused``, or it takes effect ``unanswered``, so the caller sees only an error.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
import shlex
import signal
import sys
from pathlib import Path
from typing import Any

PROJECT, ENVIRONMENT, ACCOUNT, REGION = "example_project", "dev", "111111111111", "us-west-2"
PROFILE, BUCKET = f"{PROJECT}_{ENVIRONMENT}", "example-project-ci-bucket"
DATA_KEY_ARN = f"arn:aws:kms:{REGION}:{ACCOUNT}:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
TAGS = {"Project": PROJECT, "Environment": ENVIRONMENT}
DIGESTS = {"airflow": "sha256:" + "a1" * 32, "postgres": "sha256:" + "b2" * 32}
HOLD, LOCK = (f"/{PROJECT}/{label}" for label in ("host_launch_hold", "services_apply_lock"))
SERVICES = ("postgres", "polaris", "airflow")
STARTED_PID = "started.pid"


def name(part: str) -> str:
    return f"{PROJECT}_{part}_{ENVIRONMENT}"


def arn(service: str, resource: str) -> str:
    return f"arn:aws:{service}:{REGION}:{ACCOUNT}:{resource}"


GROUP = name("host")
CONTAINER_INSTANCE = arn("ecs", f"container-instance/{name('cluster')}/0a1b2c3d")


def platform_outputs() -> dict[str, Any]:
    """The outputs that the services inputs are rendered from, and the host group."""
    return {
        "alerts_topic_arn": arn("sns", name("alerts")),
        "cluster_name": name("cluster"),
        "control_plane_task_role_arn": f"arn:aws:iam::{ACCOUNT}:role/{name('control_plane_task')}",
        "data_mount_path": "/data",
        "ec2_capacity_provider_name": GROUP,
        "ecr_repository_urls": {key: f"{ACCOUNT}.dkr.ecr.{REGION}.amazonaws.com/{name(key)}" for key in DIGESTS},
        "execution_role_arn": f"arn:aws:iam::{ACCOUNT}:role/{name('task_execution')}",
        "host_autoscaling_group_name": GROUP,
        "host_private_ip": "10.0.0.10",
        "log_group_names": {key: name(key) for key in ("airflow", "mlflow", "monitoring", "openmetadata", "polaris", "postgres", "redis", "serving")},
        "polaris_task_role_arn": f"arn:aws:iam::{ACCOUNT}:role/{name('polaris_task')}",
        "project_tag": PROJECT,
    }


def new_account() -> dict[str, Any]:
    """The world of a new account whose platform is applied, before its first services apply. The host is off."""
    return {
        "stacks": {
            "services": {"resources": [], "outputs": {}},
            "platform": {"resources": [], "outputs": {label: {"value": value} for label, value in platform_outputs().items()}},
        },
        "host": {"desired": 0, "instances": []},
        "ssm": {},
        "ecs": {},
        "container_instances": [],
        "configured": list(SERVICES),
        "part_way": None,
        "steady": True,
        "stop": None,
        "calls": [],
    }


def load() -> dict[str, Any]:
    state: dict[str, Any] = json.loads(Path(os.environ["STAND_IN_STATE"]).read_text())
    return state


def save(state: dict[str, Any]) -> None:
    Path(os.environ["STAND_IN_STATE"]).write_text(json.dumps(state, indent=1))


def fail(message: str, code: int) -> int:
    sys.stderr.write(message + "\n")
    return code


def answer(document: Any) -> int:
    sys.stdout.write(json.dumps(document) + "\n")
    return 0


def option(arguments: list[str], label: str) -> str:
    return arguments[arguments.index(label) + 1] if label in arguments else ""


def turn_host_on(state: dict[str, Any]) -> None:
    """The host runs, and every service that ECS knows settled on it."""
    state["host"].update(desired=1, instances=[{"InstanceId": "i-01"}])
    state["container_instances"] = [{"containerInstanceArn": CONTAINER_INSTANCE, "status": "ACTIVE", "agentConnected": True}]
    for service in state["ecs"].values():
        settle(service)


def settle(service: dict[str, Any]) -> None:
    service["runningCount"] = 1
    service["deployments"][0]["rolloutState"] = "COMPLETED"


def service_resource(key: str) -> dict[str, Any]:
    attributes = {"id": arn("ecs", f"service/{name('cluster')}/{name(key)}"), "name": name(key), "tags_all": TAGS}
    return {"type": "aws_ecs_service", "name": "service", "key": key, "attributes": attributes}


def service_in_ecs(key: str) -> dict[str, Any]:
    deployment = {
        "id": f"ecs-svc/{key}",
        "status": "PRIMARY",
        "rolloutState": "IN_PROGRESS",
        "taskDefinition": arn("ecs", f"task-definition/{name(key)}:1"),
    }
    return {"serviceName": name(key), "status": "ACTIVE", "desiredCount": 1, "runningCount": 0, "pendingCount": 0, "deployments": [deployment]}


def outputs(state: dict[str, Any]) -> dict[str, Any]:
    one_shot = {key: {"task_definition": name(key)} for key in ("host_prepare", "polaris_bootstrap")}
    return {"service_names": {"value": {key: name(key) for key in state["configured"]}}, "one_shot_run_task": {"value": one_shot}}


def plain(text: str) -> Any:
    """A default on one line, as its value. Any other default counts as null, in the plan and in the configuration alike."""
    try:
        return json.loads(text)
    except ValueError:
        return None


def inputs(directory: Path) -> tuple[dict[str, Any], dict[str, Any], list[str]]:
    """The variables of a plan and of its configuration, as ``terraform show -json`` gives them, and the ones that have neither a value nor a default."""
    source = "\n".join(path.read_text() for path in sorted(directory.glob("*.tf")))
    given = {key: value for path in sorted(directory.glob("*.auto.tfvars.json")) for key, value in json.loads(path.read_text()).items()}
    values, declared, missing = {}, {}, []
    for label, body in re.findall(r'^variable "(\w+)" \{(.*?)^\}', source, re.M | re.S):
        optional = re.search(r"^  default += (.*)$", body, re.M)
        default = plain(optional[1]) if optional else None
        values[label] = {"value": given.get(label, default)}
        declared[label] = {"default": default} if optional else {}
        missing += [label] if label not in given and not optional else []
    return values, declared, missing


def planned(key: str, actions: list[str]) -> dict[str, Any]:
    """The planned change of one service."""
    found = service_resource(key)
    before = None if actions == ["create"] else found["attributes"]
    return {
        "address": f'aws_ecs_service.service["{key}"]',
        "mode": "managed",
        "type": found["type"],
        "name": found["name"],
        "change": {"actions": actions, "before": before, "after": found["attributes"]},
    }


def saved_plan(state: dict[str, Any], arguments: list[str], values: dict[str, Any], declared: dict[str, Any]) -> dict[str, Any]:
    """The plan of the services stack: each service that the state lacks is created, and each output that it lacks is too. A target makes it incomplete."""
    stack = state["stacks"]["services"]
    held = [item["key"] for item in stack["resources"]]
    return {
        "format_version": "1.2",
        "terraform_version": "1.16.4",
        "complete": not any(item.startswith(("-target", "--target")) for item in arguments),
        "errored": False,
        "resource_changes": [planned(key, ["no-op"]) for key in held] + [planned(key, ["create"]) for key in state["configured"] if key not in held],
        "planned_values": {"root_module": {}},
        "variables": values,
        "configuration": {"root_module": {"variables": declared}},
        "output_changes": {label: {"actions": ["no-op"] if label in stack["outputs"] else ["create"]} for label in outputs(state)},
    }


def apply_plan(state: dict[str, Any], plan: dict[str, Any]) -> bool:
    """Make the services that the plan creates; whether the apply reached its end. Terraform writes the outputs of the services only then."""
    stack = state["stacks"]["services"]
    created = [item["address"].split('"')[1] for item in plan["resource_changes"] if item["change"]["actions"] == ["create"]]
    made = created if state["part_way"] is None else created[: state["part_way"]]
    for key in made:
        stack["resources"].append(service_resource(key))
        state["ecs"][name(key)] = service_in_ecs(key)
        if state["host"]["desired"] and state["steady"]:
            settle(state["ecs"][name(key)])
    if made == created:
        stack["outputs"] = outputs(state)
    return made == created


def terraform(arguments: list[str], state: dict[str, Any]) -> int:
    directory, rest = Path(arguments[0].removeprefix("-chdir=")), arguments[1:]
    if rest[:2] == ["output", "-json"]:
        return answer(state["stacks"][directory.name]["outputs"] if directory.name in state["stacks"] else DATA_KEY_ARN)
    if directory.name == "services" and rest[:2] == ["show", "-json"]:
        sys.stdout.write(Path(rest[2]).read_text())
        return 0
    if directory.name == "services" and rest[0] == "plan":
        values, declared, missing = inputs(directory)
        if missing:
            return fail(f"Error: No value for required variable: {', '.join(missing)}", 1)
        Path(option(rest, "-out") or rest[-1].removeprefix("-out=")).write_text(json.dumps(saved_plan(state, rest, values, declared)))
        sys.stdout.write("Plan: a synthetic plan.\n")
        return 0
    if directory.name == "services" and rest[0] == "apply":
        whole = apply_plan(state, json.loads(Path(rest[-1]).read_text()))
        save(state)
        sys.stdout.write("Apply complete.\n" if whole else "")
        return 0 if whole else fail("Error: creating ECS Service: ThrottlingException", 1)
    return fail(f"the stand-in terraform does not know {arguments}", 1)


def parameter(operation: str, arguments: list[str], state: dict[str, Any]) -> int:
    name, values = option(arguments, "--name"), state["ssm"]
    if operation == "put-parameter":
        if name in values and "--overwrite" not in arguments:
            return fail("An error occurred (ParameterAlreadyExists) when calling the PutParameter operation: exists", 254)
        values[name] = option(arguments, "--value")
        save(state)
        return answer({"Version": 1})
    if name not in values:
        return fail("An error occurred (ParameterNotFound) when calling the operation: gone", 254)
    if operation == "delete-parameter":
        del values[name]
        save(state)
        return 0
    return answer({"Parameter": {"Name": name, "Value": values[name]}})


def described_services(arguments: list[str], state: dict[str, Any]) -> int:
    start = arguments.index("--services") + 1
    names = [item for item in arguments[start:] if item.startswith(f"{PROJECT}_") and item != PROFILE]
    missing = [{"arn": arn("ecs", f"service/{name}"), "reason": "MISSING"} for name in names if name not in state["ecs"]]
    return answer({"services": [state["ecs"][name] for name in names if name in state["ecs"]], "failures": missing})


def aws(arguments: list[str], state: dict[str, Any]) -> int:
    if option(arguments, "--profile") != PROFILE or option(arguments, "--region") != REGION:
        return fail("the stand-in aws needs the project profile and region", 255)
    service, operation = arguments[:2]
    if service == "ssm" and operation in ("get-parameter", "put-parameter", "delete-parameter"):
        return parameter(operation, arguments, state)
    if (service, operation) == ("ecs", "describe-services"):
        return described_services(arguments, state)
    group = {
        "AutoScalingGroupName": option(arguments, "--auto-scaling-group-names"),
        "DesiredCapacity": state["host"]["desired"],
        "Instances": state["host"]["instances"],
    }
    answers: dict[tuple[str, str], Any] = {
        ("sts", "get-caller-identity"): {"Account": ACCOUNT, "Arn": f"arn:aws:iam::{ACCOUNT}:user/{PROFILE}"},
        ("autoscaling", "describe-auto-scaling-groups"): {"AutoScalingGroups": [group]},
        ("ecs", "list-container-instances"): {"containerInstanceArns": [item["containerInstanceArn"] for item in state["container_instances"]]},
        ("ecs", "describe-container-instances"): {"containerInstances": state["container_instances"], "failures": []},
    }
    if (service, operation) in answers:
        return answer(answers[service, operation])
    return fail(f"the stand-in aws does not know {service} {operation}", 255)


def end_the_command() -> None:
    """End the command that the person started and the program that made this call, as a closed terminal or a crash does."""
    for process in (int(Path(os.environ["STAND_IN_STATE"]).with_name(STARTED_PID).read_text()), os.getppid()):
        os.kill(process, signal.SIGKILL)


def main() -> int:
    tool, arguments = sys.argv[1], sys.argv[2:]
    state = load()
    state["calls"].append(shlex.join([tool, *arguments]))
    save(state)
    stop = state["stop"] if state["stop"] and state["stop"]["call"] == len(state["calls"]) else {}
    if stop.get("when") == "before":
        end_the_command()
        return 1
    if stop.get("when") == "refused":
        return fail("An error occurred (AccessDeniedException) when calling the operation: refused by the case", 254)
    if stop.get("when") == "unanswered":
        with contextlib.redirect_stdout(io.StringIO()):
            aws(arguments, state) if tool == "aws" else terraform(arguments, state)
        return fail("An error occurred (RequestTimeout) when calling the operation: no answer in this case", 1)
    code = aws(arguments, state) if tool == "aws" else terraform(arguments, state) if tool == "terraform" else 0
    if stop.get("when") == "after":
        sys.stdout.flush()
        end_the_command()
    return code


if __name__ == "__main__":
    sys.exit(main())
