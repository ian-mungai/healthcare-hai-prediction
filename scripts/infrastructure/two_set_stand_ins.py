"""A stand-in for the ``aws`` command: one account and region that hold two sets of this project.

``account`` builds the resources of the sets and ``install`` writes an ``aws`` program that answers from them. It applies every name, cluster and filter that a
call gives, as AWS does, so a command that asks too widely sees the resources of both sets. It answers only the lookups of ``LOOKUPS``: any other call, option
or filter ends with a failure, so a command cannot pass by a call that the stand-in does not model.
"""

from __future__ import annotations

import json
import os
import re
import sys
from pathlib import Path
from typing import Any

ACCOUNT, REGION = "222222222222", "us-east-2"
DATA = "TWO_SET_ACCOUNT"
# Each lookup: the kind of resource, the key of its list in the answer and the options that choose resources, with the field that each option compares.
LOOKUPS: dict[str, tuple[str, str, dict[str, str]]] = {
    "ec2 describe-instances": ("instance", "Reservations[].Instances", {}),
    "ec2 describe-volumes": ("volume", "Volumes", {"--volume-ids": "VolumeId"}),
    "ec2 describe-snapshots": ("snapshot", "Snapshots", {"--snapshot-ids": "SnapshotId"}),
    "ec2 describe-addresses": ("address", "Addresses", {}),
    "ec2 describe-network-interfaces": ("interface", "NetworkInterfaces", {"--network-interface-ids": "NetworkInterfaceId"}),
    "autoscaling describe-auto-scaling-groups": ("group", "AutoScalingGroups", {"--auto-scaling-group-names": "AutoScalingGroupName"}),
    "ecs list-container-instances": ("container_instance", "containerInstanceArns", {"--cluster": "cluster", "--status": "status"}),
    "ecs describe-container-instances": ("container_instance", "containerInstances", {"--cluster": "cluster", "--container-instances": "containerInstanceArn"}),
    "ecs list-tasks": ("task", "taskArns", {"--cluster": "cluster", "--desired-status": "desiredStatus", "--family": "family"}),
    "ecs describe-tasks": ("task", "tasks", {"--cluster": "cluster", "--tasks": "taskArn"}),
    "ecs describe-services": ("service", "services", {"--cluster": "cluster", "--services": "serviceName"}),
    "sns list-subscriptions-by-topic": ("subscription", "Subscriptions", {"--topic-arn": "TopicArn"}),
}
# The lists that hold only the ARN of each resource, and the calls that AWS refuses without a cluster.
ARNS = {"containerInstanceArns": "containerInstanceArn", "taskArns": "taskArn"}
CONNECTION = {"--profile", "--region", "--no-cli-auto-prompt", "--cli-connect-timeout", "--cli-read-timeout"}
IGNORED = CONNECTION | {"--output", "--query", "--filters", "--no-cli-pager", "--no-paginate"}


def resources(project: str, environment: str, index: int, running: bool = True) -> list[dict[str, Any]]:
    """The host of one set, its disks and address, one job task and one service on its cluster, and the subscription of its alerts topic."""
    tags = [{"Key": "Project", "Value": project}, {"Key": "Environment", "Value": environment}]
    cluster, host = f"{project}_cluster_{environment}", f"{project}_host_{environment}"
    ident, prefix = f"{index:017x}", f"arn:aws:ecs:{REGION}:{ACCOUNT}"
    family, topic = f"{project}_job_gold_host_{environment}", f"arn:aws:sns:{REGION}:{ACCOUNT}:{project}_alerts_{environment}"

    def named(name: str) -> dict[str, Any]:
        return {"Tags": [*tags, {"Key": "Name", "Value": name}]}

    disks = {"data": f"vol-{ident}", "scratch": f"vol-1{ident[1:]}"}
    made = [
        *({"kind": "volume", "VolumeId": disk, "State": "in-use", **named(f"{project}_host_{name}_{environment}")} for name, disk in disks.items()),
        {"kind": "snapshot", "SnapshotId": f"snap-{ident}", "VolumeId": disks["data"], "State": "completed", **named(f"{project}_host_data_{environment}")},
        {"kind": "address", "AllocationId": f"eipalloc-{ident}", **named(host)},
        {
            "kind": "interface",
            "NetworkInterfaceId": f"eni-{ident}",
            "PrivateIpAddress": f"10.40.0.{index + 20}",
            **named(f"{project}_host_address_{environment}"),
        },
        {
            "kind": "group",
            "AutoScalingGroupName": host,
            "DesiredCapacity": int(running),
            "Instances": [{"InstanceId": f"i-{ident}"}] if running else [],
        },
        {
            "kind": "service",
            "cluster": cluster,
            "serviceName": f"{project}_postgres_{environment}",
            **{"desiredCount": int(running), "runningCount": int(running), "pendingCount": 0},
            "deployments": [{"id": f"ecs-svc/{index}", "status": "PRIMARY", "taskDefinition": "postgres:1", "rolloutState": "COMPLETED"}],
        },
        {"kind": "subscription", "TopicArn": topic, "SubscriptionArn": f"{topic}:{index}", "Protocol": "email", "Endpoint": f"{project}@example.com"},
    ]
    if running:
        task = f"{prefix}:task/{cluster}/{index:032x}"
        made += [
            {"kind": "instance", "InstanceId": f"i-{ident}", "State": {"Name": "running"}, **named(host)},
            {
                "kind": "container_instance",
                "cluster": cluster,
                "containerInstanceArn": f"{prefix}:container-instance/{cluster}/{index:032x}",
                "status": "ACTIVE",
                "agentConnected": True,
            },
            {
                "kind": "task",
                "cluster": cluster,
                "taskArn": task,
                "family": family,
                "group": f"family:{family}",
                "taskDefinitionArn": f"{prefix}:task-definition/{family}:3",
                **{"desiredStatus": "RUNNING", "lastStatus": "RUNNING", "containers": []},
            },
        ]
    return made


def install(folder: Path, python: str, held: list[dict[str, Any]]) -> None:
    """Write the ``aws`` program and its account into ``folder``, which the caller puts first on ``PATH``."""
    account = folder / "account.json"
    account.write_text(json.dumps(held), encoding="utf-8")
    program = folder / "aws"
    program.write_text(f'#!/bin/bash\nexport {DATA}="{account}"\nexec "{python}" "{Path(__file__).resolve()}" "$@"\n', encoding="utf-8")
    program.chmod(0o700)


def options(arguments: list[str]) -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    name = ""
    for argument in arguments:
        if argument.startswith("--"):
            name = argument
            found[name] = []
        else:
            found[name].append(argument)
    return found


def passes(item: dict[str, Any], text: str) -> bool:
    """Whether a resource passes one ``Name=...,Values=...`` filter of EC2. A filter that is not modeled raises."""
    name, _, listed = text.removeprefix("Name=").partition(",Values=")
    values = listed.split(",")
    if name.startswith("tag:"):
        return any(tag["Key"] == name.removeprefix("tag:") and tag["Value"] in values for tag in item["Tags"])
    if name == "instance-state-name":
        return item["State"]["Name"] in values
    raise KeyError(name)


def answer(call: str, given: dict[str, list[str]], held: list[dict[str, Any]]) -> dict[str, Any]:
    kind, key, choosing = LOOKUPS[call]
    unknown = given.keys() - IGNORED - choosing.keys()
    if unknown or ("--cluster" in choosing and "--cluster" not in given):
        raise KeyError(", ".join(sorted(unknown)) or "--cluster")
    found = [
        item
        for item in held
        if item["kind"] == kind
        and all(item[field] in given[option] for option, field in choosing.items() if option in given)
        and all(passes(item, text) for text in given.get("--filters", []))
    ]
    shown: list[Any] = (
        [item[ARNS[key]] for item in found] if key in ARNS else [{name: value for name, value in item.items() if name != "kind"} for item in found]
    )
    if key == "Reservations[].Instances":
        return {"Reservations": [{"Instances": [item]} for item in shown]}
    absent = [{"arn": name, "reason": "MISSING"} for name in given.get("--services", []) if name not in {item["serviceName"] for item in found}]
    return {key: shown, "failures": absent}


def queried(result: dict[str, Any], query: str) -> list[Any]:
    """The result of ``List[].Field`` or ``List[].[Field,Field]``. A query of another form raises."""
    form = re.fullmatch(r"(\w+)\[\]\.(?:(\w+)|\[(\w+(?:,\w+)*)\])", query)
    if form is None:
        raise KeyError(query)
    listed, field, fields = form.groups()
    return [item[field] if field else [item[name] for name in fields.split(",")] for item in result[listed]]


def as_text(value: Any) -> str:
    """How the AWS CLI prints a result with ``--output text``."""
    if isinstance(value, list):
        return "\n".join(map(as_text, value)) if any(isinstance(item, list) for item in value) else "\t".join(map(as_text, value))
    return "None" if value is None else str(value)


def main(arguments: list[str]) -> int:
    call, given = " ".join(arguments[:2]), options(arguments[2:])
    held = json.loads(Path(os.environ[DATA]).read_text(encoding="utf-8"))
    try:
        result: Any = queried(answer(call, given, held), given["--query"][0]) if "--query" in given else answer(call, given, held)
    except KeyError as error:
        sys.stderr.write(f"the stand-in account does not model {call} with {error}\n")
        return 3
    sys.stdout.write((as_text(result) if given.get("--output") == ["text"] else json.dumps(result)) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
