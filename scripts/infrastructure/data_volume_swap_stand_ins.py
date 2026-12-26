"""Stand-in aws, terraform, wrapper and host_session commands for the data volume swap scripts. Never contacts AWS.

``data_volume_swap_cases`` puts small scripts with these names into a scratch repository root and runs the owner scripts there. The world is one JSON file
(``STAND_IN_WORLD``): the volumes and snapshots with their tags, the volumes in the platform state, whether the host runs, the saved plan and every call.
The rules of the real services that the swap relies on are kept: a volume becomes available only when the host is off, boot needs exactly one data volume
with the boot name, only the administrator creates snapshots and tags, the project user creates no volume from a snapshot unless IAM allows it, a plan without
a data volume and without a snapshot creates an empty volume and a plan that would replace the data volume is refused.

``break`` names one step: its command does its work and then exits 1, so the script stops right after it. ``apply_data`` and ``apply_scratch`` stop an apply
after the data volume was created and after the old scratch volume was deleted and left the state. ``apply_scratch_deletion`` stops it between these two:
AWS deleted the volume and the state still holds it. ``held`` gives the attributes that the state keeps for an address when they differ from AWS. ``tainted``
lists the addresses that the state marks as tainted. ``search`` changes every search by name while it is set: it leaves out the ``hidden`` volumes, shows
the ``names`` that it gives and fails for a name with the text ``fails``. A read by ID is always right, but it fails for the volumes in ``unreadable``.
``renamed`` keeps the name from before the last rename. A volume with ``deleting`` is still listed, and Terraform and boot no longer count it. A volume with
``elsewhere`` is in use by another host, so a stop of this one does not detach it. ``snapshot_decision`` is what IAM answers when the project user asks whether
it may create a volume from a snapshot with the project tag. A question without that tag gets ``DENIED``. ``None`` refuses the question itself. An apply
creates a volume from a snapshot only when the answer is ``ALLOWED``.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import sys
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

PROJECT, ENVIRONMENT, REGION = "example_project", "dev", "us-west-2"
PROFILE, ADMIN = f"{PROJECT}_{ENVIRONMENT}", "example_admin"
KEY = f"arn:aws:kms:{REGION}:111111111111:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
MANAGED_KEY = f"arn:aws:kms:{REGION}:111111111111:key/99999999-aaaa-bbbb-cccc-dddddddddddd"
DATA, SCRATCH = "aws_ebs_volume.data", "aws_ebs_volume.scratch"
PLAN_BYTES = b"plan-bytes-v1\n"
World = dict[str, Any]
FACTS_QUERY = "Volumes[0].[State,KmsKeyId||'none',SnapshotId||'none',Tags[?Key=='Name'].Value|[0]||'none']"
SNAPSHOT_QUERY = "Snapshots[0].[State,VolumeId]"
ROWS_QUERY = "Volumes[].[VolumeId,State,Encrypted,KmsKeyId]"
CREATE, SNAPSHOTS, ALLOWED, DENIED = "ec2:CreateVolume", f"arn:aws:ec2:{REGION}::snapshot/*", "allowed", "explicitDeny"
# The right holds only for a snapshot with the project tag, so the question must name that tag. tests/test_kms_ebs.py compares the two answers, with the tag and
# without it, with the evaluation of the committed policies.
TAGGED_SNAPSHOT = f"ContextKeyName=aws:ResourceTag/Project,ContextKeyValues={PROJECT},ContextKeyType=string"


class Stop(Exception):
    """The command fails: its message goes to standard error."""


def name_of(part: str) -> str:
    return f"{PROJECT}_{part}_{ENVIRONMENT}"


def after(world: World, step: str) -> None:
    """The point right after ``step`` did its work: the planned break stops the script here, once."""
    if world["break"] == step:
        world["break"] = None
        raise Stop(f"the stand-in stops after {step}")


def values(arguments: list[str], option: str) -> list[str]:
    """The words after ``option`` up to the next option."""
    if option not in arguments:
        return []
    rest = arguments[arguments.index(option) + 1 :]
    return rest[: next((index for index, word in enumerate(rest) if word.startswith("--")), len(rest))]


def one(arguments: list[str], option: str) -> str:
    found = values(arguments, option)
    if len(found) != 1:
        raise Stop(f"{option} needs one value")
    return found[0]


def filtered(items: dict[str, World], filters: list[str]) -> list[str]:
    """The identifiers whose tags match every ``Name=...,Values=...`` filter. A value may hold ``*``, and a comma separates several values."""
    wanted = dict(item.removeprefix("Name=").split(",Values=", 1) for item in filters)
    if wanted.pop("tag:Project", None) != PROJECT:
        raise Stop("a lookup by tag names the project")
    if set(wanted) != {"tag:Name"}:
        raise Stop("a lookup by tag names the volume")
    return [found for found, item in items.items() if any(fnmatchcase(item["name"], part) for part in wanted["tag:Name"].split(","))]


def exists(world: World, volume: str) -> bool:
    return volume in world["volumes"] and not world["volumes"][volume].get("deleting")


def recorded(world: World, address: str) -> World:
    """The attributes that the state holds for an address: those of the volume in AWS, unless ``held`` gives others."""
    row: World = {**world["volumes"].get(world["state"][address], {}), **world["held"].get(address, {})}
    return row


def forget(world: World, address: str) -> None:
    del world["state"][address]
    world["held"].pop(address, None)
    world["tainted"] = [item for item in world["tainted"] if item != address]


def new_volume(world: World, kind: str, key: str, source: str | None) -> str:
    world["made"] += 1
    found = f"vol-{world['made']:017x}"
    world["volumes"][found] = {"name": name_of(kind), "key": key, "source": source, "attached": False}
    return found


def described(arguments: list[str], world: World) -> str:
    """``describe-volumes`` by filter or by ID, for the queries that the scripts use. ``search`` changes the answers by filter only."""
    volumes, search = world["volumes"], world["search"]
    if "--filters" in arguments:
        if search["fails"] and any(search["fails"] in word for word in values(arguments, "--filters")):
            raise Stop("An error occurred (RequestLimitExceeded) when calling the DescribeVolumes operation: Request limit exceeded.")
        listed = {item: {**row, "name": search["names"].get(item, row["name"])} for item, row in volumes.items() if item not in search["hidden"]}
        return "\t".join(filtered(listed, values(arguments, "--filters"))) + "\n"
    query = one(arguments, "--query")
    lines = []
    for item in values(arguments, "--volume-ids"):
        if item in world["unreadable"]:
            raise Stop("An error occurred (RequestLimitExceeded) when calling the DescribeVolumes operation: Request limit exceeded.")
        if item not in volumes:
            raise Stop(f"An error occurred (InvalidVolume.NotFound) when calling the DescribeVolumes operation: The volume '{item}' does not exist.")
        row = volumes[item]
        state = "deleting" if row.get("deleting") else "in-use" if row["attached"] else "available"
        answers = {
            FACTS_QUERY: [state, row["key"] or "none", row["source"] or "none", row["name"]],
            ROWS_QUERY: [item, state, "True", row["key"]],
        }
        if query not in answers:
            raise Stop(f"the stand-in aws does not know the query {query}")
        lines.append("\t".join(answers[query]) + "\n")
    return "".join(lines)


def aws(arguments: list[str], world: World) -> str:
    if one(arguments, "--region") != REGION:
        raise Stop("wrong region")
    administrator = one(arguments, "--profile") == ADMIN
    command = " ".join(arguments[:2] if arguments[1] != "wait" else arguments[:3])
    if administrator != (command in ("ec2 create-tags", "ec2 create-snapshot", "ec2 wait snapshot-completed")):
        raise Stop(f"{command} runs with the other profile")
    volumes, snapshots = world["volumes"], world["snapshots"]
    if command in world["waits"] and world["waits"][command]["times"] > 0:
        world["waits"][command]["times"] -= 1
        raise Stop(f"Waiter failed: {world['waits'][command]['reason']}")
    if command == "autoscaling describe-auto-scaling-groups":
        if one(arguments, "--auto-scaling-group-names") != name_of("host"):
            raise Stop("unknown group")
        return "1\ti-0123456789abcdef0\n" if world["host"] else "0\tNone\n"
    if command == "iam simulate-principal-policy":
        asked = {name: one(arguments, f"--{name}") for name in ("policy-source-arn", "action-names", "resource-arns", "query")}
        user = f"arn:aws:iam::{KEY.split(':')[4]}:user/{PROFILE}"
        if asked != {"policy-source-arn": user, "action-names": CREATE, "resource-arns": SNAPSHOTS, "query": "EvaluationResults[0].EvalDecision"}:
            raise Stop(f"the stand-in aws does not know the question {asked}")
        if world["snapshot_decision"] is None:
            raise Stop("An error occurred (AccessDenied) when calling the SimulatePrincipalPolicy operation: not authorized")
        return f"{world['snapshot_decision'] if values(arguments, '--context-entries') == [TAGGED_SNAPSHOT] else DENIED}\n"
    if command == "ec2 describe-volumes":
        return described(arguments, world)
    if command == "ec2 wait volume-available":
        if any(not exists(world, item) or volumes[item]["attached"] for item in values(arguments, "--volume-ids")):
            raise Stop("Waiter VolumeAvailable failed: Max attempts exceeded")
        return ""
    if command == "ec2 describe-snapshots":
        item, query = one(arguments, "--snapshot-ids"), one(arguments, "--query")
        if item not in snapshots:
            raise Stop(f"An error occurred (InvalidSnapshot.NotFound) when calling the DescribeSnapshots operation: The snapshot '{item}' does not exist.")
        row = snapshots[item]
        if query != SNAPSHOT_QUERY:
            raise Stop("the stand-in aws does not know the query")
        return f"{row['state']}\t{row['volume']}\n"
    if command == "ec2 wait snapshot-completed":
        item = one(arguments, "--snapshot-ids")
        if snapshots.get(item, {"state": "error"})["state"] == "error":
            raise Stop("Waiter SnapshotCompleted failed: Waiter encountered a terminal failure state")
        snapshots[item]["state"] = "completed"
        after(world, "snapshot_wait")
        return ""
    if command == "ec2 create-snapshot":
        volume = one(arguments, "--volume-id")
        tags = dict(tag.split(",Value=") for tag in one(arguments, "--tag-specifications").split("Tags=[{Key=")[1].removesuffix("}]").split("},{Key="))
        if tags["Project"] != PROJECT or tags["Environment"] != ENVIRONMENT or volumes[volume]["attached"]:
            raise Stop("the snapshot needs the project tags and a detached volume")
        found = f"snap-{len(snapshots) + 1:017x}"
        snapshots[found] = {"volume": volume, "name": tags["Name"], "state": "pending", "content": volumes[volume].get("content")}
        after(world, "snapshot")
        return found + "\n"
    if command == "ec2 create-tags":
        resource, tag = one(arguments, "--resources"), one(arguments, "--tags").removeprefix("Key=Name,Value=")
        row = (volumes if resource.startswith("vol-") else snapshots)[resource]
        world["renamed"] = {resource: row["name"]}
        row["name"] = tag
        after(world, "retag_" + re.sub(r"_[0-9a-f]{8}$", "", tag.removeprefix(f"{PROJECT}_").removesuffix(f"_{ENVIRONMENT}")))
        return ""
    raise Stop(f"the stand-in aws does not know {command}")


def shown(address: str, volume: str, row: World, tainted: bool) -> str:
    """The attributes as ``terraform state show`` prints them, with the mark of a tainted resource in the header."""
    pairs = {"encrypted": "true", "id": f'"{volume}"', "kms_key_id": f'"{row["key"]}"', "snapshot_id": f'"{row["source"] or ""}"'}
    body = "".join(f"    {name:<26} = {value}\n" for name, value in pairs.items())
    return f'# {address}:{" (tainted)" if tainted else ""}\nresource "aws_ebs_volume" "{address.split(".")[1]}" {{\n{body}}}\n'


def terraform(arguments: list[str], world: World) -> str:
    directory, *rest = arguments
    state = world["state"]
    if directory == "-chdir=infra" and rest == ["output", "-raw", "data_key_arn"]:
        return KEY
    if directory != "-chdir=infra/platform":
        raise Stop("the stand-in terraform knows the storage key and the platform state only")
    if rest == ["state", "list"]:
        return "".join(f"{address}\n" for address in ("aws_ecs_cluster.platform", *sorted(state)))
    if rest[:3] == ["state", "show", "-no-color"]:
        return shown(rest[3], state[rest[3]], recorded(world, rest[3]), rest[3] in world["tainted"])
    if rest == ["state", "rm", DATA]:
        forget(world, DATA)
        after(world, "state_rm")
        return f"Removed {DATA}\n"
    if rest[:3] == ["import", "-input=false", DATA]:
        if DATA in state or rest[3] not in world["volumes"]:
            raise Stop("the import needs an absent address and an existing volume")
        state[DATA] = rest[3]
        after(world, "import")
        return "Import successful!\n"
    raise Stop(f"the stand-in terraform does not know {rest}")


def planned_changes(world: World, keyed: bool, snapshot: str | None) -> list[list[Any]]:
    """The change list of the platform stack: what the state lacks, holds under the other key or marks as tainted."""
    volumes, state = world["volumes"], world["state"]
    changes: list[list[Any]] = []
    if DATA not in state:
        changes.append(["create", DATA, snapshot])
    elif DATA in world["tainted"] or (keyed and volumes[state[DATA]]["key"] != KEY):
        raise Stop("Error: Instance cannot be destroyed: aws_ebs_volume.data has lifecycle.prevent_destroy set")
    if SCRATCH not in state or not exists(world, state[SCRATCH]):
        changes.append(["create", SCRATCH, None])
    elif SCRATCH in world["tainted"] or (volumes[state[SCRATCH]]["key"] == KEY) != keyed:
        changes.append(["replace", SCRATCH, None])
    return changes


def wrapper(arguments: list[str], world: World) -> str:
    action = next(index for index, word in enumerate(arguments) if word in ("plan", "apply"))
    options, rest = arguments[:action], arguments[action + 1 :]
    applied = any(recorded(world, address)["key"] == KEY for address in world["state"])
    given, dropped = "--data-key-service" in options, "--drop-data-key-service" in options
    if options[:1] != ["--platform"] or (dropped and (given or not applied)):
        raise Stop("the renderer refuses the options")
    keyed = (given or applied) and not dropped
    snapshot = one(options, "--data-volume-snapshot-id") if "--data-volume-snapshot-id" in options else None
    if arguments[action] == "plan":
        path = Path(rest[rest.index("-out") + 1])
        if not path.is_absolute():
            raise Stop("the saved plan needs an absolute path")
        changes = planned_changes(world, keyed, snapshot)
        world["plan"] = {"options": options, "changes": changes}
        path.write_bytes(PLAN_BYTES)
        after(world, "plan")
        words = {"create": "created", "replace": "replaced"}
        return "".join(f"  # {address} will be {words[kind]}\n" for kind, address, _ in changes) + ("Plan: changes.\n" if changes else "No changes.\n")
    if rest != [str(Path.cwd() / "plans/data_volume_swap/platform.tfplan")] or Path(rest[0]).read_bytes() != PLAN_BYTES:
        raise Stop("the apply names another plan file")
    if options != world["plan"]["options"] or planned_changes(world, keyed, snapshot) != world["plan"]["changes"]:
        raise Stop("the saved plan is stale or was made with other options")
    state, volumes = world["state"], world["volumes"]
    for kind, address, source in world["plan"]["changes"]:
        if kind == "replace":
            if volumes[state[address]]["attached"]:
                raise Stop("VolumeInUse")
            world["held"][address] = recorded(world, address)
            del volumes[state[address]]
            after(world, "apply_scratch_deletion")
            forget(world, address)
            after(world, "apply_scratch")
        elif address in state:
            volumes.pop(state[address], None)
            forget(world, address)
        if source and world["snapshots"][source]["state"] != "completed":
            raise Stop("a volume cannot come from a snapshot that is not completed")
        if source and world["snapshot_decision"] != ALLOWED:
            raise Stop(f"api error UnauthorizedOperation: You are not authorized to perform this operation. {CREATE} on {source}")
        state[address] = new_volume(world, "host_data" if address == DATA else "host_scratch", KEY if keyed else MANAGED_KEY, source)
        if address == DATA:
            volumes[state[address]]["content"] = world["snapshots"][source]["content"] if source else "empty"
            after(world, "apply_data")
    after(world, "apply")
    return "Apply complete! Resources: changed.\n"


def host_session(arguments: list[str], world: World) -> str:
    volumes = world["volumes"]
    if arguments == ["stop"]:
        world["host"] = False
        for row in volumes.values():
            row["attached"] = bool(row.get("elsewhere"))
        after(world, "stop")
        return "host_off_verified\n"
    if arguments != ["start"]:
        raise Stop("host_session takes start or stop")
    boot = {part: [item for item, row in volumes.items() if row["name"] == name_of(part) and exists(world, item)] for part in ("host_data", "host_scratch")}
    if any(len(found) != 1 for found in boot.values()):
        raise Stop(f"boot needs one data and one scratch volume by name, found {boot}")
    world["host"] = True
    for found in boot.values():
        volumes[found[0]]["attached"] = True
    after(world, "start")
    return "services_stable\n"


def python_module(arguments: list[str], world: World) -> str:
    settings = {"aws_profile": PROFILE, "aws_region": REGION, "project_name": PROJECT, "environment": ENVIRONMENT}
    if arguments[:2] == ["-m", "scripts.infrastructure.project_setting"] and len(arguments) == 3:
        return settings[arguments[2]] + "\n"
    if arguments[:2] == ["-m", "scripts.infrastructure.host_session"]:
        return host_session(arguments[2:], world)
    raise Stop(f"the stand-in Python does not know {arguments}")


TOOLS = {"aws": aws, "terraform": terraform, "wrapper": wrapper, "python": python_module}


def main() -> int:
    tool, arguments = sys.argv[1], sys.argv[2:]
    path = Path(os.environ["STAND_IN_WORLD"])
    world = json.loads(path.read_text())
    world["calls"].append(shlex.join([tool, *arguments]))
    try:
        output, code = TOOLS[tool](arguments, world), 0
    except Stop as stopped:
        output, code = "", 1
        sys.stderr.write(f"{stopped}\n")
    path.write_text(json.dumps(world))
    sys.stdout.write(output)
    return code


if __name__ == "__main__":
    sys.exit(main())
