"""The outside world of ``host_off_apply`` for its offline end-to-end cases: the AWS stand-in of ``host_session`` with what this command reads as well, and
fakes of Terraform, of its state and of the Git checkout. Nothing leaves the machine, and time is virtual.

``ApplyHost`` adds the launch hold and the apply lock (Parameter Store), the two host volumes and the launch template versions to ``StandInHost``.
``Stacks`` stands for ``terraform.sh``, the state of each stack and the checkout. ``install`` puts both under the real command line in a child process: it
runs from a ``sitecustomize.py`` before the command loads, so this module imports nothing of the commands at its top.
"""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable
from itertools import pairwise
from pathlib import Path
from typing import Any

from scripts.infrastructure import host_session_stand_in as stand_in
from scripts.process import CompletedProcess, TimeoutExpired

PROJECT_NAME = "stand_in"
HOLD = f"/{PROJECT_NAME}/host_launch_hold"
LOCK = f"/{PROJECT_NAME}/services_apply_lock"
LOCK_HOLDER = "stand-in-mac:4242:20261230T010203Z:0a1b2c3d"
KEY = stand_in.STAND_IN_DATA_KEY
VOLUMES = {"data": "vol-0stand1in1data", "scratch": "vol-0stand1in1scratch"}
LINEAGE = "0f0e0d0c-stand-in-lineage"
COMMIT = "c0ffee" + "0" * 34
WORK = "HOST_OFF_APPLY_WORK"
CHANGE_LINES = {
    "iam": ("  # aws_launch_template.host will be updated in-place", "Plan: 0 to add, 1 to change, 0 to destroy."),
    "platform": ("  # aws_ebs_volume.scratch must be replaced", "Plan: 1 to add, 0 to change, 1 to destroy."),
}
NO_CHANGES = "No changes. Your infrastructure matches the configuration."
BASH = """#!/bin/sh
# Stands for terraform.sh in the child process: the plan is the text of its file, and an apply leaves a mark that the state read finds.
printf '%s\\n' "$*" >> "$HOST_OFF_APPLY_WORK/calls"
case "$*" in
  *" apply "*) : > "$HOST_OFF_APPLY_WORK/applied"; printf 'Apply complete!\\n'; exit 0 ;;
esac
if [ -e "$HOST_OFF_APPLY_WORK/applied" ]; then printf 'No changes.\\n'; exit 0; fi
for last; do :; done
case "$last" in /*) printf 'a plan' > "$last" ;; esac
printf 'Plan: 0 to add, 1 to change, 0 to destroy.\\n'
exit 2
"""
GIT = f"""#!/bin/sh
case "$*" in *rev-parse*) printf '{COMMIT}\\n' ;; esac
"""


class ApplyHost(stand_in.StandInHost):
    """``StandInHost`` with the hold, the lock, the volumes and the launch template versions. More ``faults``: ``stuck_volume`` (the data volume stays in use),
    ``late_volume:<n>`` (a volume is available n virtual seconds after the instance ended), ``stuck_container_instance`` (ECS lists the container instance as
    ACTIVE after the instance ended), ``old_template`` (a new instance has an earlier template version than its group) and ``lost_service`` (after the start,
    one service runs no task)."""

    def __init__(self, *arguments: Any, **fields: Any) -> None:
        super().__init__(*arguments, **fields)
        self.parameters = {HOLD: "clear"}
        self.template, self.instance_template = 9, 9
        self.ended_at, self.asked_on_at = -1e9, 0.0
        self.before_call: Callable[[], None] = lambda: None
        self.handlers[("ssm", "get-parameter")] = self.ssm_get_parameter
        self.handlers[("ec2", "describe-volumes")] = self.ec2_describe_volumes

    def runner(self, argv: list[str], **kwargs: Any) -> CompletedProcess[str]:
        self.before_call()
        ended = super().runner(argv, **kwargs)
        self.log[-1]["answer"] = json.loads(ended.stdout) if ended.stdout else {}
        return ended

    def ssm_get_parameter(self, options: dict[str, list[str]]) -> dict[str, Any]:
        name = options["--name"][0]
        if name not in self.parameters:
            raise stand_in.StandInError("ParameterNotFound")
        return {"Parameter": {"Name": name, "Type": "String", "Value": self.parameters[name]}}

    def ec2_describe_volumes(self, options: dict[str, list[str]]) -> dict[str, Any]:
        delay = next((int(fault.split(":")[1]) for fault in self.faults if fault.startswith("late_volume:")), 0)
        used = self.instance_up_at is not None or self.now < self.ended_at + delay
        states = {volume: "in-use" if used or (name == "data" and "stuck_volume" in self.faults) else "available" for name, volume in VOLUMES.items()}
        return {"Volumes": [{"VolumeId": volume, "State": states[volume]} for volume in options["--volume-ids"]]}

    def advance(self, seconds: float) -> None:
        ending = self.terminate_at
        super().advance(seconds)
        if ending is not None and self.terminate_at is None:
            self.ended_at = ending

    def autoscaling_set_desired_capacity(self, options: dict[str, list[str]]) -> dict[str, Any]:
        if options["--desired-capacity"] == ["1"] and self.instance_up_at is None:
            self.asked_on_at = self.now
            self.instance_template = self.template - ("old_template" in self.faults)
        return super().autoscaling_set_desired_capacity(options)

    def autoscaling_describe_auto_scaling_groups(self, options: dict[str, list[str]]) -> dict[str, Any]:
        answer = super().autoscaling_describe_auto_scaling_groups(options)
        group = answer["AutoScalingGroups"][0]
        group["LaunchTemplate"] = {"LaunchTemplateId": "lt-0stand1in", "LaunchTemplateName": "stand-in", "Version": str(self.template)}
        for instance in group["Instances"]:
            instance["LaunchTemplate"] = {**group["LaunchTemplate"], "Version": str(self.instance_template)}
        return answer

    def ecs_list_container_instances(self, options: dict[str, list[str]]) -> dict[str, Any]:
        if "stuck_container_instance" in self.faults:
            return {"containerInstanceArns": [stand_in.ACCOUNT_MARK + "container-instance/one"]}
        return super().ecs_list_container_instances(options)

    def ecs_describe_services(self, options: dict[str, list[str]]) -> dict[str, Any]:
        answer = super().ecs_describe_services(options)
        reloads = [task for task in self.tasks.values() if task["key"] == "online_reload" and task["started"] > self.asked_on_at]
        reloaded = any(task["status"] == "STOPPED" for task in reloads)
        for service in answer["services"]:
            if "lost_service" in self.faults and reloaded and service["serviceName"] == stand_in.SERVICES["polaris"]:
                service["runningCount"] = 0
        return answer


def platform_resources(volumes: dict[str, str], keyed: set[str]) -> list[dict[str, Any]]:
    """The resources of a platform state: the host volumes and two log groups, with the key that each service of ``keyed`` has."""

    def managed(kind: str, name: str, service: str, **attributes: str) -> dict[str, Any]:
        key = KEY if service in keyed else "another key"
        return {"mode": "managed", "type": kind, "name": name, "instances": [{"attributes": {**attributes, "kms_key_id": key}}]}

    groups = [managed("aws_cloudwatch_log_group", name, "logs") for name in ("services", "jobs")]
    return [*(managed("aws_ebs_volume", name, "volumes", id=volume) for name, volume in volumes.items()), *groups]


class Stacks:
    """Terraform behind ``terraform.sh``, the state of each stack and the checkout. A plan holds the serial that it was made on, and an apply refuses another
    one as Terraform does. ``changes`` counts the applies that a stack still needs. ``volumes`` are the host volumes of the platform state and ``keyed`` the
    services that it holds on the data key. Which services a platform call selects is decided by the wrapper's own code. ``faults``:

    - ``apply_fails`` (one apply changes a part and exits 1), ``apply_hangs`` (one apply passes its deadline),
    - ``scratch_lost`` (one apply deletes the scratch volume and exits 1 before it makes the new one), ``drop_left`` (one apply exits 0 and leaves the
      dropped services on the data key),
    - ``changes_left`` (one apply exits 0 and leaves a change), ``plan_fails`` (exit 1, with the file of an errored plan),
    - ``wrapper_refuses`` (the wrapper's own exit 2, with no plan file) and ``state_moves`` (another apply moves the state while the plan is made).
    """

    def __init__(self, host: ApplyHost, faults: set[str] | None = None) -> None:
        self.host, self.faults = host, set(faults or ())
        self.commit, self.dirty = COMMIT, ""
        self.serials = {"iam": 423, "platform": 88}
        self.changes = {"iam": 1, "platform": 1}
        self.volumes, self.keyed, self.plans = dict(VOLUMES), {"logs", "volumes"}, 0
        self.calls: list[dict[str, Any]] = []
        self.before_call: Callable[[], None] = lambda: None

    def checkout(self) -> tuple[str, str]:
        return self.commit, self.dirty

    def read_state(self, stack: str) -> dict[str, Any]:
        return {"serial": self.serials[stack], "lineage": LINEAGE, "resources": platform_resources(self.volumes, self.keyed) if stack == "platform" else []}

    def selected(self, arguments: list[str]) -> set[str]:
        """The data key services of a platform call, by the renderer that ``terraform.sh`` runs. It refuses with ``ConfigurationError``."""
        from scripts.infrastructure.render_platform_config import applied_data_key_services, platform_selection

        given, dropped = ([value for flag, value in pairwise(arguments) if flag == name] for name in ("--data-key-service", "--drop-data-key-service"))
        return set(platform_selection(given, dropped, applied_data_key_services(self.read_state("platform"), KEY)))

    def once(self, fault: str) -> bool:
        """True the first time that the fault is asked for."""
        present = fault in self.faults
        self.faults.discard(fault)
        return present

    def wrapper(self, arguments: list[str], seconds: int) -> CompletedProcess[str]:
        from scripts.infrastructure.render_project_config import ConfigurationError

        call = {"arguments": arguments, "seconds": seconds, "at": len(self.host.log)}
        self.calls.append(call)
        self.before_call()
        stack = arguments[0].removeprefix("--")
        action = next(word for word in arguments if word in ("plan", "apply"))
        try:
            keyed = self.selected(arguments) if stack == "platform" else self.keyed
        except ConfigurationError as error:
            return CompletedProcess(["bash", *arguments], 2, "", f"{error}\n")
        code, text = self.plan(stack, arguments, keyed) if action == "plan" else self.apply(stack, call, keyed)
        return CompletedProcess(["bash", *arguments], code, text, "")

    def plan(self, stack: str, arguments: list[str], keyed: set[str]) -> tuple[int, str]:
        if "wrapper_refuses" in self.faults:
            return 2, "Unset TF_CLI_ARGS; pass Terraform options explicitly and set project inputs only in .env.\n"
        if "plan_fails" in self.faults:
            Path(arguments[arguments.index("-out") + 1]).write_text("an errored plan", encoding="utf-8")
            return 1, "Error: the provider refused the plan\n"
        text = f"{stack} state: refreshing\n"
        if not self.changes[stack] and keyed == self.keyed:
            return 0, f"{text}\n{NO_CHANGES}\n"
        if "-out" in arguments:
            self.plans += 1
            Path(arguments[arguments.index("-out") + 1]).write_text(f"{stack} plan of serial {self.serials[stack]}, number {self.plans}", encoding="utf-8")
        if self.once("state_moves"):
            self.serials[stack] += 1
        return 2, text + "\n".join(CHANGE_LINES[stack]) + "\n"

    def apply(self, stack: str, call: dict[str, Any], keyed: set[str]) -> tuple[int, str]:
        plan = Path(call["arguments"][-1]).read_bytes()
        call["sha256"] = hashlib.sha256(plan).hexdigest()
        if not plan.startswith(f"{stack} plan of serial {self.serials[stack]},".encode()):
            return 1, "Error: Saved plan is stale\n"
        self.serials[stack] += 1
        if self.once("apply_hangs"):
            raise TimeoutExpired(["bash", *call["arguments"]], call["seconds"])
        if self.once("apply_fails"):
            return 1, "\x1b[31mError: the provider refused one change\x1b[0m\n"
        if self.once("scratch_lost"):
            del self.volumes["scratch"]
            return 1, "Error: the provider refused the new volume\n"
        if self.once("changes_left"):
            return 0, "Apply complete! Resources: 0 added, 1 changed, 0 destroyed.\n"
        self.changes[stack] = max(self.changes[stack] - 1, 0)
        self.volumes = dict(VOLUMES)
        self.keyed = self.keyed | keyed if self.once("drop_left") else keyed
        if stack == "iam":
            self.host.template += 1
        return 0, "\x1b[32mApply complete! Resources: 0 added, 1 changed, 0 destroyed.\x1b[0m\n"


def programs(folder: Path) -> str:
    """Write the ``bash`` and ``git`` of the child process and answer the PATH that finds them first."""
    for name, text in (("bash", BASH), ("git", GIT)):
        (folder / name).write_text(text, encoding="utf-8")
        (folder / name).chmod(0o755)
    return f"{folder}{os.pathsep}{os.environ['PATH']}"


def install() -> None:
    """Set the child process up: the AWS stand-in of the host session cases with ``ApplyHost`` as its host, the state read and the record folder."""
    from unittest import mock

    from scripts.infrastructure import host_session_entry_stand_in as entry

    work = Path(os.environ[WORK])
    mock.patch.object(stand_in, "StandInHost", ApplyHost).start()
    entry.install()
    from scripts.infrastructure import render_platform_config

    outputs = render_platform_config.terraform_document

    def document(directory: Path, arguments: list[str], *rest: Any, **options: Any) -> dict[str, Any]:
        if arguments != ["state", "pull"]:
            return outputs(directory, arguments, *rest, **options)
        resources = platform_resources(VOLUMES, {"logs"}) if directory.name == "platform" else []
        return {"serial": 5 + (work / "applied").exists(), "lineage": LINEAGE, "resources": resources}

    mock.patch.object(render_platform_config, "terraform_document", document).start()
    mock.patch.object(render_platform_config, "storage_data_key_arn", lambda *_: KEY).start()
    from scripts.infrastructure import host_off_apply

    mock.patch.object(host_off_apply, "FOLDER", work / "records").start()
