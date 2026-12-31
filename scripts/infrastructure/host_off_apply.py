"""Apply an infrastructure change that needs the project's one host at zero instances: ``plan``, then ``apply`` of exactly that plan.

    .venv/bin/python -m scripts.infrastructure.host_off_apply plan --iam --admin-profile <PROFILE>
    .venv/bin/python -m scripts.infrastructure.host_off_apply plan --platform [--data-key-service <S>]... [--drop-data-key-service <S>]...
    .venv/bin/python -m scripts.infrastructure.host_off_apply apply (--iam | --platform) --digest <64 HEX> [--stop-host] [--stay-off | -- <start arguments>]

``plan`` changes nothing in AWS and never touches the host. It runs ``terraform.sh`` and keeps one record per stack under ``plans/host_off_apply/<stack>/``,
which Git ignores: the wrapper options, the commit, the SHA-256 of the saved plan and the serial and lineage of the state.

``apply`` takes only the plan on record. It stops the host as ``host_session stop`` does, proves that no instance is left, applies the plan through
``terraform.sh``, plans again to see that nothing is left to change, starts the host as ``host_session start`` does (its arguments follow ``--``) and reads
that the host is healthy. ``--stay-off`` ends after the second plan. A failure after the stop leaves the host off, and the message says how to go on. A host
whose health read fails stays on for reading. ``apply.txt``, ``check.txt`` and ``log.txt`` beside the record keep what was seen. No record marks a plan as
applied: the serial of the state has then moved, and the plan is refused. ``terraform.sh`` gets a private copy of the plan that was checked, so another
``plan`` run changes nothing of a running apply.

``--stop-host`` is the operator's statement that no pipeline run is active, because this Mac cannot see an Airflow run. The stop still refuses while a job
task runs.

The command never takes the apply lock, because ``services_apply resolve`` clears a lock only while the services are stable. It reads the lock and the launch
hold, and refuses while either one is set. Limit: that includes the recovery of a services apply that ran before the host had what its services need. The
hold and the lock are then set, so the owner stops the host, applies the stack with ``terraform.sh`` and starts the host by hand.

A platform apply needs both host volumes in the state. When a replacement of the scratch volume was cut and the state lost it, the owner applies the stack with
``terraform.sh`` by hand while the host is off.

What a plan may change stays the matter of ``terraform.sh`` and of the stacks (``prevent_destroy``). Exit codes: 0 done, 1 refused or failed, 2 usage or
configuration.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import shlex
import sys
import tempfile
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from orchestration.ecs_preflight import LAUNCH_HOLD_CLEAR
from scripts.infrastructure.host_launch_settle import active_container_instances, host_group
from scripts.infrastructure.host_session import (
    CODE_SHA256,
    POLL_SECONDS,
    REGISTRATION_SECONDS,
    HostSessionError,
    Session,
    TerminationRequested,
    deferred_signals,
    given_code,
    install_termination_handler,
    open_session,
    write_error,
)
from scripts.infrastructure.host_session import build_parser as host_parser
from scripts.infrastructure.render_platform_config import (
    DATA_VOLUME_MISSING,
    applied_data_key,
    applied_data_key_services,
    data_volume_missing,
    made_up_empty_state,
    root_instances,
    terraform_document,
)
from scripts.infrastructure.render_project_config import REPO_ROOT, ConfigurationError, load_configuration
from scripts.infrastructure.secret_store import RESOLVE_COMMAND, clear_command, shown_holder
from scripts.infrastructure.services_apply import HoldStoreError, ServicesApplyError, Steps, open_steps
from scripts.process import CompletedProcess, LaunchesNotStopped, TimeoutExpired, run_command

FOLDER = REPO_ROOT / "plans" / "host_off_apply"
WRAPPER = "scripts/infrastructure/terraform.sh"
COMMAND = [".venv/bin/python", "-m", "scripts.infrastructure.host_off_apply"]
PLAN_SECONDS = 600  # recorded plans of the services and jobs stacks took 4 to 90 s
APPLY_SECONDS = 3600
ZERO_SECONDS = REGISTRATION_SECONDS  # ECS drops the container instance after the group has none
VOLUME_SECONDS = 3600  # the limit of owner/data_volume_swap.sh
GIT_SECONDS = 60
SHOWN = 12
HOST_VOLUMES = ("data", "scratch")
ON, ZERO = (1, 1, 1), (0, 0, 0)
CHANGE_LINE = re.compile(r"  # |Plan:|No changes|Changes to Outputs:")
COLOR = re.compile(r"\x1b\[[0-9;]*m")
WHILE_ON = f"apply that stack with bash {WRAPPER} while the host runs"
NO_HOST = f"that stack does not touch the host: use bash {WRAPPER}"
SECRETS = "infra/secrets has its own command: python -m scripts.infrastructure.secret_metadata_apply"
OTHER_TOOLS = {
    "--services": WHILE_ON,
    "--jobs": WHILE_ON,
    "--alerts": NO_HOST,
    "--storage": NO_HOST,
    "--secrets": SECRETS,
    "infra/secrets": SECRETS,
    "--data-volume-snapshot-id": "a new data volume from a snapshot has its own command: bash scripts/infrastructure/owner/data_volume_swap.sh",
}
HOST_STATUS = "Run bash scripts/host.sh status."
SAME_AGAIN = "run the same command again"


class UsageError(Exception):
    """The command line names something that this command does not take."""


class Refused(Exception):
    """A check stopped the command. ``way_on`` replaces the way on of the stage when it is given."""

    def __init__(self, message: str, way_on: str = "") -> None:
        super().__init__(message)
        self.way_on = way_on


FAILURES = (
    Refused,
    HostSessionError,
    ServicesApplyError,
    HoldStoreError,
    ConfigurationError,
    TerminationRequested,
    KeyboardInterrupt,
    LaunchesNotStopped,
    TimeoutExpired,
    OSError,
)


@dataclass(frozen=True)
class Record:
    """One saved plan and what it was made on."""

    stack: str
    options: list[str]
    commit: str
    sha256: str
    serial: int
    lineage: str
    planned_at: str


def run_wrapper(arguments: list[str], seconds: int) -> CompletedProcess[str]:
    """``terraform.sh`` in a session of its own, so a Ctrl-C of the terminal never reaches Terraform."""
    return run_command("bash", [WRAPPER, *arguments], cwd=REPO_ROOT, timeout=seconds, own_session=True)


def pulled_state(stack: str) -> dict[str, Any]:
    """The state document of a stack, read with the project profile."""
    settings, _ = load_configuration(REPO_ROOT / ".env")
    return terraform_document(REPO_ROOT / "infra" / stack, ["state", "pull"], settings, f"The {stack} state could not be read.")


def project_data_key() -> str | None:
    """The data key that ``terraform.sh`` compares the platform state with, or None while the project has none."""
    settings, _ = load_configuration(REPO_ROOT / ".env")
    return applied_data_key(settings)


def read_checkout() -> tuple[str, str]:
    """The commit of the checkout, and the uncommitted changes under infra/ as Git lists them."""
    commit = run_command("git", ["rev-parse", "HEAD"], cwd=REPO_ROOT, timeout=GIT_SECONDS)
    changes = run_command("git", ["status", "--porcelain", "--untracked-files=all", "--", "infra"], cwd=REPO_ROOT, timeout=GIT_SECONDS)
    if commit.returncode or changes.returncode:
        raise ConfigurationError("Git could not read the commit and the changes of this checkout.")
    return commit.stdout.strip(), changes.stdout


def host_connection(start: bool) -> Session:
    """The host session; ``start`` also reads what only a start needs."""
    return open_session(reload=start, serial=True, key=start)


@dataclass(frozen=True)
class Outside:
    """What the command reads and runs outside this module."""

    wrapper: Callable[[list[str], int], CompletedProcess[str]] = run_wrapper
    read_state: Callable[[str], dict[str, Any]] = pulled_state
    data_key: Callable[[], str | None] = project_data_key
    checkout: Callable[[], tuple[str, str]] = read_checkout
    session: Callable[[bool], Session] = host_connection
    steps: Callable[[], Steps] = open_steps


def now_text() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def split_drops(options: list[str]) -> tuple[list[str], list[str]]:
    """The wrapper options with no ``--drop-data-key-service``, and the dropped services."""
    kept, dropped = list(options), []
    while "--drop-data-key-service" in kept:
        at = kept.index("--drop-data-key-service")
        dropped.append(kept[at + 1])
        del kept[at : at + 2]
    return kept, dropped


class HostOffApply:
    """One command over one stack. ``changed`` says whether anything was changed, and ``way_on`` how to go on when the present stage fails."""

    def __init__(self, stack: str, outside: Outside, folder: Path, again: str) -> None:
        self.stack, self.outside, self.again = stack, outside, again
        self.folder = folder / stack
        self.plan_file, self.record_file = self.folder / "plan.tfplan", self.folder / "record.json"
        self.changed = False
        self.used: list[tuple[Session, str]] = []  # each host command that was begun, with its session
        self.way_on = f"{SAME_AGAIN.capitalize()} once the cause is gone: {again}"

    def report(self, line: str) -> None:
        """Print a step line and keep it with its time. A closed output stops nothing: the log has the line."""
        self.folder.mkdir(parents=True, exist_ok=True)
        with (self.folder / "log.txt").open("a", encoding="utf-8") as log:
            log.write(f"{now_text()} {line}\n")
        with contextlib.suppress(OSError, ValueError):
            sys.stdout.write(line + "\n")
            sys.stdout.flush()

    def plan_command(self, options: list[str]) -> str:
        shown = shlex.join([*COMMAND, "plan", *options])
        return f"{shown} (leave out a --drop-data-key-service that the state no longer holds)" if split_drops(options)[1] else shown

    def clean_commit(self, way_on: str = "") -> str:
        commit, changes = self.outside.checkout()
        if changes.strip():
            names = ", ".join(line[3:] for line in changes.splitlines())
            raise Refused(f"infra/ has uncommitted changes ({names}).", way_on or f"Commit them or take them out, then {SAME_AGAIN}.")
        return commit

    def state(self) -> tuple[int, str, dict[str, Any]]:
        """The serial, the lineage and the whole document of the state."""
        document = self.outside.read_state(self.stack)
        serial, lineage = document.get("serial"), document.get("lineage")
        if made_up_empty_state(document) or type(serial) is not int or not isinstance(lineage, str):
            raise ConfigurationError(f"The {self.stack} stack has no state with a serial and a lineage.")
        return serial, lineage, document

    def terraform(self, arguments: list[str], seconds: int, name: str, plan: bytes | None = None) -> tuple[int, str]:
        """One call of the wrapper: its exit code and its output, which ``name`` keeps. ``plan`` is given to it as the last argument, in a file of its own that
        ends with the call. A signal is held until Terraform ended, because a killed Terraform can lose what it did and leave its state lock."""
        held: list[str] = []
        with (
            deferred_signals(lambda _, detail: held.append(detail.split(" ", 1)[0])),
            tempfile.TemporaryDirectory(prefix="host_off_apply_") as private,
        ):
            if plan is not None:
                copy = Path(private) / "plan.tfplan"
                copy.write_bytes(plan)
                arguments = [*arguments, str(copy)]
            try:
                result = self.outside.wrapper(arguments, seconds)
            except TimeoutExpired:
                raise Refused(
                    f"terraform.sh passed its deadline of {seconds} s and was stopped. Terraform may have left its state lock: a later plan then names it. "
                    f"The steps are in {self.folder / 'log.txt'}."
                ) from None
            text = COLOR.sub("", result.stdout + result.stderr)
            (self.folder / name).write_text(text, encoding="utf-8")
        if held:
            raise TerminationRequested(f"{held[0]} arrived while Terraform ran; Terraform ended with exit {result.returncode}")
        return result.returncode, text

    def failed_call(self, what: str, code: int, text: str, name: str) -> Refused:
        last = "\n".join(text.strip().splitlines()[-20:])
        return Refused(f"{what} (exit {code}). The output is in {self.folder / name} and ends:\n{last}\n")

    def plan(self, options: list[str]) -> None:
        """Make and record a new plan."""
        commit = self.clean_commit()
        serial, lineage, _ = self.state()
        self.folder.mkdir(parents=True, exist_ok=True)
        for path in (self.record_file, self.plan_file):
            path.unlink(missing_ok=True)
        code, text = self.terraform([*options, "plan", "-no-color", "-detailed-exitcode", "-out", str(self.plan_file)], PLAN_SECONDS, "plan.txt")
        if code == 0 and "No changes" in text:
            self.plan_file.unlink(missing_ok=True)
            self.report(
                f"plan: No changes in {self.stack}. Nothing is to apply, so there is no record. A host that is off starts with bash scripts/host.sh start"
            )
            return
        if code != 2 or not self.plan_file.exists():  # the wrapper itself also exits 2, and then Terraform wrote no plan
            raise self.failed_call("the plan failed", code, text, "plan.txt")
        after = self.state()[:2]
        if after != (serial, lineage):
            raise Refused(f"the state changed while the plan was made (serial {serial} then, {after[0]} now).")
        record = Record(self.stack, options, commit, hashlib.sha256(self.plan_file.read_bytes()).hexdigest(), serial, lineage, now_text())
        part = self.record_file.with_suffix(".part")
        part.write_text(json.dumps(asdict(record), indent=2) + "\n", encoding="utf-8")
        os.replace(part, self.record_file)
        for line in filter(CHANGE_LINE.match, text.splitlines()):
            self.report(line)
        self.report(f"plan: digest {record.sha256}, the whole text is in {self.folder / 'plan.txt'}")
        self.report(f"apply it with: {shlex.join([*COMMAND, 'apply', f'--{self.stack}', '--digest', record.sha256])}")
        self.report("add --stop-host when the host is on and no pipeline run is active, then --stay-off or -- and the arguments of the host start")

    def recorded(self, digest: str) -> tuple[Record, bytes]:
        """The record and the saved plan, when it is the plan of ``digest`` and nothing it was made on has changed."""
        try:
            record = Record(**json.loads(self.record_file.read_text(encoding="utf-8")))
        except (FileNotFoundError, ValueError, TypeError):
            options = "--iam --admin-profile <PROFILE>" if self.stack == "iam" else "--platform"
            raise Refused(f"no plan of {self.stack} is on record.", f"Make one first: {shlex.join(COMMAND)} plan {options}") from None
        plan_again = f"Run plan again: {self.plan_command(record.options)}"
        if record.sha256 != digest:
            raise Refused(
                f"--digest {digest[:SHOWN]} is not the plan on record, {record.sha256[:SHOWN]}, made at {record.planned_at} on commit {record.commit[:SHOWN]}.",
                f"Give the digest of the plan that you reviewed. {plan_again}",
            )
        plan = self.plan_file.read_bytes() if self.plan_file.exists() else b""
        if hashlib.sha256(plan).hexdigest() != digest:
            raise Refused("the saved plan file changed after it was planned.", plan_again)
        commit = self.clean_commit(plan_again)
        if commit != record.commit:
            raise Refused(f"the plan was made at commit {record.commit[:SHOWN]} and the checkout is at {commit[:SHOWN]}.", plan_again)
        serial, lineage, _ = self.state()
        if (serial, lineage) != (record.serial, record.lineage):
            moved = f"serial {record.serial} then, {serial} now" if lineage == record.lineage else "it has another lineage"
            raise Refused(
                f"the state changed after the plan ({moved}).", f'{plan_again}. "No changes" means the apply is complete, a new plan shows what is left.'
            )
        return record, plan

    def host_volumes(self, options: list[str], start_command: str) -> list[str]:
        """The IDs of both host volumes of the platform state."""
        document = self.state()[2]
        found = {name: root_instances(document, "aws_ebs_volume", name) for name in HOST_VOLUMES}
        lost = [f"no {name} volume" for name, instances in found.items() if not instances]
        if data_volume_missing(document):
            raise Refused(f"the platform state holds {' and '.join(lost)} of the host.", DATA_VOLUME_MISSING)
        if lost:
            raise Refused(
                f"the platform state holds {' and '.join(lost)} of the host, and this command does not replace a lost volume.",
                f"Apply the stack by hand with the host off: bash scripts/host.sh stop, then {shlex.join(['bash', WRAPPER, *options])} plan "
                f"-out <absolute path>, the same with apply <absolute path>, then {start_command}",
            )
        return sorted(instance["attributes"]["id"] for instances in found.values() for instance in instances)

    def refuse_held(self) -> None:
        """Refuse while a services apply or a secret write holds the apply lock, and while the launch hold is not clear."""
        steps = self.outside.steps()
        try:
            lock = steps.lock_store.get() if steps.lock_store is not None else None
        except HoldStoreError as error:
            raise Refused(f"the apply lock could not be read ({error}).") from None
        if lock is not None:
            raise Refused(f"the apply lock is set by {shown_holder(lock)}.", f"Wait for its command to end. When that command is gone, {clear_command(lock)}")
        hold = steps.read_hold()
        if hold != LAUNCH_HOLD_CLEAR:
            state = "the launch hold parameter does not exist" if hold is None else "the launch hold is set"
            raise Refused(
                f"{state}.",
                f"Read it with python -m scripts.infrastructure.services_apply status. When no services apply runs, clear it with {RESOLVE_COMMAND}",
            )

    @staticmethod
    def host_counts(session: Session) -> tuple[int, int, int]:
        """The desired capacity, the instances of the group and the active container instances."""
        group = host_group(session)
        return group["DesiredCapacity"], len(group["Instances"]), active_container_instances(session)

    def host_is_on(self, session: Session, stop_host: bool) -> bool:
        """Whether the host has to be stopped. Refuse a host that may not be stopped now and one between states."""
        counts = self.host_counts(session)
        if counts == ZERO:
            return False
        if counts != ON:
            raise Refused(
                f"the host group is between states: desired capacity {counts[0]}, {counts[1]} instance(s), {counts[2]} active container instance(s).",
                f"{HOST_STATUS} Wait until the host is on or off, or run bash scripts/host.sh stop, then {SAME_AGAIN}.",
            )
        if not stop_host:
            raise Refused(
                "the host is on, and this command cannot see an Airflow run from this Mac.",
                f"When no pipeline run is active, run the same command with --stop-host. It still refuses while a job task runs: {self.again} ",
            )
        session.check_no_job_tasks(0)
        return True

    def wait_for_volumes(self, session: Session, volumes: list[str]) -> None:
        def available() -> bool:
            answer = session.call("ec2", "describe-volumes", ["--volume-ids", *volumes])
            states = {item.get("VolumeId"): item.get("State") for item in answer.get("Volumes", [])}
            return all(states.get(volume) == "available" for volume in volumes)

        session.wait("the state available of every host volume", available, VOLUME_SECONDS, POLL_SECONDS)
        session.step("host_volumes_available")

    def apply(self, digest: str, stop_host: bool, start: argparse.Namespace | None, start_command: str) -> None:
        """Apply the plan on record at a host of zero instances; ``start`` holds the arguments of the host start, or None to stay off."""
        record, plan = self.recorded(digest)
        volumes = self.host_volumes(record.options, start_command) if self.stack == "platform" else []
        session = self.connect(start is not None)
        self.refuse_held()
        if self.host_is_on(session, stop_host):
            self.changed = True
            self.way_on = f"{HOST_STATUS} When the host is not off, run bash scripts/host.sh stop. Then {SAME_AGAIN}: {self.again}"
            self.used.append((session, "stop"))
            session.stop()
        self.changed = True
        self.way_on = f"The host stays off. Correct the cause and {SAME_AGAIN}: {self.again} (or start the host with {start_command})"
        if session.interrupted:  # the host stop holds a signal until the host is off, and then ends without an error
            raise TerminationRequested("a signal arrived during the host stop")
        if volumes:
            self.wait_for_volumes(session, volumes)
        zero = "a host with no instance and no active container instance"
        session.wait(zero, lambda: self.host_counts(session) == ZERO, ZERO_SECONDS, POLL_SECONDS)
        self.way_on = (
            f"The host stays off. Run plan again: {self.plan_command(record.options)}. A new plan shows what is left. "
            f'"No changes" means the apply is complete: start the host with {start_command}'
        )
        self.report(f"apply: started with a deadline of {APPLY_SECONDS} s; a signal waits for its end")
        code, text = self.terraform([*record.options, "apply"], APPLY_SECONDS, "apply.txt", plan)
        if code:
            raise self.failed_call("the apply failed", code, text, "apply.txt")
        kept, dropped = split_drops(record.options)
        if dropped:  # a plan without the drops keeps what the state still holds, so it would show no change
            left = set(dropped) & set(applied_data_key_services(self.state()[2], self.outside.data_key()))
            if left:
                raise Refused(f"the apply ended, and services that it drops are still on the data key: {', '.join(sorted(left))}.")
        code, text = self.terraform([*kept, "plan", "-no-color", "-detailed-exitcode"], PLAN_SECONDS, "check.txt")
        if code or "No changes" not in text:
            raise self.failed_call("the plan after the apply still shows changes or failed", code, text, "check.txt")
        self.report("apply: complete, a second plan shows No changes")
        if start is None:
            self.report(f"the host stays off. Start it with: {start_command}")
            return
        self.way_on = f"The apply is complete. {HOST_STATUS} When the host is off, start it with {start_command}"
        session = self.connect(True)
        self.used.append((session, "start"))
        session.start(start.keep_on, code=given_code(start), catalog_recovery=start.catalog_recovery, new_databases=start.new_databases)
        self.way_on = f"The apply is complete and the host is left on for reading. {HOST_STATUS}"
        self.confirm_health(session)
        self.report("done: the change is applied and the host is healthy")

    def connect(self, start: bool) -> Session:
        session = self.outside.session(start)
        session.report = self.report
        return session

    def confirm_health(self, session: Session) -> None:
        """One read of the host after its start: one instance on the template version of the group, and every service at its desired count."""
        status, group = session.status(), host_group(session)
        problems = [f"service {name} is absent" for name in status["absent_services"]]
        counts = (status["desired_capacity"], status["group_instances"], status["active_container_instances"])
        if counts != ON:
            problems.append(f"desired capacity {counts[0]}, {counts[1]} instance(s), {counts[2]} active container instance(s)")
        for name, service in status["services"].items():
            if service["running"] != service["desired"] or service["pending"]:
                problems.append(f"service {name} runs {service['running']} of {service['desired']} task(s), {service['pending']} pending")
        wanted = group.get("LaunchTemplate", {}).get("Version")
        versions = [instance.get("LaunchTemplate", {}).get("Version") for instance in group["Instances"]]
        if group["DesiredCapacity"] != 1 or wanted is None or versions != [wanted]:
            problems.append(
                f"the group has desired capacity {group['DesiredCapacity']} and {len(versions)} instance(s) of launch template version {versions}, "
                f"not one of version {wanted}"
            )
        if problems:
            raise Refused(f"the host is not healthy: {'; '.join(problems)}.")
        self.report(f"host_healthy: one instance on launch template version {wanted}, {len(status['services'])} service(s) at their desired count")


def digest_text(text: str) -> str:
    if not CODE_SHA256.fullmatch(text):
        raise argparse.ArgumentTypeError("the digest is the 64 lowercase hex characters that plan printed")
    return text


def build_parser() -> argparse.ArgumentParser:
    """The command line without the start arguments, which follow ``--``."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter, allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("plan", help="make and record a plan; changes nothing in AWS", allow_abbrev=False)
    apply = commands.add_parser("apply", help="apply the recorded plan at a host of zero instances", allow_abbrev=False)
    for command in (plan, apply):
        stacks = command.add_mutually_exclusive_group(required=True)
        for stack in ("iam", "platform"):
            stacks.add_argument(f"--{stack}", dest="stack", action="store_const", const=stack)
    plan.add_argument("--admin-profile", help="the administrator profile of --iam")
    plan.add_argument("--data-key-service", action="append", default=[], help="a service that --platform puts on the data key")
    plan.add_argument("--drop-data-key-service", action="append", default=[], help="a service that --platform takes off the data key")
    apply.add_argument("--digest", type=digest_text, required=True, help="the digest that plan printed")
    apply.add_argument("--stop-host", action="store_true", help="stop a host that is on: your statement that no pipeline run is active")
    apply.add_argument("--stay-off", action="store_true", help="leave the host off after the apply")
    return parser


def wrapper_options(arguments: argparse.Namespace) -> list[str]:
    """The options that ``terraform.sh`` gets for a plan and for its apply."""
    key = [("--data-key-service", name) for name in arguments.data_key_service] + [
        ("--drop-data-key-service", name) for name in arguments.drop_data_key_service
    ]
    if arguments.stack == "platform":
        if arguments.admin_profile:
            raise UsageError("--admin-profile belongs to --iam")
        return ["--platform", *(word for pair in key for word in pair)]
    if key:
        raise UsageError("the data key services belong to --platform")
    if not arguments.admin_profile:
        raise UsageError("--iam needs --admin-profile")
    return ["--iam", "--admin-profile", arguments.admin_profile]


def start_arguments(words: list[str]) -> argparse.Namespace:
    """The arguments after ``--``, read by the parser of ``host_session start``."""
    start = host_parser().parse_args(["start", *words])
    given_code(start)
    return start


def parse(argv: list[str]) -> tuple[argparse.Namespace, list[str] | None]:
    """The arguments and the words after ``--`` (None without it). What another tool does is refused with the name of that tool."""
    at = argv.index("--") if "--" in argv else len(argv)
    own, start = argv[:at], argv[at + 1 :] if "--" in argv else None
    for word in own:
        if word.split("=", 1)[0] in OTHER_TOOLS:
            raise UsageError(f"{word}: {OTHER_TOOLS[word.split('=', 1)[0]]}")
    arguments, unknown = build_parser().parse_known_args(own)
    if unknown:
        raise UsageError(f"{' '.join(unknown)}: this command plans and applies a whole stack. Any other argument, -target included, is for bash {WRAPPER}")
    if start is not None and (arguments.command == "plan" or arguments.stay_off):
        raise UsageError("arguments of the host start follow -- of an apply without --stay-off")
    return arguments, start


def main(argv: list[str] | None = None, outside: Outside | None = None, folder: Path | None = None) -> int:
    """Run one command and return 0 when it is done, 1 when it was refused or failed and 2 for a usage or configuration error."""
    words = sys.argv[1:] if argv is None else argv
    try:
        arguments, start_words = parse(words)
        options = wrapper_options(arguments) if arguments.command == "plan" else []
        start = None if arguments.command == "plan" or arguments.stay_off else start_arguments(start_words or [])
    except (UsageError, HostSessionError) as error:
        write_error(f"usage: {error}\n")
        return 2
    run = HostOffApply(arguments.stack, outside or Outside(), folder or FOLDER, shlex.join([*COMMAND, *words]))
    restore, code = install_termination_handler(), 0
    try:
        try:
            if arguments.command == "plan":
                run.plan(options)
            else:
                run.apply(arguments.digest, arguments.stop_host, start, shlex.join(["bash", "scripts/host.sh", "start", *(start_words or [])]))
        except FAILURES as error:
            cause = str(error) if isinstance(error, Refused) else f"{type(error).__name__} {error}".strip() + "."
            way_on = getattr(error, "way_on", "") or run.way_on
            state = "failed" if run.changed else "refused"
            write_error(f"{arguments.command} {state}: {cause} {'' if run.changed else 'Nothing was changed. '}{way_on.strip()}\n")
            if isinstance(error, (TerminationRequested, KeyboardInterrupt)):
                return 1
            code = 2 if isinstance(error, ConfigurationError) and not run.changed else 1
        for session, command in run.used:
            session.explain_failures(command)
    finally:
        restore()
    return code


if __name__ == "__main__":
    # ``python -m`` loads this file as ``__main__``. Run the package copy, so that every module shares one set of classes.
    from scripts.infrastructure.host_off_apply import main as packaged_main

    raise SystemExit(packaged_main())
