"""List and stop the project's job tasks before the host is stopped (``list`` and ``stop``) and prove that one task still writes its log (``log-check``).

Run from the repository root: ``.venv/bin/python -m scripts.infrastructure.aws_tasks list``. The profile and region come from ``.env`` through
``load_configuration``, the cluster from the platform Terraform output. Only tasks of the families ``<project>_job_*_host_<environment>`` are listed or stopped;
service tasks, one-shot tasks and tasks of other projects are never touched. The family comes from the task definition, and a task whose ECS group and task
definition disagree, or whose family is no valid task definition family, is refused. A writer task (family ``<project>_job_write_*_host_<environment>``) is
stopped only when the owner names its ID suffix with ``--confirm-writer-stop``. A task that is already stopping (desired status STOPPED, not yet STOPPED)
counts as running.

``log-check`` is read only. It names one task, the one that the launch record of ``--run-id`` and ``--job`` holds or the one running task of ``--service``, and
reads that task's own log streams, which its registered task definition gives. It exits 0 only when it read at least one event that CloudWatch received at or
after ``--after``.

Every call and wait ends at one deadline and fails visibly. Output shows only the family and the last 8 characters of the task ID, never an
ARN, an account ID or a provider reason; a family that holds a 12-digit number is shown as unnamed, and so is such a number in the line of a failure.
"""

from __future__ import annotations

import argparse
import contextlib
import re
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, NoReturn

from orchestration.ecs_adapter import FamilyNames
from orchestration.ecs_launch import JOB, RUN_ID, LaunchError, S3LaunchStore, launch_record_prefix
from scripts.acquisition.s3_store import AwsCli
from scripts.infrastructure.host_launch_settle import TASK_ARN, CliS3Client, is_int, is_token, matches, validated
from scripts.infrastructure.host_session import Clock, HostSessionError, Session, TerminationRequested, install_termination_handler, load_names
from scripts.infrastructure.render_project_config import REPO_ROOT, ConfigurationError, load_configuration

CLEANUP_SECONDS = 120
STOP_GRACE_SECONDS = 90
STOP_POLL_SECONDS = 5
DESCRIBE_LIMIT = 100
MAX_PAGES = 50
SUFFIX_LENGTH = 8
GROUP_PREFIX = "family:"
WRITER_MARK = "write_"
STOP_REASON = "aws_tasks stop"
WRITER_STOP_REASON = "aws_tasks stop: owner confirmed writer stop"
MISSING = "MISSING"
STOPPED = "STOPPED"
DESIRED_STATUSES = ("RUNNING", "STOPPED")
SUFFIX_FORM = re.compile(r"[0-9a-f]{8}")
FAMILY_FORM = re.compile(r"[A-Za-z0-9_-]{1,255}")
UNNAMED = "unnamed"
ACCOUNT_DIGITS = re.compile(r"[0-9]{12}")
REPEATED_WORD = re.compile(r"(invalid choice|ignored explicit argument|ambiguous option).*", re.DOTALL)  # the argparse errors that end in the word given
LOG_DRIVER = "awslogs"
UTC_FORM = "%Y-%m-%dT%H:%M:%SZ"


@dataclass(frozen=True)
class JobTask:
    """One running job task: its ARN stays inside the process, the output shows the family and the ID suffix."""

    arn: str
    family: str
    writer: bool
    mismatch: bool = False
    started_at: float | None = None
    malformed: bool = False

    @property
    def suffix(self) -> str:
        return self.arn.rsplit("/", 1)[-1][-SUFFIX_LENGTH:]


def started_epoch(value: object) -> float | None:
    """The start time of a described task as epoch seconds: the AWS CLI shows ``startedAt`` as an ISO string with an offset or as a number. A task that has
    not started (no value) and a value that is neither answer None."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        return float(value)
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value).timestamp()
        except ValueError:
            return None
    return None


class TaskCleanup:
    """The job tasks of one project and environment in the project cluster, and the log check of one task."""

    def __init__(self, session: Session, names: FamilyNames, started: float | None = None) -> None:
        """``started`` is the clock time at which the command began, before its setup lookups, and the cleanup deadline counts from it.
        When absent, the deadline counts from the start of each cleanup command."""
        self.session, self.names, self.started = session, names, started

    @contextlib.contextmanager
    def bounded(self) -> Iterator[float]:
        """Run one command under the cleanup deadline, which counts from the start of the command and includes its setup lookups.
        Each call gets the time that remains and no call starts after it. The value is the clock time of the deadline."""
        outer = self.session.deadline
        begin = self.session.clock.now() if self.started is None else self.started
        self.session.deadline = begin + CLEANUP_SECONDS
        try:
            yield begin + CLEANUP_SECONDS
        finally:
            self.session.deadline = outer

    def grace(self) -> int:
        """The seconds to wait for STOPPED: the stop grace, cut to the time left under the cleanup deadline so that no wait outlives it."""
        deadline = self.session.deadline
        left = STOP_GRACE_SECONDS if deadline is None else min(STOP_GRACE_SECONDS, int(deadline - self.session.clock.now()))
        return max(left, 1)

    def page_arns(self) -> list[str]:
        """Every task ARN of the cluster with either desired status, each without duplicates: the pages are followed by their tokens, a repeated token or
        too many pages fails. A task that was told to stop but still runs only shows under desired status STOPPED."""
        arns: dict[str, None] = {}
        for desired in DESIRED_STATUSES:
            arns |= dict.fromkeys(self.page_status(desired))
        return list(arns)

    def page_status(self, desired: str) -> list[str]:
        """The task ARNs with one desired status."""
        arns: list[str] = []
        seen: set[str] = set()
        token: str | None = None
        for _ in range(MAX_PAGES):
            arguments = ["--cluster", self.session.names.cluster, "--desired-status", desired, "--no-paginate"]
            page = self.session.call("ecs", "list-tasks", [*arguments, "--next-token", token] if token else arguments)
            arns += page.get("taskArns", [])
            token = page.get("nextToken")
            if not token:
                return arns
            if token in seen:
                raise HostSessionError("list-tasks repeated a page token")
            seen.add(token)
        raise HostSessionError(f"list-tasks has more than {MAX_PAGES} pages")

    def describe(self, arns: list[str]) -> list[dict[str, Any]]:
        """The described tasks, in chunks; a task that is already gone (MISSING) is dropped and any other failure raises."""
        found: list[dict[str, Any]] = []
        for start in range(0, len(arns), DESCRIBE_LIMIT):
            described = self.session.call("ecs", "describe-tasks", ["--cluster", self.session.names.cluster, "--tasks", *arns[start : start + DESCRIBE_LIMIT]])
            if any(failure.get("reason") != MISSING for failure in described.get("failures", [])):
                raise HostSessionError("describe-tasks reported failures")
            found += described.get("tasks", [])
        return found

    def discover(self) -> list[JobTask]:
        """The tasks of the project's job families that are not STOPPED. The family comes from the task definition; a task whose group names another
        family, or whose definition is absent, is marked as a mismatch and is never stopped."""
        tasks: list[JobTask] = []
        for item in self.describe(self.page_arns()):
            group, definition = item.get("group"), item.get("taskDefinitionArn")
            grouped = group.removeprefix(GROUP_PREFIX) if isinstance(group, str) and group.startswith(GROUP_PREFIX) else None
            defined = definition.rsplit("/", 1)[-1].rsplit(":", 1)[0] if isinstance(definition, str) and "/" in definition else None
            ours = [family for family in (grouped, defined) if family is not None and self.names.job_of(family) is not None]
            if not ours or item.get("lastStatus") == STOPPED:
                continue
            family = ours[-1]
            malformed = not FAMILY_FORM.fullmatch(family)
            shown = UNNAMED if malformed or ACCOUNT_DIGITS.search(family) else family
            writer = str(self.names.job_of(family)).startswith(WRITER_MARK)
            started = started_epoch(item.get("startedAt"))
            tasks.append(JobTask(str(item["taskArn"]), shown, writer, started_at=started, mismatch=grouped != defined, malformed=malformed))
        return tasks

    def not_stopped(self, tasks: list[JobTask]) -> list[JobTask]:
        """The tasks that ECS does not describe as STOPPED; a task it no longer finds is not confirmed."""
        states = {str(item.get("taskArn")): item.get("lastStatus") for item in self.describe([task.arn for task in tasks])}
        return [task for task in tasks if states.get(task.arn) != STOPPED]

    def list_tasks(self) -> list[JobTask]:
        """Report every running job task, read only."""
        with self.bounded():
            tasks = self.discover()
        for task in tasks:
            self.session.step(
                "task",
                f"{task.family} {task.suffix}"
                + (" (writer)" if task.writer else "")
                + (" (group and task definition differ)" if task.mismatch else "")
                + (" (no valid task definition family)" if task.malformed else ""),
            )
        self.session.step("tasks", f"{len(tasks)} job task(s) running" if tasks else "no job task is running")
        return tasks

    def stop(self, confirmed: frozenset[str]) -> None:
        """Stop every running job task and wait for STOPPED; a writer needs its suffix in ``confirmed``. Any task left running fails the command."""
        problems: list[str] = []
        with self.bounded():
            tasks = self.discover()
            if not tasks:
                self.session.step("tasks", "no job task is running")
            sent: list[JobTask] = []
            failed: dict[JobTask, str] = {}
            for task in tasks:
                if task.mismatch:
                    problems.append(f"{task.family} {task.suffix} not stopped: its group and its task definition differ")
                    continue
                if task.malformed:
                    problems.append(f"{task.family} {task.suffix} not stopped: its family is no valid task definition family")
                    continue
                if task.writer and task.suffix not in confirmed:
                    problems.append(
                        f"writer {task.family} {task.suffix} not stopped: its intent may be open; to stop it add --confirm-writer-stop {task.suffix}"
                    )
                    continue
                reason = WRITER_STOP_REASON if task.writer else STOP_REASON
                try:
                    self.session.call("ecs", "stop-task", ["--cluster", self.session.names.cluster, "--task", task.arn, "--reason", reason])
                except HostSessionError as error:
                    failed[task] = str(error)
                sent.append(task)
            problems += [
                f"confirmation {value} matches no running writer"
                for value in sorted(confirmed - {task.suffix for task in tasks if task.writer and not task.mismatch and not task.malformed})
            ]
            if sent:
                try:
                    self.session.wait("the job tasks to stop", lambda: not self.not_stopped(sent), self.grace(), STOP_POLL_SECONDS)
                    left: list[JobTask] = []
                except HostSessionError as error:
                    problems.append(str(error))
                    left = sent
                    with contextlib.suppress(HostSessionError):
                        left = self.not_stopped(sent)
                problems += [
                    f"{task.family} {task.suffix} " + (f"stop call failed ({failed[task]}) and " if task in failed else "") + "not STOPPED" for task in left
                ]
                for task in sent:
                    if task not in left:
                        self.session.step("stopped", f"{task.family} {task.suffix}")
                        if task.writer:
                            self.session.step(
                                "writer_stopped",
                                f"{task.family} {task.suffix}; the layer stays in recovery hold until complete runs from the terminal observation",
                            )
        if problems:
            raise HostSessionError("stop incomplete: " + "; ".join(problems))

    def launched_task(self, run_id: str, job: str) -> str:
        """The ARN of the task that the run launched for the job, from the started record of the run's claim: no task list is read."""
        try:
            store = S3LaunchStore(CliS3Client(self.session), self.session.names.code_record_bucket, launch_record_prefix())
            asked = {"run_id": run_id, "job": job}
            claim = store.run_record(run_id, job, "claim")
            if claim is not None and not (asked | {"event": "claim"}).items() <= claim.items():
                raise HostSessionError(f"the claim record of {job} for run {run_id} belongs to another launch")
            started = None if claim is None else store.get(store.key_of(run_id, job, claim["attempt"], "started"))
        except LaunchError as error:
            raise HostSessionError(f"the launch records cannot be read ({error})") from None
        if claim is None:
            raise HostSessionError(f"no launch of {job} is recorded for run {run_id}")
        if started is None:
            raise HostSessionError(f"the launch of {job} for run {run_id} has no started record")
        if not (asked | {"event": "started", "attempt": claim["attempt"]}).items() <= started.items():
            raise HostSessionError(f"the started record of {job} for run {run_id} belongs to another launch")
        arn = started.get("task_arn")
        if not matches(TASK_ARN)(arn):
            raise HostSessionError(f"the started record of {job} for run {run_id} names no valid task")
        return str(arn)

    def service_task(self, service: str) -> str:
        """The ARN of the one running task of a service."""
        options = ["--cluster", self.session.names.cluster, "--service-name", self.session.names.services[service], "--desired-status", "RUNNING"]
        page = validated(self.session.call("ecs", "list-tasks", [*options, "--no-paginate"]), "task_page")
        if "nextToken" in page:
            raise HostSessionError(f"the task listing of service {service} was not read to its end")
        if len(page["taskArns"]) != 1:
            raise HostSessionError(f"service {service} has {len(page['taskArns'])} running tasks, not one")
        return str(page["taskArns"][0])

    def log_streams(self, definition: str, task_id: str) -> list[tuple[str, str]]:
        """The (group, stream) of each container of the task that logs to CloudWatch, as the registered task definition names them."""
        registered = self.session.call("ecs", "describe-task-definition", ["--task-definition", definition]).get("taskDefinition")
        streams: list[tuple[str, str]] = []
        for container in (registered.get("containerDefinitions") if isinstance(registered, dict) else None) or []:
            logging = container.get("logConfiguration") or {}
            if logging.get("logDriver") != LOG_DRIVER:
                continue
            options = logging.get("options") or {}
            name, group, prefix = container.get("name"), options.get("awslogs-group"), options.get("awslogs-stream-prefix")
            if not (is_token(name) and is_token(group) and is_token(prefix)):
                raise HostSessionError("the task definition names no log stream for one of its containers")
            streams.append((str(group), f"{prefix}/{name}/{task_id}"))
        if not streams:
            raise HostSessionError("the task definition names no container that logs to CloudWatch")
        return streams

    def log_check(self, after: datetime, service: str | None, run_id: str, job: str) -> int:
        """0 when the named task's own streams hold an event that CloudWatch received at or after ``after``; every other result raises."""
        with self.bounded() as deadline:
            if service is None:
                arn, definition = self.launched_task(run_id, job), self.names.of(job)
            elif service in self.session.names.services:
                arn, definition = self.service_task(service), self.session.primary_task_definition(self.session.names.services[service])
            else:
                raise HostSessionError(f"no such service; the services are {', '.join(sorted(self.session.names.services))}")
            if not definition:
                raise HostSessionError(f"service {service} names no task definition for its current deployment")
            task_id = arn.rsplit("/", 1)[-1]
            logs = [self.session.log_events(group, stream) for group, stream in self.log_streams(definition, task_id)]
        if self.session.clock.now() > deadline:
            raise HostSessionError("the last log read ended after the deadline")
        shown = f"{service or job} {task_id[-SUFFIX_LENGTH:]}"
        if all(events is None for events in logs):
            raise HostSessionError(f"no log stream of {shown} exists")
        times = [event["ingestionTime"] for events in logs for event in events or [] if is_int(event.get("ingestionTime"))]
        fresh = sum(1 for time in times if time >= after.timestamp() * 1000)
        if fresh == 0:
            raise HostSessionError(f"no log event of {shown} was received at or after {after:{UTC_FORM}}")
        self.session.step("log_check", f"{shown}: {fresh} log event(s) received at or after {after:{UTC_FORM}}")
        return 0


def suffix_argument(value: str) -> str:
    """A task ID suffix: 8 lowercase hexadecimal characters."""
    if not SUFFIX_FORM.fullmatch(value):
        raise argparse.ArgumentTypeError("a task ID suffix is 8 lowercase hexadecimal characters")
    return value


def utc_argument(value: str) -> datetime:
    """A UTC time in the form that ``date -u +%Y-%m-%dT%H:%M:%SZ`` prints."""
    with contextlib.suppress(ValueError):
        parsed = datetime.strptime(value, UTC_FORM).replace(tzinfo=UTC)
        if f"{parsed:{UTC_FORM}}" == value:
            return parsed
    raise argparse.ArgumentTypeError("a UTC time has the form 2026-01-31T23:59:59Z")


def run_id_argument(value: str) -> str:
    """A run ID of a form that the launcher accepts."""
    if not RUN_ID.fullmatch(value):
        raise argparse.ArgumentTypeError("this is no run ID that the launcher accepts")
    return value


def job_argument(value: str) -> str:
    """A job name of the form that the launcher accepts, with no account-like number, because the output shows it."""
    if not JOB.fullmatch(value) or ACCOUNT_DIGITS.search(value):
        raise argparse.ArgumentTypeError("this is no job name that the launcher accepts")
    return value


class Once(argparse.Action):
    """Store the value of an option that the command line gives at most once."""

    def __call__(self, parser: argparse.ArgumentParser, namespace: argparse.Namespace, values: object, *_: object) -> None:
        if getattr(namespace, self.dest) is not None:
            raise argparse.ArgumentError(self, "given more than once")
        setattr(namespace, self.dest, values)


class Parser(argparse.ArgumentParser):
    """An argument parser whose errors do not repeat a word of the command line, because it can be a pasted ARN. Subparsers use the same class."""

    def error(self, message: str) -> NoReturn:
        super().error(REPEATED_WORD.sub(r"\1", message))


def parse_arguments(parser: argparse.ArgumentParser, words: list[str]) -> argparse.Namespace:
    """The parsed command line. A word that no command knows is refused and not repeated."""
    arguments, extra = parser.parse_known_args(words)
    if extra:
        parser.error(f"{len(extra)} unrecognized argument(s)")
    return arguments


def build_parser() -> argparse.ArgumentParser:
    """The command line."""
    parser = Parser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="show the running job tasks, read only")
    stop = commands.add_parser("stop", help="stop the running job tasks and wait until they are STOPPED")
    stop.add_argument(
        "--confirm-writer-stop",
        action="append",
        default=[],
        type=suffix_argument,
        metavar="SUFFIX",
        help="owner confirmation to stop the writer task with this ID suffix (repeatable)",
    )
    check = commands.add_parser("log-check", help="prove that one task's own log received an event since a time, read only")
    check.add_argument(
        "--after",
        action=Once,
        required=True,
        type=utc_argument,
        metavar="UTC_TIME",
        help="count the events that CloudWatch received at or after this time (2026-01-31T23:59:59Z)",
    )
    target = check.add_mutually_exclusive_group(required=True)
    target.add_argument("--service", action=Once, metavar="KEY", help="check the one running task of this service (a key of the service_names output)")
    target.add_argument("--run-id", action=Once, type=run_id_argument, help="check the task that this run launched for --job")
    check.add_argument("--job", action=Once, type=job_argument, help="the job of --run-id")
    return parser


def main(argv: list[str] | None = None, clock: Clock | None = None) -> int:
    """Run one subcommand and return 0 on success, 1 on a failed, refused, interrupted or terminated step, 2 on a configuration error. An invalid command line
    exits 2 before any lookup or call.

    The 120-second deadline starts here and covers the setup lookups and the task calls. Each Terraform lookup gets only the time that remains, and none
    starts when no time remains (exit 2). A setup that used all of it leaves no time for a task call, so none is sent.
    """
    parser = build_parser()
    arguments = parse_arguments(parser, sys.argv[1:] if argv is None else argv)
    clock = clock or Clock()
    if arguments.command == "log-check":
        if (arguments.run_id is None) != (arguments.job is None):
            parser.error("--run-id and --job go together")
        if arguments.after.timestamp() > clock.wall():
            parser.error("--after is in the future")
    started = clock.now()
    try:
        settings, _ = load_configuration(REPO_ROOT / ".env")
        session = Session(AwsCli(settings), load_names(settings, lambda: started + CLEANUP_SECONDS - clock.now()), clock)
        cleanup = TaskCleanup(session, FamilyNames.deployment(settings["project_name"], settings["environment"]), started)
    except ConfigurationError as error:
        sys.stderr.write(f"configuration: {error}\n")
        return 2
    restore = install_termination_handler()
    try:
        if arguments.command == "list":
            cleanup.list_tasks()
        elif arguments.command == "log-check":
            return cleanup.log_check(arguments.after, arguments.service, arguments.run_id, arguments.job)
        else:
            cleanup.stop(frozenset(arguments.confirm_writer_stop))
    except (HostSessionError, TerminationRequested, KeyboardInterrupt) as error:
        sys.stderr.write(ACCOUNT_DIGITS.sub(UNNAMED, f"{arguments.command} failed: {type(error).__name__} {error}\n"))
        return 1
    finally:
        restore()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
