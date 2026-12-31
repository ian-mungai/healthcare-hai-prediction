"""End-to-end cases for ``aws_tasks`` against the in-process ECS stand-in; each case returns its named checks.

Every case builds a new stand-in host with job, writer, service and one-shot tasks, runs the real ``TaskCleanup`` through ``Session`` and ``AwsCli`` with the
stand-in as the runner and a virtual clock, and checks the calls the stand-in saw and the state it ended in. A clock that runs past an hour of virtual time
raises, so a planted defect that removes a deadline ends as a failed case and not as a hang.
"""

from __future__ import annotations

import importlib
import io
import json
import tempfile
from collections.abc import Callable, Sequence
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from datetime import timedelta
from functools import partial
from pathlib import Path
from typing import Any
from unittest.mock import patch

from orchestration.ecs_adapter import FamilyNames
from orchestration.ecs_launch import launch_record_prefix
from scripts.acquisition.s3_store import AwsCli
from scripts.infrastructure.host_session import Clock, HostSessionError, Session
from scripts.infrastructure.host_session_cases import ARN_OR_ACCOUNT, REPO_ROOT, names
from scripts.infrastructure.host_session_stand_in import (
    ACCOUNT_MARK,
    CLUSTER,
    CONFIGURATION,
    EPOCH,
    FAMILIES,
    JOBS_LOG_GROUP,
    PAGE_SECONDS,
    PROFILE,
    REGION,
    SERVICES,
    STOP_TASK_SECONDS,
    StandInError,
    StandInHost,
    answer_later_pages,
)
from scripts.process import CompletedProcess, TimeoutExpired

__all__ = ["CASES", "CASE_ERRORS", "REPO_ROOT"]

NAMES = FamilyNames.deployment("standin", "dev")
WRITER = NAMES.of("write_bronze")
RUNAWAY_SECONDS = 3600
CASE_ERRORS = (AssertionError, LookupError, StopIteration, TypeError, ValueError, AttributeError, NameError, OSError, KeyError, HostSessionError)
STOP_CALLS = {"stop-task"}
LISTING = {"list-tasks", "describe-tasks"}
LOG_CHECK_READS = {"get-object", "list-tasks", "describe-services", "describe-task-definition", "get-log-events"}
WALL_SECONDS = 3600  # the wall time after the stand-in's epoch at which a command starts
AFTER_SECONDS = 1800  # the ``--after`` time of the log checks
AFTER = f"{EPOCH + timedelta(seconds=AFTER_SECONDS):%Y-%m-%dT%H:%M:%SZ}"
FRESH_MS = int((EPOCH.timestamp() + AFTER_SECONDS) * 1000)  # an event that CloudWatch received at exactly the ``--after`` time
RECORDS = launch_record_prefix()
LOG_RUN, OTHER_LOG_RUN = "silver_abcdef01", "silver_abcdef02"
LOG_JOB = "silver"
LOG_SERVICE = "polaris"


def tasks_module() -> Any:
    """The ``aws_tasks`` module as it is loaded now (a plant replaces it in ``sys.modules``)."""
    return importlib.import_module("scripts.infrastructure.aws_tasks")


def runaway_sleep(host: StandInHost) -> Callable[[float], None]:
    """The sleep of a case clock: it moves virtual time and fails the case when a wait has no deadline."""

    def sleep(seconds: float) -> None:
        if host.now > RUNAWAY_SECONDS:
            raise AssertionError("a wait ran past an hour of virtual time")
        host.advance(seconds)

    return sleep


def build(faults: set[str] | None = None) -> tuple[StandInHost, Any, list[str]]:
    """A stand-in host and a ``TaskCleanup`` wired to it; the third value collects the report lines."""
    host, lines = StandInHost(faults), list[str]()
    cli = AwsCli(CONFIGURATION, host.runner)
    marker = Path(tempfile.mkdtemp(prefix="aws_tasks_case_")) / "unused.launched"
    session = Session(cli, names(), Clock(lambda: host.now, runaway_sleep(host)), marker, lines.append)
    return host, tasks_module().TaskCleanup(session, NAMES), lines


def run_main(host: StandInHost, arguments: list[str], setup_seconds: float) -> int:
    """The exit code of ``run_main_shown``. Output of the command is discarded."""
    return run_main_shown(host, arguments, setup_seconds)[0]


def run_main_shown(host: StandInHost, arguments: list[str], setup_seconds: float) -> tuple[int, str]:
    """The exit code and the output of the real ``main`` with a configuration, an ``AwsCli`` and a Terraform lookup that the stand-in and a virtual clock
    replace. The wall clock shows ``WALL_SECONDS`` after the stand-in's epoch when the command starts.

    The lookup of the names takes ``setup_seconds`` of virtual time, like slow Terraform outputs. An exit of the argument parser is its exit code.
    """
    module = tasks_module()
    clock = Clock(lambda: host.now, runaway_sleep(host), lambda: EPOCH.timestamp() + WALL_SECONDS + host.now)
    shown = io.StringIO()

    def slow_names(settings: dict[str, str], *_limit: Any) -> Any:
        host.advance(setup_seconds)
        return replace(names(), code_record_bucket=settings["data_bucket_name"])

    class TimedSession(Session):
        def __init__(self, cli: AwsCli, session_names: Any, session_clock: Clock | None = None) -> None:
            super().__init__(cli, session_names, session_clock, Path(tempfile.mkdtemp(prefix="aws_tasks_case_")) / "unused.launched")

    settings = {"project_name": "standin", "environment": "dev", "aws_profile": PROFILE, "aws_region": REGION}
    settings |= {"data_bucket_name": "stand-in-bucket", "expected_account_id": "1" * 12}
    with (
        patch.object(module, "load_configuration", lambda _path: (settings, {})),
        patch.object(module, "AwsCli", lambda configuration: AwsCli(configuration, host.runner)),
        patch.object(module, "load_names", slow_names),
        patch.object(module, "Session", TimedSession),
        patch.object(module, "install_termination_handler", lambda: lambda: None),
        redirect_stdout(shown),
        redirect_stderr(shown),
    ):
        try:
            code = int(module.main(arguments, clock))
        except SystemExit as stop:
            code = int(stop.code or 0)
    return code, shown.getvalue()


def run_main_with_lookups(host: StandInHost, arguments: list[str], durations: Sequence[float]) -> tuple[int, list[float]]:
    """The exit code of the real ``main`` and the timeout of each Terraform lookup when the real ``load_names`` runs against a replaced process runner.

    Lookup ``n`` would take ``durations[n]`` seconds of virtual time. A real runner stops the process at its timeout, so a lookup that would take longer ends
    at its timeout with ``TimeoutExpired``. Output of the command is discarded.
    """
    module = tasks_module()
    renderer = importlib.import_module("scripts.infrastructure.render_platform_config")
    clock = Clock(lambda: host.now, runaway_sleep(host))
    session_names = names()
    outputs = [
        {
            "cluster_name": {"value": session_names.cluster},
            "host_autoscaling_group_name": {"value": session_names.group},
            "ec2_capacity_provider_name": {"value": session_names.provider},
            "project_tag": {"value": session_names.project_tag},
        },
        {
            "service_names": {"value": session_names.services},
            "one_shot_run_task": {"value": {key: {"task_definition": value} for key, value in session_names.one_shot.items()}},
        },
    ]
    timeouts: list[float] = []

    def fake_run(program: str, argv: Any, *, env: Any, timeout: float) -> CompletedProcess[str]:
        timeouts.append(timeout)
        duration = durations[len(timeouts) - 1]
        host.advance(min(duration, timeout))
        if duration > timeout:
            raise TimeoutExpired([program], timeout)
        return CompletedProcess([program, *argv], 0, json.dumps(outputs[len(timeouts) - 1]), "")

    class TimedSession(Session):
        def __init__(self, cli: AwsCli, session_names: Any, session_clock: Clock | None = None) -> None:
            super().__init__(cli, session_names, session_clock, Path(tempfile.mkdtemp(prefix="aws_tasks_case_")) / "unused.launched")

    settings = {"project_name": "standin", "environment": "dev", "aws_profile": PROFILE, "aws_region": REGION}
    with (
        patch.object(renderer, "run_command", fake_run),
        patch.object(module, "load_configuration", lambda _path: (settings, {})),
        patch.object(module, "AwsCli", lambda configuration: AwsCli(configuration, host.runner)),
        patch.object(module, "Session", TimedSession),
        patch.object(module, "install_termination_handler", lambda: lambda: None),
        redirect_stdout(io.StringIO()),
        redirect_stderr(io.StringIO()),
    ):
        return int(module.main(arguments, clock)), timeouts


OTHER_PROJECT = "other_job_read_silver_host_dev"
# Families that are no job of this project and environment, though each holds its project name, its environment or the job part.
OTHER_FORMS = {
    "the old name order": "standin_dev_job_read_silver_host",
    "another environment": "standin_job_read_silver_host_prod",
    "another project": OTHER_PROJECT,
    "text after the environment": "standin_job_read_silver_host_dev_x",
    "a project whose name extends this one": FamilyNames.deployment("standin_job_aux", "dev").of("write_silver"),
    "an environment whose name extends this one": FamilyNames.deployment("standin", "x_host_dev").of("read_silver"),
}


def reader(index: int | str) -> str:
    """The family of one stand-in reader job."""
    return NAMES.of(f"read_silver_{index}")


def suffix(arn: str) -> str:
    """The last 8 characters of a task ID."""
    return arn.rsplit("/", 1)[-1][-8:]


def populate(host: StandInHost, writer: bool = False) -> dict[str, str]:
    """Three job tasks (and a writer task when asked) beside a service task, a one-shot task and a task of another project."""
    found = {"writer": host.add_task(WRITER)} if writer else {}
    found |= {f"read{index}": host.add_task(reader(index)) for index in range(3)}
    found["service"] = host.add_task(SERVICES["polaris"], group=f"service:{SERVICES['polaris']}")
    found["one_shot"] = host.add_task(FAMILIES["host_prepare"])
    found["other_project"] = host.add_task(OTHER_PROJECT)
    return found


def operations(host: StandInHost, names_: set[str]) -> list[dict[str, Any]]:
    """The logged calls with one of the operations."""
    return [entry for entry in host.log if entry["operation"] in names_]


def failure(action: Callable[[], object]) -> str | None:
    """The message of the HostSessionError the action raised, or None."""
    try:
        action()
    except HostSessionError as error:
        return str(error)
    return None


def status(host: StandInHost, arn: str) -> str:
    """The stand-in status of a task."""
    return str(host.tasks[arn]["status"])


def listing_follows_pages() -> dict[str, bool]:
    host, cleanup, lines = build({"page_size:2"})
    found = populate(host)
    for index in range(2):
        found[f"extra{index}"] = host.add_task(reader(f"extra{index}"))
    listed = cleanup.list_tasks()
    calls = [call for call in operations(host, {"list-tasks"}) if call["options"].get("--desired-status") == ["RUNNING"]]
    return {
        "every page is read": len(listed) == 5,
        "the calls turn off the CLI's own joining": all("--no-paginate" in call["options"] for call in calls),
        "each later call carries the token of the page before": [call["options"].get("--next-token") for call in calls]
        == [None, *[[str(start)] for start in range(2, len(host.tasks), 2)]],
        "the report names the count": any("5" in line for line in lines),
    }


def listing_skips_other_tasks() -> dict[str, bool]:
    host, cleanup, lines = build()
    found = populate(host, writer=True)
    listed = cleanup.list_tasks()
    suffixes = {item.suffix for item in listed}
    return {
        "the job and writer tasks are listed": suffixes == {suffix(found[key]) for key in ("read0", "read1", "read2", "writer")},
        "a service task is not listed": suffix(found["service"]) not in suffixes,
        "a one-shot task is not listed": suffix(found["one_shot"]) not in suffixes,
        "a task of another project is not listed": suffix(found["other_project"]) not in suffixes,
        "the writer is marked": {item.suffix for item in listed if item.writer} == {suffix(found["writer"])},
        "a listing reports no skipped family": not any("service" in line or "host-prepare" in line or "other_job" in line for line in lines),
    }


def other_name_forms_untouched() -> dict[str, bool]:
    """Only a family that reads back as a job of this project and environment is listed or stopped: the old name order, another environment, another
    project and a name with text after the environment are left running."""
    host, cleanup, _ = build()
    job = host.add_task(reader(0))
    others = {label: host.add_task(family) for label, family in OTHER_FORMS.items()}
    listed = {item.suffix for item in cleanup.list_tasks()}
    cleanup.stop(frozenset())
    return {
        "the job task is listed": listed == {suffix(job)},
        "the job task is stopped": status(host, job) == "STOPPED",
        **{f"{label} is not listed": suffix(arn) not in listed for label, arn in others.items()},
        **{f"{label} keeps running": status(host, arn) == "RUNNING" for label, arn in others.items()},
    }


def listing_is_read_only() -> dict[str, bool]:
    host, cleanup, _ = build()
    populate(host, writer=True)
    cleanup.list_tasks()
    return {
        "only list and describe calls": {entry["operation"] for entry in host.log} <= LISTING,
        "no task changed": all(task["status"] == "RUNNING" for task in host.tasks.values()),
    }


def listing_in_chunks() -> dict[str, bool]:
    host, cleanup, _ = build()
    for index in range(101):
        host.add_task(reader(index))
    listed = cleanup.list_tasks()
    describes = operations(host, {"describe-tasks"})
    return {
        "all 101 tasks are listed": len(listed) == 101,
        "no describe call has more than 100 tasks": all(len(call["options"]["--tasks"]) <= 100 for call in describes),
    }


def listing_token_loop() -> dict[str, bool]:
    host, cleanup, _ = build({"page_size:1", "repeat_token"})
    populate(host)
    message = failure(cleanup.list_tasks)
    return {"a repeated token fails": message is not None and "token" in message, "it stops after the first repeat": len(operations(host, {"list-tasks"})) <= 3}


def listing_ghost_task() -> dict[str, bool]:
    host, cleanup, _ = build({"ghost_task"})
    populate(host)
    listed = cleanup.list_tasks()
    return {"a task that is gone by description time is ignored": len(listed) == 3}


def stop_waits_for_stopped() -> dict[str, bool]:
    host, cleanup, lines = build()
    found = populate(host)
    cleanup.stop(frozenset())
    stops = operations(host, STOP_CALLS)
    return {
        "every job task is stopped": all(status(host, found[key]) == "STOPPED" for key in ("read0", "read1", "read2")),
        "the service task is untouched": status(host, found["service"]) == "RUNNING",
        "the one-shot task is untouched": status(host, found["one_shot"]) == "RUNNING",
        "the task of another project is untouched": status(host, found["other_project"]) == "RUNNING",
        "one stop call per job task": len(stops) == 3,
        "the stop calls name the cluster and a reason": all(
            call["options"].get("--reason") == ["aws_tasks stop"] and "--cluster" in call["options"] for call in stops
        ),
        "the command returned only after the tasks stopped": host.now >= STOP_TASK_SECONDS,
        "the command calls only list, describe and stop": {entry["operation"] for entry in host.log} <= LISTING | STOP_CALLS,
        "the report says each task stopped": sum("stopped" in line for line in lines) >= 3,
    }


def stop_not_stopped_fails_in_bound() -> dict[str, bool]:
    host, cleanup, lines = build({"never_stop_task"})
    found = populate(host)
    message = failure(lambda: cleanup.stop(frozenset())) or ""
    return {
        "the command fails": bool(message),
        "the message names each task by family and suffix": all(suffix(found[key]) in message for key in ("read0", "read1", "read2")) and reader(0) in message,
        "the wait ends within the stop grace": host.now <= 90 + 5,
        "the wait polled": len(operations(host, {"describe-tasks"})) >= 3,
        "no ARN or account ID in the message": not ARN_OR_ACCOUNT.search(message) and ACCOUNT_MARK not in message,
    }


def stop_deadline_with_slow_calls() -> dict[str, bool]:
    host, cleanup, _ = build({"never_stop_task", "slow_calls:25"})
    populate(host)
    message = failure(lambda: cleanup.stop(frozenset()))
    return {
        "the command fails visibly": message is not None,
        "the whole command ends within the cleanup bound": host.now <= 120 + 1,
        "no call was given more than the remaining time": all(entry["timeout"] is None or entry["timeout"] <= 120 for entry in host.log),
    }


def listing_deadline_with_slow_calls() -> dict[str, bool]:
    host, cleanup, _ = build({"slow_calls:70"})
    populate(host)
    message = failure(cleanup.list_tasks)
    return {"the listing fails visibly": message is not None, "it ends within the cleanup bound": host.now <= 120 + 1}


def an_earlier_deadline_of_the_session_ends_the_listing() -> dict[str, bool]:
    host, cleanup, _ = build({"slow_calls:25"})
    populate(host)
    cleanup.session.deadline = host.now + 30
    message = failure(cleanup.list_tasks)
    return {
        "the listing fails visibly": message is not None,
        "it ends at the deadline of the session": host.now == 30,
        "the session keeps its deadline": cleanup.session.deadline == 30,
    }


def writer_refused_without_confirmation() -> dict[str, bool]:
    host, cleanup, _ = build()
    found = populate(host, writer=True)
    message = failure(lambda: cleanup.stop(frozenset())) or ""
    stopped_arns = [call["options"]["--task"][0] for call in operations(host, STOP_CALLS)]
    return {
        "the command fails": bool(message),
        "no stop call names the writer": found["writer"] not in stopped_arns,
        "the writer keeps running": status(host, found["writer"]) == "RUNNING",
        "the other job tasks are stopped": all(status(host, found[key]) == "STOPPED" for key in ("read0", "read1", "read2")),
        "the message names the writer and the flag": suffix(found["writer"]) in message and "--confirm-writer-stop" in message,
    }


def writer_confirmed_stop() -> dict[str, bool]:
    host, cleanup, lines = build()
    found = populate(host, writer=True)
    cleanup.stop(frozenset({suffix(found["writer"])}))
    reasons = {call["options"]["--task"][0]: call["options"]["--reason"][0] for call in operations(host, STOP_CALLS)}
    return {
        "the writer is stopped": status(host, found["writer"]) == "STOPPED",
        "the reason records the owner's confirmation": "owner confirmed writer stop" in reasons[found["writer"]],
        "other tasks keep the plain reason": reasons[found["read0"]] == "aws_tasks stop",
        "the report names the recovery hold": any("recovery hold" in line for line in lines),
    }


def confirmation_covers_only_named() -> dict[str, bool]:
    host, cleanup, _ = build()
    found = populate(host, writer=True)
    second = host.add_task(WRITER)
    message = failure(lambda: cleanup.stop(frozenset({suffix(found["writer"]), "0badf00d"}))) or ""
    return {
        "the named writer is stopped": status(host, found["writer"]) == "STOPPED",
        "the other writer keeps running": status(host, second) == "RUNNING",
        "an unmatched confirmation is reported": "0badf00d" in message,
        "the unconfirmed writer is reported": suffix(second) in message,
    }


def stop_task_that_vanishes() -> dict[str, bool]:
    host, cleanup, _ = build({"vanish_after_stop"})
    populate(host)
    message = failure(lambda: cleanup.stop(frozenset())) or ""
    return {"a task ECS no longer describes is not confirmed as stopped": "not STOPPED" in message}


def stop_failure_does_not_hide_others() -> dict[str, bool]:
    host, cleanup, _ = build({"stop_task_error"})
    found = populate(host)
    message = failure(lambda: cleanup.stop(frozenset())) or ""
    return {
        "every task got its stop call": len(operations(host, STOP_CALLS)) == 3,
        "the command fails": bool(message),
        "the message names every task still running": all(suffix(found[key]) in message for key in ("read0", "read1", "read2")),
    }


def stop_rerun() -> dict[str, bool]:
    host, cleanup, lines = build()
    populate(host)
    cleanup.stop(frozenset())
    calls = len(operations(host, STOP_CALLS))
    lines.clear()
    cleanup.stop(frozenset())
    return {
        "the second run sends no stop call": len(operations(host, STOP_CALLS)) == calls,
        "the second run succeeds and says no job task is running": any("no job task" in line for line in lines),
    }


def stop_retry_finishes_stopping_tasks() -> dict[str, bool]:
    host, cleanup, lines = build({"never_stop_task"})
    found = populate(host)
    first = failure(lambda: cleanup.stop(frozenset()))
    host.faults.discard("never_stop_task")
    lines.clear()
    first_stops = len(operations(host, STOP_CALLS))
    cleanup.stop(frozenset())
    return {
        "the first stop fails with the tasks left": first is not None,
        "the retry sends a stop call again for each task that is still running": len(operations(host, STOP_CALLS)) == first_stops + 3,
        "the retry ends with every job task STOPPED": all(status(host, found[key]) == "STOPPED" for key in ("read0", "read1", "read2")),
        "the retry does not say that no job task is running": not any("no job task" in line for line in lines),
    }


def stop_retry_still_running_fails() -> dict[str, bool]:
    host, cleanup, _ = build({"never_stop_task"})
    found = populate(host)
    failure(lambda: cleanup.stop(frozenset()))
    message = failure(lambda: cleanup.stop(frozenset())) or ""
    return {
        "the retry fails while the tasks run": bool(message),
        "the retry names each task": all(suffix(found[key]) in message for key in ("read0", "read1", "read2")),
    }


def listing_shows_stopping_tasks() -> dict[str, bool]:
    host, cleanup, _ = build({"never_stop_task"})
    populate(host)
    failure(lambda: cleanup.stop(frozenset()))
    listed = cleanup.list_tasks()
    desired = {call["options"].get("--desired-status", [""])[0] for call in operations(host, {"list-tasks"})}
    return {
        "a task with desired status STOPPED and a running status is listed": len(listed) == 3,
        "both desired statuses are listed": {"RUNNING", "STOPPED"} <= desired,
    }


def listing_pages_both_statuses() -> dict[str, bool]:
    host, cleanup, _ = build({"page_size:2", "never_stop_task"})
    populate(host)
    for index in range(3):
        host.add_task(reader(f"more{index}"))
    failure(lambda: cleanup.stop(frozenset()))
    host.log.clear()
    listed = cleanup.list_tasks()
    calls = operations(host, {"list-tasks"})
    stopped_calls = [call for call in calls if call["options"].get("--desired-status") == ["STOPPED"]]
    return {
        "all six stopping tasks are listed once": len(listed) == 6 and len({item.arn for item in listed}) == 6,
        "the STOPPED listing follows its own pages": len(stopped_calls) == 3,
        "no listing ends without its last page": all(call["options"].get("--next-token") != ["6"] for call in calls),
    }


def writer_classified_by_definition() -> dict[str, bool]:
    host, cleanup, _ = build()
    found = populate(host)
    disguised = host.add_task(WRITER, group=f"family:{reader(0)}")
    message = failure(lambda: cleanup.stop(frozenset({suffix(disguised)}))) or ""
    stopped_arns = [call["options"]["--task"][0] for call in operations(host, STOP_CALLS)]
    return {
        "the writer with a job group is not stopped": disguised not in stopped_arns and status(host, disguised) == "RUNNING",
        "a confirmation does not override the mismatch": status(host, disguised) == "RUNNING",
        "the command fails and names the task": bool(message) and suffix(disguised) in message,
        "the other job tasks are stopped": all(status(host, found[key]) == "STOPPED" for key in ("read0", "read1", "read2")),
    }


def mismatch_refused_every_way() -> dict[str, bool]:
    host, cleanup, lines = build()
    populate(host)
    reader_in_writer_group = host.add_task(reader(9), group=f"family:{WRITER}")
    job_in_service_group = host.add_task(reader(8), group=f"service:{SERVICES['polaris']}")
    foreign_definition = host.add_task(OTHER_PROJECT, group=f"family:{reader(7)}")
    listed = cleanup.list_tasks()
    message = failure(lambda: cleanup.stop(frozenset())) or ""
    refused = (reader_in_writer_group, job_in_service_group, foreign_definition)
    stopped_arns = [call["options"]["--task"][0] for call in operations(host, STOP_CALLS)]
    return {
        "no mismatched task is stopped": not any(arn in stopped_arns for arn in refused),
        "each mismatched task is named by its suffix": all(suffix(arn) in message for arn in refused),
        "the listing shows each mismatched task": {item.suffix for item in listed} >= {suffix(arn) for arn in refused},
        "the listing marks the mismatch": sum("differ" in line for line in lines) == 3,
    }


def missing_definition_refuses() -> dict[str, bool]:
    host, cleanup, _ = build({"no_definition"})
    populate(host)
    message = failure(lambda: cleanup.stop(frozenset())) or ""
    return {"no task is stopped without a task definition": not operations(host, STOP_CALLS), "the command fails": bool(message)}


def mismatch_output_privacy() -> dict[str, bool]:
    host, cleanup, lines = build()
    leak = NAMES.of(f"x {ACCOUNT_MARK}task/leak i-0123456789abcdef0 111111111111")
    host.add_task(WRITER, group=f"family:{leak}")
    host.add_task(OTHER_PROJECT, group=f"family:{leak}")
    overlong = NAMES.of("x_111111111111" + "_pad" * 70)
    host.add_task(OTHER_PROJECT, group=f"family:{overlong}")
    cleanup.list_tasks()
    message = failure(lambda: cleanup.stop(frozenset())) or ""
    text = "\n".join([*lines, message])
    return {
        "no ARN, account ID or instance ID from the group": not ARN_OR_ACCOUNT.search(text) and ACCOUNT_MARK not in text and "111111111111" not in text,
        "a job family over 255 characters from the group is shown as unnamed": len(overlong) > 255 and overlong not in text and "unnamed" in text,
    }


def malformed_family_refused() -> dict[str, bool]:
    """A task whose group and definition both name a family that ECS could not register (over 255 characters) is listed as unnamed and never stopped."""
    host, cleanup, lines = build()
    overlong = NAMES.of("x" * 256)
    task = host.add_task(overlong)
    listed = cleanup.list_tasks()
    message = failure(lambda: cleanup.stop(frozenset())) or ""
    return {
        "the family is longer than ECS allows": len(overlong) > 255,
        "the task is listed as unnamed": [item.family for item in listed] == ["unnamed"],
        "the task is not stopped": not operations(host, STOP_CALLS) and status(host, task) == "RUNNING",
        "the command fails and names the task by its suffix": suffix(task) in message,
        "the family is not printed": overlong not in "\n".join([*lines, message]),
    }


def mismatch_short_family_privacy() -> dict[str, bool]:
    """An account-like number in a family that fits the family form is still not printed, in the listing or in the refusal."""
    host, cleanup, lines = build()
    numbered = NAMES.of("x_111111111111")
    host.add_task(OTHER_PROJECT, group=f"family:{numbered}")
    cleanup.list_tasks()
    message = failure(lambda: cleanup.stop(frozenset())) or ""
    text = "\n".join([*lines, message])
    return {
        "the family fits the family form": len(numbered) <= 255,
        "no account-like number is printed": "111111111111" not in text,
        "the refusal is shown": "differ" in text,
    }


def stop_failed_call_is_described() -> dict[str, bool]:
    host, cleanup, _ = build({"stop_task_error"})
    found = populate(host)
    message = failure(lambda: cleanup.stop(frozenset())) or ""
    calls = [entry["operation"] for entry in host.log]
    last_stop = max(index for index, operation in enumerate(calls) if operation == "stop-task")
    return {
        "a describe call follows the last stop call": "describe-tasks" in calls[last_stop + 1 :],
        "the message says each task is not STOPPED": all(suffix(found[key]) in message for key in ("read0", "read1", "read2")) and "not STOPPED" in message,
    }


def stop_lost_reply_is_confirmed() -> dict[str, bool]:
    host, cleanup, _ = build({"stop_task_lost_reply"})
    found = populate(host)
    message = failure(lambda: cleanup.stop(frozenset()))
    return {
        "a stop call that failed but took effect is confirmed by description": message is None,
        "every job task is STOPPED": all(status(host, found[key]) == "STOPPED" for key in ("read0", "read1", "read2")),
    }


def setup_counts_toward_the_deadline() -> dict[str, bool]:
    host = StandInHost({"slow_calls:30"})
    populate(host)
    code = run_main(host, ["list"], setup_seconds=100)
    stop_host = StandInHost({"slow_calls:30", "never_stop_task"})
    populate(stop_host)
    stop_code = run_main(stop_host, ["stop"], setup_seconds=100)
    return {
        "a listing after 100 s of setup fails visibly": code == 1,
        "the listing run ends within the 120 s bound, setup included": host.now <= 120 + 1,
        "no listing call is given more than the time left": all(entry["timeout"] is not None and entry["timeout"] <= 20 + 1 for entry in host.log),
        "a stop after 100 s of setup fails visibly": stop_code == 1,
        "the stop run ends within the 120 s bound, setup included": stop_host.now <= 120 + 1,
        "no stop-run call is given more than the time left": all(entry["timeout"] is not None and entry["timeout"] <= 20 + 1 for entry in stop_host.log),
    }


def lookups_share_the_deadline() -> dict[str, bool]:
    results: dict[str, bool] = {}
    for name, durations in (("119 s and 119 s", [119, 119]), ("119 s and a hung lookup", [119, 500]), ("a first lookup of 120 s", [120, 5])):
        host = StandInHost()
        populate(host)
        code, timeouts = run_main_with_lookups(host, ["list"], durations)
        results[f"{name}: the command ends within the 120 s bound"] = host.now <= 120 + 1
        results[f"{name}: the command fails and sends no task call"] = code in (1, 2) and not host.log
        results[f"{name}: no lookup is given more than the time left"] = all(
            timeout <= 120 - spent + 1e-6 for timeout, spent in zip(timeouts, [0, durations[0]], strict=False)
        )
    host = StandInHost()
    found = populate(host)
    code, timeouts = run_main_with_lookups(host, ["stop"], [10, 10])
    results["two quick lookups: the second gets the time left after the first"] = len(timeouts) == 2 and timeouts[0] == 120 and timeouts[1] == 110
    results["two quick lookups: the stop runs"] = code == 0 and all(status(host, found[key]) == "STOPPED" for key in ("read0", "read1", "read2"))
    return results


def setup_that_used_the_time_sends_no_call() -> dict[str, bool]:
    host = StandInHost()
    found = populate(host)
    list_code = run_main(host, ["list"], setup_seconds=120)
    stop_code = run_main(host, ["stop"], setup_seconds=120)
    return {
        "a listing after 120 s of setup fails": list_code == 1,
        "a stop after 120 s of setup fails": stop_code == 1,
        "no task call was sent": not host.log,
        "no task was stopped": all(status(host, arn) == "RUNNING" for arn in found.values()),
    }


def setup_within_the_bound_runs() -> dict[str, bool]:
    host = StandInHost()
    found = populate(host)
    list_code = run_main(host, ["list"], setup_seconds=10)
    stop_code = run_main(host, ["stop"], setup_seconds=10)
    return {
        "a listing after 10 s of setup succeeds": list_code == 0,
        "a stop after 10 s of setup succeeds": stop_code == 0,
        "the job tasks are stopped": all(status(host, found[key]) == "STOPPED" for key in ("read0", "read1", "read2")),
        "the other tasks are untouched": all(status(host, found[key]) == "RUNNING" for key in ("service", "one_shot", "other_project")),
    }


def stale_confirmation_on_empty_cluster() -> dict[str, bool]:
    host, cleanup, lines = build()
    message = failure(lambda: cleanup.stop(frozenset({"deadbeef"}))) or ""
    plain = failure(lambda: cleanup.stop(frozenset()))
    main_host = StandInHost()
    code = run_main(main_host, ["stop", "--confirm-writer-stop", "deadbeef"], setup_seconds=1)
    return {
        "a stale confirmation on an empty cluster fails": bool(message),
        "the message names the confirmation": "deadbeef" in message and "matches no running writer" in message,
        "no stop call was sent": not operations(host, STOP_CALLS),
        "the report still says no job task is running": any("no job task" in line for line in lines),
        "no confirmation on an empty cluster still succeeds": plain is None,
        "the command line exits 1": code == 1,
    }


def stale_confirmation_beside_job_tasks() -> dict[str, bool]:
    host, cleanup, _ = build()
    found = populate(host)
    message = failure(lambda: cleanup.stop(frozenset({"deadbeef"}))) or ""
    return {
        "the job tasks are stopped": all(status(host, found[key]) == "STOPPED" for key in ("read0", "read1", "read2")),
        "the stale confirmation fails the command": "deadbeef" in message,
    }


def output_privacy() -> dict[str, bool]:
    host, cleanup, lines = build({"leaky_reasons", "never_stop_task"})
    found = populate(host, writer=True)
    cleanup.list_tasks()
    message = failure(lambda: cleanup.stop(frozenset({suffix(found["writer"])}))) or ""
    text = "\n".join([*lines, message])
    return {
        "no ARN, account ID or instance ID": not ARN_OR_ACCOUNT.search(text),
        "no account marker": ACCOUNT_MARK not in text,
        "no full task ID": "ababababab" not in text,
        "no provider reason text": "Essential container" not in text and "111111111111" not in text,
        "family and suffix are shown": WRITER in text and suffix(found["writer"]) in text,
    }


class LogHost(StandInHost):
    """The stand-in with what a log check reads: launch records as S3 objects, the log options of registered task definitions, the PRIMARY deployment of a
    service and log streams whose events carry ``ingestionTime``. ``streams`` maps (group, stream) to the pages of the stream.

    ``faults`` may also hold ``deny_records`` (every record read answers AccessDenied), ``deny_log:<container>`` (every log read of that container answers
    AccessDeniedException), ``endless_log`` (every page has a new token and takes ``PAGE_SECONDS``), ``late_end:<second>`` (the last page of a log arrives at
    that second), ``short_record:<event>`` (the file of that record lacks its last byte), ``no_record_file:<event>`` (a reply of success and no file) and
    ``no_primary`` (a service names no deployment). ``record_length`` replaces the ``ContentLength`` of a record reply; None drops it."""

    record_length: Callable[[int], object] | None = staticmethod(lambda length: length)

    def __init__(self, faults: set[str] | None = None) -> None:
        super().__init__(faults)
        self.objects: dict[str, str] = {}
        self.definitions: dict[str, Any] = {}
        self.streams: dict[tuple[str, str], list[list[dict[str, Any]]]] = {}
        self.service_tasks_for = {SERVICES[LOG_SERVICE]}
        self.handlers[("s3api", "get-object")] = self.s3_get_object

    def launch(self, run: str, job: str = LOG_JOB, **started: Any) -> str:
        """A launched task of the job with its claim and started record; ``started`` replaces fields of the started record. The answer is the task ID."""
        arn = self.add_task(NAMES.of(job))
        base = {"schema_version": 1, "run_id": run, "job": job, "attempt": 2, "at": EPOCH.isoformat()}
        bound = {"code_digest": "a" * 64, "request_hash": "b" * 64, "input_run": "bronze_12345678"}
        need = {"cpu_units": 1, "memory_mib": 1, "scratch_bytes": 1}
        claim = {**base, "event": "claim", "bound": bound, "deadline_seconds": 3600, "acceptance": [], "need": need}
        record = {**base, "event": "started", "task_arn": arn, "job_started_at": EPOCH.isoformat(), **started}
        self.objects[f"{RECORDS}/{run}/{job}/claim.json"] = json.dumps(claim)
        self.objects[f"{RECORDS}/{run}/{job}/02/started.json"] = json.dumps(record)
        return arn.rsplit("/", 1)[-1]

    def define(self, name: str, prefixes: dict[str, str]) -> None:
        """Register a task definition: the log stream prefix of each container."""
        self.definitions[name] = [
            {"name": container, "logConfiguration": {"logDriver": "awslogs", "options": {"awslogs-group": JOBS_LOG_GROUP, "awslogs-stream-prefix": prefix}}}
            for container, prefix in prefixes.items()
        ]

    def write(self, stream: str, *pages: list[Any]) -> None:
        """A log stream with one event for each ingestion time of each page; ``None`` is an event without the field."""
        self.streams[(JOBS_LOG_GROUP, stream)] = [
            [{"message": "a line", "timestamp": FRESH_MS, **({} if time is None else {"ingestionTime": time})} for time in page] for page in pages
        ]

    def s3_get_object(self, options: dict[str, list[str]]) -> dict[str, Any]:
        key, target = options["--key"]
        if "deny_records" in self.faults:
            raise StandInError("AccessDenied")
        if key not in self.objects:
            raise StandInError("NoSuchKey")
        event = Path(key).stem
        if f"no_record_file:{event}" not in self.faults:
            Path(target).write_text(self.objects[key][: -1 if f"short_record:{event}" in self.faults else None], encoding="utf-8")
        return {"ETag": "stand-in"} if self.record_length is None else {"ContentLength": self.record_length(len(self.objects[key])), "ETag": "stand-in"}

    def change_record(self, record: str, fields: dict[str, Any]) -> None:
        """Replace fields of the ``claim`` or ``started`` record of the run of the cases."""
        key = f"{RECORDS}/{LOG_RUN}/{LOG_JOB}/{'claim' if record == 'claim' else '02/started'}.json"
        self.objects[key] = json.dumps({**json.loads(self.objects[key]), **fields})

    def ecs_describe_task_definition(self, options: dict[str, list[str]]) -> dict[str, Any]:
        name = options["--task-definition"][0]
        if name not in self.definitions:
            raise StandInError("ClientException")
        return {"taskDefinition": {"taskDefinitionArn": f"{ACCOUNT_MARK}task-definition/{name}:1", "containerDefinitions": self.definitions[name]}}

    def ecs_describe_services(self, options: dict[str, list[str]]) -> dict[str, Any]:
        reply = super().ecs_describe_services(options)
        for item in reply["services"]:
            shown = {"id": self.deployment_id(item["serviceName"]), "status": "PRIMARY", "taskDefinition": service_definition(item["serviceName"])}
            item["deployments"] = [shown] * (0 if "no_primary" in self.faults else 2 if "two_primary" in self.faults else 1)
        return reply

    def logs_get_log_events(self, options: dict[str, list[str]]) -> dict[str, Any]:
        stream = options["--log-stream-name"][0]
        if f"deny_log:{stream.split('/')[1]}" in self.faults:
            raise StandInError("AccessDeniedException")
        pages = self.streams.get((options["--log-group-name"][0], stream))
        if pages is None or "--start-from-head" not in options:
            raise StandInError("ResourceNotFoundException")
        index = int(options["--next-token"][0].split("/")[1]) if "--next-token" in options else 0
        if "endless_log" in self.faults:
            self.advance(PAGE_SECONDS)
            if self.now > RUNAWAY_SECONDS:
                raise AssertionError("a log read ran past an hour of virtual time")
        elif index >= len(pages):
            for fault in self.faults:
                if fault.startswith("late_end:"):
                    self.advance(int(fault.split(":")[1]) - self.now)
            return {"events": [], "nextForwardToken": f"f/{index}"}
        return {"events": pages[index] if index < len(pages) else [], "nextForwardToken": f"f/{index + 1}"}


def service_definition(service: str) -> str:
    """The task definition ARN of the PRIMARY deployment of a service."""
    return f"{ACCOUNT_MARK}task-definition/{service}:3"


def job_log_host(faults: set[str] | None = None, **started: Any) -> tuple[LogHost, str]:
    """A host with one launched run of the job and its registered definition; the second value is the stream of the run's task, which does not exist yet."""
    host = LogHost(faults)
    task = host.launch(LOG_RUN, **started)
    host.define(NAMES.of(LOG_JOB), {"dbt": LOG_JOB})
    return host, f"{LOG_JOB}/dbt/{task}"


def service_log_host(faults: set[str] | None = None, tasks: int = 1) -> tuple[LogHost, list[str]]:
    """A host whose service has ``tasks`` running tasks, each with a fresh event; the second value is their ARNs."""
    host, name = LogHost(faults), SERVICES[LOG_SERVICE]
    host.define(service_definition(name), {"polaris": "polaris"})
    arns = [host.add_task(name, group=f"service:{name}") for _ in range(tasks)]
    for arn in arns:
        host.write(f"polaris/polaris/{arn.rsplit('/', 1)[-1]}", [FRESH_MS])
    return host, arns


def log_check(host: LogHost, *target: str, after: str = AFTER) -> tuple[int, str]:
    """The exit code and the output of ``log-check`` for the run and job of the cases, or for ``target``."""
    return run_main_shown(host, ["log-check", "--after", after, *(target or ("--run-id", LOG_RUN, "--job", LOG_JOB))], setup_seconds=1)


def answer(reply: dict[str, Any], _options: dict[str, list[str]]) -> dict[str, Any]:
    """A stand-in handler that answers every call with ``reply``."""
    return reply


def refuse(code: str, _options: dict[str, list[str]]) -> dict[str, Any]:
    """A stand-in handler that refuses every call with ``code``."""
    raise StandInError(code)


def streams_read(host: LogHost) -> list[str]:
    """The streams of the logged log reads, in order."""
    return [call["options"]["--log-stream-name"][0] for call in operations(host, {"get-log-events"})]


def quiet_read_only(host: LogHost, text: str) -> bool:
    """Only read calls were sent, no task changed, and the output holds no ARN, account ID or full task ID."""
    reads = {call["operation"] for call in host.log} <= LOG_CHECK_READS and all(task["status"] == "RUNNING" for task in host.tasks.values())
    return reads and not ARN_OR_ACCOUNT.search(text) and ACCOUNT_MARK not in text and "abababab" not in text


def refused(result: tuple[int, str], host: LogHost, reason: str, reads: int = 0) -> bool:
    """The check ended 1 with the reason, after exactly ``reads`` log reads, read only and with no ARN."""
    code, text = result
    return code == 1 and text.startswith("log-check failed: ") and reason in text and len(streams_read(host)) == reads and quiet_read_only(host, text)


def log_check_other_run_is_no_proof() -> dict[str, bool]:
    host, stream = job_log_host()
    host.write(stream, [FRESH_MS - 1])
    other = f"{LOG_JOB}/dbt/{host.launch(OTHER_LOG_RUN)}"
    host.write(other, [FRESH_MS])
    named = log_check(host)
    checks = {
        "the named run without a fresh event fails": refused(named, host, "no log event of silver", reads=2),
        "only the stream of the named run's task is read": set(streams_read(host)) == {stream},
        "no task list is read": not operations(host, {"list-tasks"}),
    }
    host.log.clear()
    code, _ = log_check(host, "--run-id", OTHER_LOG_RUN, "--job", LOG_JOB)
    return {**checks, "the other run passes on its own stream": code == 0 and set(streams_read(host)) == {other}}


def log_check_needs_the_started_task() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    arn = f"{ACCOUNT_MARK}task/{CLUSTER}/{'ab' * 16}"
    for label, value in (
        ("empty", ""),
        ("cut", arn.rsplit("/", 1)[0] + "/"),
        ("two", f"{arn} {arn}"),
        ("container instance", arn.replace("task/", "container-instance/")),
    ):
        host, stream = job_log_host(task_arn=value)
        host.write(stream, [FRESH_MS])
        checks[f"a started record with a task ARN that is {label} fails"] = refused(log_check(host), host, "names no valid task")
    for label, event, reason in (("claim", "claim.json", "no launch of silver is recorded"), ("started record", "02/started.json", "has no started record")):
        host, stream = job_log_host()
        host.write(stream, [FRESH_MS])
        del host.objects[f"{RECORDS}/{LOG_RUN}/{LOG_JOB}/{event}"]
        checks[f"a run with no {label} fails"] = refused(log_check(host), host, reason)
    host, _ = job_log_host()
    host.objects[f"{RECORDS}/{LOG_RUN}/{LOG_JOB}/02/started.json"] = "{}"
    checks["a malformed started record fails"] = refused(log_check(host), host, "launch records cannot be read")
    host, _ = job_log_host({"deny_records"})
    checks["a refused record read fails"] = refused(log_check(host), host, "launch records cannot be read")
    return checks


def log_check_records_are_the_run_s_own() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    end = {"event": "end", "outcome": "succeeded", "exit_code": 0, "reason": "done"}
    unread = "the launch records cannot be read (launch record "
    changes: dict[str, tuple[str, dict[str, Any]]] = {
        "a claim of another run": ("claim", {"run_id": OTHER_LOG_RUN}),
        "a claim of another job": ("claim", {"job": "gold"}),
        "a record of another event in place of the claim": ("claim", {"event": "intent"}),
        "a started record of another run": ("started", {"run_id": OTHER_LOG_RUN}),
        "a started record of another job": ("started", {"job": "gold"}),
        "a started record of another attempt": ("started", {"attempt": 1}),
        "a record of another event in place of the started record": ("started", end),
    }
    for label, (event, fields) in changes.items():
        host, stream = job_log_host()
        host.write(stream, [FRESH_MS - 1])
        other = host.add_task(NAMES.of(LOG_JOB))
        host.write(f"{LOG_JOB}/dbt/{other.rsplit('/', 1)[-1]}", [FRESH_MS])
        host.change_record("started", {"task_arn": other})
        control = log_check(host)[0] == 0
        host.log.clear()
        host.change_record(event, fields)
        result = log_check(host)
        checks[f"{label} fails and shows none of its values"] = (
            control
            and refused(result, host, f"{unread}{RECORDS}/{LOG_RUN}/{LOG_JOB}/{'claim' if event == 'claim' else '02/started'}.json is invalid")
            and not any(value in result[1] for value in (OTHER_LOG_RUN, "gold", "intent", suffix(other)))
        )
    return checks


def damaged_record(fault: str) -> dict[str, bool]:
    """Whether the check fails with its reason when the read of the claim, or of the started record, has ``fault``."""
    checks: dict[str, bool] = {}
    for event in ("claim", "started"):
        host, stream = job_log_host({f"{fault}:{event}"})
        host.write(stream, [FRESH_MS])
        host.objects = {key: f"{text}\n" for key, text in host.objects.items()}
        checks[f"the {event} record: the check fails"] = refused(log_check(host), host, "launch records cannot be read (launch record store: ")
    return checks


def log_check_records_are_read_whole() -> dict[str, bool]:
    checks = {f"one byte short and still JSON, {label}": ok for label, ok in damaged_record("short_record").items()}
    lengths: dict[str, Callable[[int], object] | None] = {"no length": None, "a length that is text": str, "a length that is a decimal number": float}
    for label, length in lengths.items():
        host, stream = job_log_host()
        host.write(stream, [FRESH_MS])
        host.record_length = length
        checks[f"a record reply with {label} fails"] = refused(log_check(host), host, "launch records cannot be read (launch record store: ")
    return checks


def log_check_needs_the_record_file() -> dict[str, bool]:
    return {f"a reply of success and no file, {label}": ok for label, ok in damaged_record("no_record_file").items()}


def malformed_page(replies: dict[str, dict[str, Any]]) -> dict[str, bool]:
    """Whether the check fails when a page with a fresh event is followed by each reply, and passes when the same page is followed by a repeated token."""
    checks: dict[str, bool] = {}
    for label, reply in replies.items():
        host, stream = job_log_host()
        host.write(stream, [FRESH_MS])
        answer_later_pages(host, JOBS_LOG_GROUP, reply)
        checks[f"{label} after a fresh page fails"] = refused(log_check(host), host, "log page", reads=2)
    host, stream = job_log_host()
    host.write(stream, [FRESH_MS])
    answer_later_pages(host, JOBS_LOG_GROUP, {"events": [], "nextForwardToken": "f/1"})
    return {**checks, "control: a repeated token ends the log": log_check(host)[0] == 0}


def log_check_needs_the_token_of_every_page() -> dict[str, bool]:
    return malformed_page(
        {
            "an empty reply": {},
            "no token": {"events": []},
            "a null token": {"events": [], "nextForwardToken": None},
            "an empty token": {"events": [], "nextForwardToken": ""},
            "a token that is a number": {"events": [], "nextForwardToken": 1},
        }
    )


def log_check_needs_the_events_of_every_page() -> dict[str, bool]:
    lists: dict[str, Any] = {
        "a null event list": None,
        "an event list that is text": "",
        "an event list that is an object": {},
        "a null event": [None],
        "an event that is text": ["a line"],
        "a list as an event beside a good one": [{"ingestionTime": FRESH_MS}, []],
    }
    replies = {label: {"events": events, "nextForwardToken": "f/1"} for label, events in lists.items()}
    return malformed_page({"no event list": {"nextForwardToken": "f/1"}, **replies})


def log_check_reads_every_page() -> dict[str, bool]:
    host, stream = job_log_host()
    host.write(stream, [FRESH_MS - 1], [], [FRESH_MS])
    code, text = log_check(host)
    return {
        "the one fresh event after an empty page passes": code == 0,
        "the count is the fresh event alone": "1 log event" in text,
        "every page was read": len(streams_read(host)) == 4,
    }


def log_check_without_fresh_event_fails() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    host, _ = job_log_host()
    checks["no stream"] = refused(log_check(host), host, "no log stream", reads=1)
    pages: dict[str, list[Any]] = {
        "an empty stream": [],
        "only events before the time": [FRESH_MS - 1, FRESH_MS - 60_000],
        "an event without an ingestion time": [None],
        "an ingestion time that is text": [str(FRESH_MS)],
        "an ingestion time that is a decimal number": [FRESH_MS + 0.5],
        "an ingestion time that is a boolean": [True],
    }
    for label, page in pages.items():
        host, stream = job_log_host()
        host.write(stream, page)
        checks[label] = refused(log_check(host), host, f"no log event of silver {stream[-8:]} was received at or after {AFTER}", reads=2)
    return checks


def log_check_refused_read_fails() -> dict[str, bool]:
    host, stream = job_log_host({"deny_log:dbt"})
    host.write(stream, [FRESH_MS])
    alone = refused(log_check(host), host, "AccessDeniedException", reads=1)
    host, stream = job_log_host({"deny_log:guard"})
    host.define(NAMES.of(LOG_JOB), {"dbt": LOG_JOB, "guard": LOG_JOB})
    host.write(stream, [FRESH_MS])
    return {
        "a refused read fails": alone,
        "a refused read of one stream fails beside a fresh event in another": refused(log_check(host), host, "AccessDeniedException", reads=3),
    }


def log_check_service_needs_one_task() -> dict[str, bool]:
    target = ("--service", LOG_SERVICE)
    host, arns = service_log_host()
    host.add_task(NAMES.of(LOG_JOB))
    code, text = log_check(host, *target)
    listing = operations(host, {"list-tasks"})[0]["options"]
    described = [call["options"] for call in operations(host, {"describe-services"})]
    checks = {
        "the listing names the project cluster": listing["--cluster"] == [CLUSTER],
        "the service description names the project cluster and the service": [(item["--cluster"], item["--services"]) for item in described]
        == [([CLUSTER], [SERVICES[LOG_SERVICE]])],
        "a service with one running task passes": code == 0 and suffix(arns[0]) in text and LOG_SERVICE in text and quiet_read_only(host, text),
        "the listing names the service and running tasks": listing["--service-name"] == [SERVICES[LOG_SERVICE]] and listing["--desired-status"] == ["RUNNING"],
        "the listing turns off the CLI's own joining": "--no-paginate" in listing,
    }
    for count in (0, 2):
        host, _ = service_log_host(tasks=count)
        checks[f"{count} running tasks fail"] = refused(log_check(host, *target), host, f"{count} running tasks")
    host, _ = service_log_host({"page_size:1"}, tasks=2)
    checks["a first page of two fails"] = refused(log_check(host, *target), host, "not read to its end")
    replies: dict[str, tuple[dict[str, Any], str]] = {
        "a reply without taskArns": ({}, "lacks taskArns"),
        "one task and a page token": ({"taskArns": arns, "nextToken": "more"}, "not read to its end"),
        "a malformed task ARN": ({"taskArns": [f"{arns[0]} "]}, "invalid taskArns"),
    }
    for label, (reply, reason) in replies.items():
        host, _ = service_log_host()
        host.handlers[("ecs", "list-tasks")] = partial(answer, reply)
        checks[f"{label} fails"] = refused(log_check(host, *target), host, reason)
    for fault, label in (("no_primary", "no PRIMARY definition"), ("two_primary", "two PRIMARY deployments")):
        host, _ = service_log_host({fault})
        checks[f"a service with {label} fails"] = refused(log_check(host, *target), host, "names no task definition")
    host, _ = service_log_host()
    pasted = log_check(host, "--service", arns[0])
    checks["an unknown service fails before any call and is not repeated"] = refused(pasted, host, "no such service") and not host.log
    return checks


def log_check_streams_come_from_the_definition() -> dict[str, bool]:
    host, job = LogHost(), "silver_checks"
    task = host.launch(LOG_RUN, job)
    host.define(NAMES.of(job), {"fetch": "silver", "dbt": "silver"})
    host.write(f"silver/dbt/{task}", [FRESH_MS, FRESH_MS + 1])
    code, text = log_check(host, "--run-id", LOG_RUN, "--job", job)
    checks = {
        "a job that logs under its base job's prefix passes": code == 0 and "2 log event" in text,
        "each container's stream is the definition's": list(dict.fromkeys(streams_read(host))) == [f"silver/fetch/{task}", f"silver/dbt/{task}"],
        "the definition is the job's host family": operations(host, {"describe-task-definition"})[0]["options"]["--task-definition"] == [NAMES.of(job)],
    }
    logging = {"logDriver": "awslogs", "options": {"awslogs-group": JOBS_LOG_GROUP, "awslogs-stream-prefix": LOG_JOB}}
    definitions: dict[str, Any] = {
        "no container": [],
        "no container list": None,
        "no container that logs to CloudWatch": [{"name": "dbt", "logConfiguration": {"logDriver": "json-file"}}],
        "a container with no stream prefix": [{"name": "dbt", "logConfiguration": {**logging, "options": {"awslogs-group": JOBS_LOG_GROUP}}}],
        "a container with no log group": [{"name": "dbt", "logConfiguration": {**logging, "options": {"awslogs-stream-prefix": LOG_JOB}}}],
        "a container with no name beside a good one": [{"name": "dbt", "logConfiguration": logging}, {"logConfiguration": logging}],
    }
    for label, containers in definitions.items():
        host, stream = job_log_host()
        host.write(stream, [FRESH_MS])
        host.definitions[NAMES.of(LOG_JOB)] = containers
        checks[f"a definition with {label} fails"] = refused(log_check(host), host, "the task definition names no")
    host, stream = job_log_host()
    host.write(stream, [FRESH_MS])
    host.definitions[NAMES.of(LOG_JOB)].insert(0, {"name": "local"})
    return {**checks, "a container with no log options is passed over": log_check(host)[0] == 0}


def log_check_refuses_bad_options() -> dict[str, bool]:
    run, job = ("--run-id", LOG_RUN), ("--job", LOG_JOB)
    late = f"{EPOCH + timedelta(seconds=WALL_SECONDS + 1):%Y-%m-%dT%H:%M:%SZ}"
    form, pair = "a UTC time has the form", "--run-id and --job go together"
    bad: dict[str, tuple[str, tuple[str, ...], str]] = {
        "an empty time": ("", (*run, *job), form),
        "a date alone": (AFTER[:10], (*run, *job), form),
        "a time with no zone": (AFTER[:-1], (*run, *job), form),
        "a time with another offset": (AFTER[:-1] + "-08:00", (*run, *job), form),
        "a time with short fields": ("2026-11-17T8:1:2Z", (*run, *job), form),
        "a time in the future": (late, (*run, *job), "--after is in the future"),
        "a run without a job": (AFTER, run, pair),
        "a job without a run": (AFTER, job, "one of the arguments --service --run-id is required"),
        "a service and a run": (AFTER, ("--service", LOG_SERVICE, *run, *job), "not allowed with argument --service"),
        "a service and a job": (AFTER, ("--service", LOG_SERVICE, *job), pair),
        "a run ID of no known form": (AFTER, ("--run-id", "../silver_abcdef01", *job), "no run ID"),
        "a job of no known form": (AFTER, (*run, "--job", "silver/../gold"), "no job name"),
        "a job with an account-like number": (AFTER, (*run, "--job", f"x_{'1' * 12}"), "no job name"),
    }
    checks: dict[str, bool] = {}
    for label, (after, target, reason) in bad.items():
        host, stream = job_log_host()
        host.write(stream, [FRESH_MS])
        code, text = log_check(host, *target, after=after)
        checks[f"{label} is refused before any call"] = code == 2 and reason in text and not host.log and host.now == 0
    pairs = {"--after": AFTER, "--service": LOG_SERVICE, "--run-id": LOG_RUN, "--job": LOG_JOB}
    for option, value in pairs.items():
        target = ("--service", LOG_SERVICE) if option == "--service" else (*run, *job)
        for form, extra in (("", (option, value)), (" in its joined form", (f"{option}={value}",))):
            host, stream = job_log_host()
            host.write(stream, [FRESH_MS])
            code, text = log_check(host, *target, *extra)
            checks[f"a repeated {option}{form} is refused before any call"] = (
                code == 2 and f"argument {option}: given more than once" in text and not host.log and host.now == 0
            )
    host, stream = job_log_host()
    host.write(stream, [FRESH_MS + WALL_SECONDS * 1000])
    now = f"{EPOCH + timedelta(seconds=WALL_SECONDS):%Y-%m-%dT%H:%M:%SZ}"
    return {**checks, "the time of the command's start is accepted": log_check(host, after=now)[0] == 0}


def extra_words_are_refused_and_not_shown() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    target = ("log-check", "--after", AFTER, "--run-id", LOG_RUN, "--job", LOG_JOB)
    arn = f"{ACCOUNT_MARK}task/{CLUSTER}/{'ab' * 16}"
    for command in (("list",), ("stop",), target):
        for label, words in (
            ("an extra word", (*command, arn)),
            ("an unknown option", (*command, f"--unknown={arn}")),
            ("an extra word before the command", (arn, *command)),
            ("an option in the place of the command", ("--", f"--unknown={arn}", *command)),
            ("a value given to the help option", (command[0], f"--help={arn}", *command[1:])),
            ("an option with no name", (command[0], f"--={arn}", *command[1:])),
        ):
            host, stream = job_log_host()
            host.write(stream, [FRESH_MS])
            code, text = run_main_shown(host, list(words), setup_seconds=1)
            checks[f"{command[0]}: {label} is refused before any call"] = code == 2 and not host.log and host.now == 0
            checks[f"{command[0]}: {label} is not shown"] = "error: " in text and not ARN_OR_ACCOUNT.search(text) and "abab" not in text and arn not in text
    return checks


def error_line_shows_no_account_number() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    commands = {"list": "list-tasks", "stop": "list-tasks", "log-check": "get-log-events"}
    for command, operation in commands.items():
        host, stream = job_log_host()
        host.write(stream, [FRESH_MS])
        service = "logs" if operation == "get-log-events" else "ecs"
        host.handlers[(service, operation)] = partial(refuse, f"Denied{'1' * 12}")
        code, text = log_check(host) if command == "log-check" else run_main_shown(host, [command], setup_seconds=1)
        checks[f"{command}: a provider code with an account number fails without the number"] = (
            code == 1 and text.startswith(f"{command} failed: ") and f"{operation} failed" in text and "1" * 12 not in text
        )
        checks[f"{command}: the number is replaced and the rest of the code stays"] = "Deniedunnamed" in text
    return checks


def log_check_output_and_calls() -> dict[str, bool]:
    host, stream = job_log_host()
    host.write(stream, [FRESH_MS, FRESH_MS + 1, FRESH_MS - 1])
    code, text = log_check(host)
    calls = [call["operation"] for call in host.log]
    again = log_check(host)
    return {
        "a pass exits 0": code == 0,
        "the one line names the job, the ID suffix, the count and the time": text
        == f"log_check: silver {stream[-8:]}: 2 log event(s) received at or after {AFTER}\n",
        "only read calls, no ARN, no account ID and no full task ID": quiet_read_only(host, text),
        "the check read a definition and a stream": {"get-object", "describe-task-definition", "get-log-events"} == set(calls),
        "a second run gives the same answer": again == (code, text) and quiet_read_only(host, again[1]),
    }


def log_check_shares_the_deadline() -> dict[str, bool]:
    host, stream = job_log_host({"endless_log"})
    host.write(stream, [FRESH_MS])
    code, text = log_check(host)
    late, late_stream = job_log_host()
    late.write(late_stream, [FRESH_MS])
    late_code, _ = run_main_shown(late, ["log-check", "--after", AFTER, "--run-id", LOG_RUN, "--job", LOG_JOB], setup_seconds=120)
    ends: dict[int, tuple[int, str]] = {}
    for second in (120, 121):
        slow, slow_stream = job_log_host({f"late_end:{second}"})
        slow.write(slow_stream, [FRESH_MS])
        ends[second] = log_check(slow)
    return {
        "a last page at second 120 is in time": ends[120][0] == 0,
        "a last page at second 121 fails and names the deadline": ends[121][0] == 1 and "deadline" in ends[121][1] and "log_check: " not in ends[121][1],
        "a log that never ends fails, also after a fresh event": code == 1 and "deadline" in text and quiet_read_only(host, text),
        "it ends within the 120 s bound": host.now <= 120 + PAGE_SECONDS,
        "no call is given more than the time left": all(call["timeout"] <= 120 - call["at"] for call in host.log),
        "a setup that used the time fails and sends no call": late_code == 1 and not late.log,
    }


CASES: dict[str, Callable[[], dict[str, bool]]] = {
    "listing_follows_pages": listing_follows_pages,
    "listing_skips_other_tasks": listing_skips_other_tasks,
    "listing_is_read_only": listing_is_read_only,
    "other_name_forms_untouched": other_name_forms_untouched,
    "listing_in_chunks": listing_in_chunks,
    "listing_token_loop": listing_token_loop,
    "listing_ghost_task": listing_ghost_task,
    "stop_waits_for_stopped": stop_waits_for_stopped,
    "stop_not_stopped_fails_in_bound": stop_not_stopped_fails_in_bound,
    "stop_deadline_with_slow_calls": stop_deadline_with_slow_calls,
    "listing_deadline_with_slow_calls": listing_deadline_with_slow_calls,
    "an_earlier_deadline_of_the_session_ends_the_listing": an_earlier_deadline_of_the_session_ends_the_listing,
    "writer_refused_without_confirmation": writer_refused_without_confirmation,
    "writer_confirmed_stop": writer_confirmed_stop,
    "confirmation_covers_only_named": confirmation_covers_only_named,
    "stop_task_that_vanishes": stop_task_that_vanishes,
    "stop_failure_does_not_hide_others": stop_failure_does_not_hide_others,
    "stop_rerun": stop_rerun,
    "stop_retry_finishes_stopping_tasks": stop_retry_finishes_stopping_tasks,
    "stop_retry_still_running_fails": stop_retry_still_running_fails,
    "listing_shows_stopping_tasks": listing_shows_stopping_tasks,
    "listing_pages_both_statuses": listing_pages_both_statuses,
    "writer_classified_by_definition": writer_classified_by_definition,
    "mismatch_refused_every_way": mismatch_refused_every_way,
    "missing_definition_refuses": missing_definition_refuses,
    "mismatch_output_privacy": mismatch_output_privacy,
    "malformed_family_refused": malformed_family_refused,
    "mismatch_short_family_privacy": mismatch_short_family_privacy,
    "stop_failed_call_is_described": stop_failed_call_is_described,
    "stop_lost_reply_is_confirmed": stop_lost_reply_is_confirmed,
    "setup_counts_toward_the_deadline": setup_counts_toward_the_deadline,
    "lookups_share_the_deadline": lookups_share_the_deadline,
    "setup_that_used_the_time_sends_no_call": setup_that_used_the_time_sends_no_call,
    "setup_within_the_bound_runs": setup_within_the_bound_runs,
    "stale_confirmation_on_empty_cluster": stale_confirmation_on_empty_cluster,
    "stale_confirmation_beside_job_tasks": stale_confirmation_beside_job_tasks,
    "output_privacy": output_privacy,
    "log_check_other_run_is_no_proof": log_check_other_run_is_no_proof,
    "log_check_needs_the_started_task": log_check_needs_the_started_task,
    "log_check_records_are_the_run_s_own": log_check_records_are_the_run_s_own,
    "log_check_records_are_read_whole": log_check_records_are_read_whole,
    "log_check_needs_the_record_file": log_check_needs_the_record_file,
    "log_check_needs_the_token_of_every_page": log_check_needs_the_token_of_every_page,
    "log_check_needs_the_events_of_every_page": log_check_needs_the_events_of_every_page,
    "log_check_reads_every_page": log_check_reads_every_page,
    "log_check_without_fresh_event_fails": log_check_without_fresh_event_fails,
    "log_check_refused_read_fails": log_check_refused_read_fails,
    "log_check_service_needs_one_task": log_check_service_needs_one_task,
    "log_check_streams_come_from_the_definition": log_check_streams_come_from_the_definition,
    "log_check_refuses_bad_options": log_check_refuses_bad_options,
    "extra_words_are_refused_and_not_shown": extra_words_are_refused_and_not_shown,
    "error_line_shows_no_account_number": error_line_shows_no_account_number,
    "log_check_output_and_calls": log_check_output_and_calls,
    "log_check_shares_the_deadline": log_check_shares_the_deadline,
}
