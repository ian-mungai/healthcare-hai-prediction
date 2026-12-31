"""Host session cases for the report at the end of a production ``start`` on the DAGs that have a schedule and are paused.

The report reads what the host state exporter of the running monitoring task last said about the Airflow DAG list. It never fails a start, never stops the
host and starts nothing. What it cannot read is unknown, never "none paused". A set outside production has no schedule on purpose, so its start says nothing.
Every case runs the real ``start`` against the stand-in host and replaces only the log of the monitoring task. The cases join ``host_session_cases.CASES``.
"""

from __future__ import annotations

import importlib
import itertools
from collections.abc import Callable, Sequence
from dataclasses import replace
from typing import Any
from unittest import mock

from monitoring.scheduled_dags import scheduled_dags
from scripts.infrastructure import host_session_prometheus_cases as prometheus
from scripts.infrastructure.host_session_stand_in import StandInError, StandInHost

MONITORING_LOG_GROUP = "stand-in-monitoring-log-group"
FAILED = "event=exporter_source_failed source=airflow reason=SourceError"
RELAY_FAILED = "event=exporter_relay_failed reason=HTTP_500"
OTHER_FAILED = "event=exporter_source_failed source=openmetadata reason=SourceError"
OUTSIDE = "stand-in_name"
EMPTY_CATALOG = "postgres_databases: database polaris created empty, no completed dump"
SWITCH_ON = "bash scripts/open_ui.sh airflow"
SCHEDULED = scheduled_dags()
EVERY, FIRST, OTHERS = ",".join(SCHEDULED), SCHEDULED[0], ",".join(SCHEDULED[1:])  # as the exporter writes them
MISSING = f"event=exporter_source_failed source=airflow reason=MissingDags missing={FIRST}"
WRITES = ("set-desired-capacity", "run-task", "update-service", "stop-task", "put-object", "delete-object")


def said(paused: str, active: str) -> str:
    return f"event=exporter_scheduled_dags paused={paused} active={active}"


def build(reads: Sequence[object], environment: str = "prod") -> tuple[StandInHost, Any, list[str]]:
    """A host with a monitoring task whose exporter log is ``reads[n]`` at the n-th reading and the last one after that: a list of lines, or an error that
    the reading raises."""
    host, session, lines = prometheus.build()
    session.names = replace(session.names, monitoring_log_group=MONITORING_LOG_GROUP)
    session.environment = environment
    genuine, count = host.handlers[("logs", "get-log-events")], itertools.count()

    def handler(options: dict[str, list[str]]) -> dict[str, Any]:
        if options["--log-group-name"] != [MONITORING_LOG_GROUP]:
            return dict(genuine(options))
        task = options["--log-stream-name"][0].removeprefix("host_state_exporter/host_state_exporter/")
        if not any(arn.endswith(f"/{task}") and item.get("group") == f"service:{prometheus.MONITORING}" for arn, item in host.tasks.items()):
            raise StandInError("ResourceNotFoundException")
        if "--next-token" in options:
            return {"events": [], "nextForwardToken": "f/1"}
        answer = reads[min(next(count), len(reads) - 1)]
        if isinstance(answer, BaseException):
            raise answer
        return {"events": [{"message": line} for line in answer] if isinstance(answer, list) else answer, "nextForwardToken": "f/1"}

    host.handlers[("logs", "get-log-events")] = handler
    return host, session, lines


def report(lines: list[str]) -> list[str]:
    return [line.removeprefix("paused_dags: ") for line in lines if line.startswith("paused_dags: ")]


def monitoring_reads(host: StandInHost) -> list[int]:
    return [index for index, entry in enumerate(host.log) if entry["options"].get("--log-group-name") == [MONITORING_LOG_GROUP]]


def nothing_changed_after_the_report_began(host: StandInHost) -> bool:
    reads = monitoring_reads(host)
    return bool(reads) and host.desired == 1 and not any(entry["operation"] in WRITES for entry in host.log[reads[0] :])


def a_start_names_every_paused_dag_that_has_a_schedule() -> dict[str, bool]:
    host, session, lines = build([[OTHER_FAILED, FAILED, said(EVERY, "-"), OTHER_FAILED, RELAY_FAILED]])
    session.start()
    both = report(lines)
    other_host, other, other_lines = build([[said("-", EVERY), said(FIRST, OTHERS)]])
    other.start()
    one = report(other_lines)
    return {
        "both paused DAGs are named in one message": len(both) == 1 and both[0].startswith(f"{', '.join(SCHEDULED)}: "),
        "the message is the last one of the start": lines[-1] == f"paused_dags: {both[0]}",
        "it says how to switch a DAG on": SWITCH_ON in both[0] and "switch" in both[0],
        "it says that nothing failed and nothing was started": "Nothing failed and nothing was started" in both[0],
        "the newest line of the exporter counts and a DAG that is on is not named": len(one) == 1
        and one[0].startswith(f"{FIRST}: ")
        and not any(name in one[0] for name in SCHEDULED[1:]),
        "the host stays on and nothing changes after the report began": nothing_changed_after_the_report_began(host)
        and nothing_changed_after_the_report_began(other_host),
    }


def a_start_with_every_scheduled_dag_on_says_so() -> dict[str, bool]:
    host, session, lines = build([[said("-", EVERY)]])
    session.start()
    return {
        "every DAG that has a schedule is named as on": report(lines) == [f"none; on: {', '.join(SCHEDULED)}"],
        "the host stays on": nothing_changed_after_the_report_began(host),
    }


def a_start_waits_for_the_first_good_reading() -> dict[str, bool]:
    host, session, lines = build([[], [FAILED], [FAILED, MISSING], [FAILED, MISSING, said(EVERY, "-")]])
    session.start()
    return {
        "the reading after an empty log, a failed one and one without an expected DAG counts": [line.split(":")[0] for line in report(lines)]
        == [", ".join(SCHEDULED)],
        "the log was read once for each of them": len([index for index in monitoring_reads(host) if "--next-token" not in host.log[index]["options"]]) == 4,
    }


def a_reading_that_cannot_be_used_is_unknown_and_the_start_succeeds() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    plain = build([[]])[1].names
    without_monitoring = {
        field: {key: value for key, value in getattr(plain, field).items() if key not in ("monitoring", "prometheus_restore")}
        for field in ("services", "one_shot")
    }
    good = said("-", EVERY)
    answers: dict[str, tuple[Sequence[object], dict[str, Any]]] = {
        "a failed read newer than a good one": ([[good, FAILED]], {}),
        "a newest line that is cut in its last DAG": ([[good, said("-", EVERY)[:-1]]], {}),
        "a newest line that is cut in its first word": ([[good, "event=exporter_sched"]], {}),
        "a newest failure that is cut": ([[good, FAILED[:45]]], {}),
        "a newest line with more behind it": ([[good, f"{good} x"]], {}),
        "a newest line that names a DAG twice": ([[good, said(FIRST, EVERY)]], {}),
        "a newest line that names a DAG outside the set": ([[good, said("-", f"{EVERY},{OUTSIDE}")]], {}),
        "a newest line without its first list": ([[good, said("", EVERY)]], {}),
        "a newest line that is not the exporter's": ([[good, "Traceback (most recent call last):"]], {}),
        "an empty log": ([[]], {}),
        "a log of the other sources only": ([[OTHER_FAILED, RELAY_FAILED]], {}),
        "a log that is refused": ([StandInError("AccessDeniedException")], {}),
        "a log page that is no list": ([{"message": good}], {}),
        "no monitoring service": ([[good]], without_monitoring),
        "no monitoring log group": ([[good]], {"monitoring_log_group": ""}),
    }
    for name, (reads, missing) in answers.items():
        host, session, lines = build(reads)
        session.names = replace(session.names, **missing)
        session.start()
        text = report(lines)
        begun = next(entry["at"] for entry in reversed(host.log) if entry["operation"] in WRITES)
        checks[f"{name}: unknown, with the place to look"] = len(text) == 1 and text[0].startswith("unknown: ") and SWITCH_ON in text[0]
        checks[f"{name}: no DAG is named as on or paused"] = len(text) == 1 and "on: " not in text[0] and OUTSIDE not in text[0]
        checks[f"{name}: the host stays on and the wait is bounded"] = host.desired == 1 and host.now - begun <= 420
        checks[f"{name}: the log is read only when the stack has one"] = any(
            entry["operation"] == "get-log-events" and entry["options"]["--log-group-name"] in ([MONITORING_LOG_GROUP], [""], []) for entry in host.log
        ) is not bool(missing)
    return checks


def a_reading_without_an_expected_dag_is_unknown_and_names_it() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for name, line in {
        "a reading of the others only": said("-", OTHERS),
        "a failure that names it": MISSING,
        "a paused one beside it": said(OTHERS, "-"),
    }.items():
        host, session, lines = build([[said("-", EVERY), line]])
        session.start()
        text = report(lines)
        checks[f"{name} is unknown"] = len(text) == 1 and text[0].startswith("unknown: ") and host.desired == 1
        checks[f"{name} names the missing DAG and no other"] = len(text) == 1 and FIRST in text[0] and not any(other in text[0] for other in SCHEDULED[1:])
    return checks


def a_set_that_cannot_be_read_is_unknown() -> dict[str, bool]:
    module: Any = importlib.import_module("scripts.infrastructure.host_session")
    host, session, lines = build([[said("-", EVERY)]])
    with mock.patch.object(module, "scheduled_dags", side_effect=ValueError("no DAG file gives a DAG a schedule")):
        session.start()
    return {"without the expected set nothing is called on": len(report(lines)) == 1 and report(lines)[0].startswith("unknown: ") and host.desired == 1}


def a_closed_output_does_not_fail_the_start() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for name, read in {"a good reading": [said(EVERY, "-")], "no reading": []}.items():
        host, session, lines = build([read])
        refused: list[str] = []

        def closed(line: str, lines: list[str] = lines, refused: list[str] = refused) -> None:
            if line.startswith("paused_dags: "):
                refused.append(line)
                raise BrokenPipeError
            lines.append(line)

        session.report = closed
        session.start()
        checks[f"{name}: the start succeeds although its last line is refused"] = len(refused) == 1 and lines != [] and host.desired == 1
        checks[f"{name}: the earlier writer is back"] = session.report is closed
    return checks


def two_monitoring_tasks_are_unknown() -> dict[str, bool]:
    host, session, lines = build([[said("-", EVERY)]])
    host.add_task(prometheus.MONITORING, "service:another")
    genuine = host.handlers[("ecs", "list-tasks")]

    def both(options: dict[str, list[str]]) -> dict[str, Any]:
        found = dict(genuine(options))
        if options.get("--service-name") == [prometheus.MONITORING] and session.services_ready and options.get("--desired-status") == ["RUNNING"]:
            found["taskArns"] = [*found["taskArns"], *(arn for arn, task in host.tasks.items() if task.get("group") == "service:another")]
        return found

    host.handlers[("ecs", "list-tasks")] = both
    session.start()
    return {"no task is picked by chance": len(report(lines)) == 1 and report(lines)[0].startswith("unknown: ") and host.desired == 1}


def a_signal_during_the_reading_leaves_the_host_on() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    module: Any = importlib.import_module("scripts.infrastructure.host_session")
    for name, error in (("an interrupt", KeyboardInterrupt()), ("a termination", module.TerminationRequested("stand-in"))):
        host, session, lines = build([error])
        session.start()
        checks[f"{name} ends the reading as unknown and changes nothing"] = [line.split(":")[0] for line in report(lines)] == ["unknown"] and (
            nothing_changed_after_the_report_began(host)
        )
    return checks


def a_set_without_a_schedule_reports_nothing() -> dict[str, bool]:
    host, session, lines = build([[said(EVERY, "-")]], "dev")
    session.start()
    production, other, other_lines = build([[said(EVERY, "-")]])
    other.start()
    return {
        "a set outside production says nothing and reads no log": report(lines) == [] and monitoring_reads(host) == [] and host.desired == 1,
        "the same host in production reports": len(report(other_lines)) == 1 and monitoring_reads(production) != [],
    }


def a_first_start_without_a_catalog_reports_too() -> dict[str, bool]:
    host, session, lines = build([[said(EVERY, "-")]])
    with mock.patch.object(host, "setup_lines", lambda: [EMPTY_CATALOG, host.closing_line()]):
        session.start(new_databases=True)
    return {
        "the catalog commands are named first and the paused DAG last": any(line.startswith("next_command_1") for line in lines)
        and lines[-1].startswith(f"paused_dags: {', '.join(SCHEDULED)}: "),
        "the host stays on": host.desired == 1,
    }


def a_failed_start_reports_its_failure_only() -> dict[str, bool]:
    host, session, lines = build([[said(EVERY, "-")]])
    host.faults.add("exit_code:prometheus_restore=1")
    message = prometheus.failure(session.start)
    return {"no report follows a failed start": message is not None and report(lines) == [] and monitoring_reads(host) == [] and host.desired == 0}


CASES: dict[str, Callable[[], dict[str, bool]]] = {
    "paused_dags_named": a_start_names_every_paused_dag_that_has_a_schedule,
    "paused_dags_all_on": a_start_with_every_scheduled_dag_on_says_so,
    "paused_dags_first_good_reading": a_start_waits_for_the_first_good_reading,
    "paused_dags_unknown": a_reading_that_cannot_be_used_is_unknown_and_the_start_succeeds,
    "paused_dags_missing_one": a_reading_without_an_expected_dag_is_unknown_and_names_it,
    "paused_dags_set_unreadable": a_set_that_cannot_be_read_is_unknown,
    "paused_dags_closed_output": a_closed_output_does_not_fail_the_start,
    "paused_dags_two_monitoring_tasks": two_monitoring_tasks_are_unknown,
    "paused_dags_signal": a_signal_during_the_reading_leaves_the_host_on,
    "paused_dags_no_schedule_outside_production": a_set_without_a_schedule_reports_nothing,
    "paused_dags_first_start": a_first_start_without_a_catalog_reports_too,
    "paused_dags_failed_start": a_failed_start_reports_its_failure_only,
}
