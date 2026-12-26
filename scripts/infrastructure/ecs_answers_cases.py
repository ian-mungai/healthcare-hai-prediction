"""Host session cases for what ECS and the setup log answer: the replies of four ECS operations pass one reader each (``ecs_answers``), and a start follows
two database tasks. The four are update-service with a new deployment, describe-services, list-tasks and describe-tasks.

The table of wrong replies runs a whole ``start`` for each row, because a reader that no caller uses proves nothing. A row that names a field must end the
start with an error that names the call and that field. Not every reply of the table can arrive from ECS; the ones that ECS documents as impossible and
that no reader refuses are named in the text of ``ecs_answers``.
"""

from __future__ import annotations

import copy
import dataclasses
import importlib
import itertools
import json
import tempfile
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import timedelta
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.infrastructure.host_session_restore_cases import (
    POLL,
    SETUP_OK,
    STABLE_DEADLINE,
    Ended,
    RecordHost,
    command_line,
    deployed_at,
    deploying,
    failure,
    host_off_times,
    show_deployments,
)
from scripts.infrastructure.host_session_stand_in import (
    ACCOUNT_MARK,
    BACKUP_FAMILY,
    CLOSING_LINE,
    CLUSTER,
    DATA_LINE,
    EPOCH,
    OPENMETADATA_SERVICE,
    POSTGRES_DEFINITION,
    SERVICES,
    StandInError,
)

Reply = dict[str, Any]
Change = Callable[[Reply], object]
COMMANDS = ("start", "refresh")
OWED = "0f0e0d0c-0b0a-4908-8706-050403020100"
FETCH_LINE = "pg_restore_fetch failed: no completed backup set is usable: the dump of airflow differs from its marker"
Exits = Mapping[str, int | str]
FETCH_FAILED: Exits = {"postgres_restore_fetch": 1, "postgres_databases": "no exit code"}
NOT_STARTED: Exits = {"postgres_restore_fetch": "PENDING", "postgres_databases": "PENDING"}
REASON_LIMIT = 120  # FAILURE_LOG_SECONDS, written here again: a longer limit there must fail the cases
Log = Callable[[float], list[str] | None]
NO_READ = "no read of its log succeeded"
COMMAND_LINES = (("start",), ("start", "--keep-on"), ("refresh",))


def from_second(second: float, late: str, early: list[str] | None) -> Log:
    """A log that holds ``late`` from ``second`` on, counted from its first read, and ``early`` before that (None: the stream does not exist yet)."""
    return lambda age: [*(early or []), late] if age >= second else early


def without_refusal(second: float, error: str = "", later: bool = False) -> str:
    """What a reason says when the newest good read of a log began at the virtual ``second`` and showed no refusal line: that read, the last error line
    that it showed and whether a later read failed."""
    began, seen = f"{EPOCH + timedelta(seconds=second):%Y-%m-%dT%H:%M:%SZ}", f"; the last error line of that read: {error}" if error else ""
    return f"the read of its log that began at {began} showed no refusal line{seen}{'; a later read failed' if later else ''}"


def refused_between(first: float, last: float, lines: list[str]) -> Log:
    """A log that holds ``lines``; the service refuses every read from ``first`` to ``last``, counted from the first read."""

    def log(age: float) -> list[str]:
        if first <= age <= last:
            raise StandInError("ServiceUnavailableException")
        return lines

    return log


@dataclasses.dataclass
class Shown:
    """One database task of the deployment that the command started, as ECS shows it at one time. ``exits`` maps a setup container to its exit code, to "no
    exit code" when it stopped without one, or to its status. ``listed`` holds the desired statuses under which list-tasks shows the task. ``log`` gives the
    lines of a failed setup for the seconds since the first read of that log, or None while the stream does not exist. The log of a setup that ended well has
    its closing line when ``closed`` and the line that shows data in the catalog database when ``data``."""

    number: int
    exits: Exits
    desired: str = "RUNNING"
    last: str = "RUNNING"
    listed: tuple[str, ...] = ("RUNNING",)
    server: str = "RUNNING"
    log: Log = lambda _: [FETCH_LINE]
    closed: bool = True
    data: bool = True

    @property
    def arn(self) -> str:
        return f"{ACCOUNT_MARK}task/{CLUSTER}/postgrestask9{self.number:03d}"

    def containers(self) -> list[Reply]:
        shown: list[Reply] = [{"name": "postgres", "lastStatus": self.server}]
        for name, state in self.exits.items():
            ended = {"lastStatus": "STOPPED", **({"exitCode": state} if isinstance(state, int) else {})}
            shown.append({"name": name, **(ended if isinstance(state, int) or state == "no exit code" else {"lastStatus": state})})
        return shown


def ended_task(number: int, exits: Exits, listed: tuple[str, ...] = ("STOPPED",), last: str = "STOPPED", log: Log = lambda _: [FETCH_LINE]) -> Shown:
    """A task that ECS stopped or is stopping."""
    return Shown(number, exits, "STOPPED", last, listed, "STOPPED", log)


def show_tasks(host: RecordHost, shown: Callable[[float], list[Shown]]) -> dict[str, list[float]]:
    """Let ECS show other database tasks from the next forced deployment on; ``shown`` gets the seconds since then. A task whose setup ended well prints the
    closing line, and every other one its ``log``. The answer holds the times at which the log of each task was read from its start."""
    genuine, begun, reads = dict(host.handlers), host.forced.get(SERVICES["postgres"], 0), dict[str, list[float]]()
    known: dict[str, Shown] = {}

    def tasks() -> list[Shown]:
        if host.forced.get(SERVICES["postgres"], 0) == begun:
            return []
        now = shown(host.now - host.services[SERVICES["postgres"]]["forced_at"])
        known.update({item.arn: item for item in now})
        return now

    def list_tasks(options: dict[str, list[str]]) -> Reply:
        current = tasks()
        if options.get("--service-name") != [SERVICES["postgres"]] or not current:
            return dict(genuine[("ecs", "list-tasks")](options))
        return {"taskArns": [item.arn for item in current if options["--desired-status"][0] in item.listed]}

    def describe_tasks(options: dict[str, list[str]]) -> Reply:
        tasks()
        found: list[Reply] = []
        for arn in options["--tasks"]:
            if arn not in known:
                found += genuine[("ecs", "describe-tasks")](options | {"--tasks": [arn]})["tasks"]
                continue
            item = known[arn]
            status = {"lastStatus": item.last, "desiredStatus": item.desired, "startedBy": host.deployment_id(SERVICES["postgres"])}
            found.append({"taskArn": arn, "taskDefinitionArn": POSTGRES_DEFINITION, **status, "containers": item.containers()})
        return {"tasks": found, "failures": []}

    def log_events(options: dict[str, list[str]]) -> Reply:
        item = next((item for arn, item in known.items() if options["--log-stream-name"][0].endswith(arn.rsplit("/", 1)[-1])), None)
        if item is None:
            return dict(genuine[("logs", "get-log-events")](options))
        if "--next-token" in options:
            return {"events": [], "nextForwardToken": "f/0"}
        times = reads.setdefault(item.arn, [])
        times.append(host.now)
        ended_well = [*([DATA_LINE] if item.data else []), *([host.closing_line()] if item.closed else [])]
        lines = ended_well if item.exits == SETUP_OK else item.log(host.now - times[0])
        if lines is None:
            raise StandInError("ResourceNotFoundException")
        return {"events": [{"message": line} for line in lines], "nextForwardToken": "f/0"}

    host.handlers.update({("ecs", "list-tasks"): list_tasks, ("ecs", "describe-tasks"): describe_tasks, ("logs", "get-log-events"): log_events})
    return reads


def stable(lines: list[str]) -> bool:
    return sum(line.startswith("services_stable") for line in lines) == 1


def fact(number: int, container: str = "postgres_restore_fetch") -> str:
    """What the error says at once about the failed setup of the task ``number``."""
    return f"task {Shown(number, {}).arn[-8:]}: container {container} exited with code 1"


def explained(ended: Ended, *reasons: tuple[int, str]) -> bool:
    """True when the error names each failed setup once, by the end of its task ID, and one reason follows for each: the number of the task and the text."""
    named = [f"task {Shown(number, {}).arn[-8:]}, container postgres_restore_fetch: {text}" for number, text in reasons]
    return ended.code == 1 and ended.reasons == named and all(ended.error.count(fact(number)) == 1 for number, _ in reasons)


def a_failed_setup_never_costs_a_healthy_replacement_its_time() -> dict[str, bool]:
    """The setup of the first task ends with exit code 137 at second 1,035 and its replacement is healthy at second 1,110, 90 seconds before the deadline. The
    log of the first task stays empty for longer than that. In the second variant one poll still sees the failed task as the wanted one."""
    checks: dict[str, bool] = {}
    killed: Exits = {**SETUP_OK, "postgres_databases": 137}
    log = from_second(180, "received a stop signal", [])
    for command, wanted in itertools.product(COMMANDS, (0, POLL)):
        host, _, lines, run = deploying(command)

        def shown(age: float, wanted: int = wanted) -> list[Shown]:
            if age < 1035:
                return [Shown(1, {**SETUP_OK, "postgres_databases": "RUNNING"})]
            if age < 1035 + wanted:
                return [Shown(1, killed, log=log)]
            leaving = ended_task(1, killed, ("RUNNING",), "DEACTIVATING", log) if age < 1095 else ended_task(1, killed, log=log)
            return [leaving, Shown(2, SETUP_OK if age >= 1110 else NOT_STARTED)]

        reads, label = show_tasks(host, shown), f"{command}, {'wanted at first' if wanted else 'stopped by ECS'}"
        message = failure(run)
        checks[f"{label}: it succeeds with the healthy task"] = message is None and stable(lines)
        checks[f"{label}: the log of the failed task is never read"] = Shown(1, {}).arn not in reads and Shown(2, {}).arn in reads
    return checks


Reason = Callable[[int, list[float]], str]


def own_line(number: int, _: list[float]) -> str:
    return refusal(number)


def two_failed_tasks(log: Callable[[int], Log]) -> Callable[[float], list[Shown]]:
    """The first task fails at second 20 and the second one at second 80. No poll sees one before ECS stops it, so only the listing of the stopped tasks shows
    them. ``log`` gives the log of a task by its number."""

    def shown(age: float) -> list[Shown]:
        tasks = [Shown(1, NOT_STARTED, last="PENDING") if age < 20 else ended_task(1, FETCH_FAILED, log=log(1))]
        if age >= 40:
            tasks.append(Shown(2, NOT_STARTED, last="PENDING") if age < 80 else ended_task(2, FETCH_FAILED, log=log(2)))
        return [*tasks, *([Shown(3, NOT_STARTED, last="PENDING")] if age >= 100 else [])]

    return shown


def refusal(number: int) -> str:
    return f"pg_restore_fetch failed: the reason of task {number}"


def ending_order(host: RecordHost, ended: Ended, times: list[float], arguments: tuple[str, ...]) -> bool:
    """True when the logs of the failed setups were read last: after the error is shown and, for a start that turns the host off, after the host is off. That
    start asks for it by its third failed poll."""
    asked, verified = host_off_times(host)
    if not times or min(times) < ended.failed_at:
        return False
    if arguments != ("start",):
        return host.desired == 1 and min(times) == ended.failed_at
    return host.desired == 0 and asked < verified <= min(times)


def two_failed_database_tasks_end_the_command_with_each_reason() -> dict[str, bool]:
    """Each log is read until its refusal line is there or its share of the limit has passed. ``explained`` compares the whole text of each reason. A reason
    without a refusal line names the read that it tells of, by the time at which the stand-in got that read: ``Reason`` gets the number of the task and the
    times of the reads of its log. The last row is the order in which a text about the log itself is false: the line of the first log comes after the
    last read of that log and before the end of its time."""
    checks: dict[str, bool] = {}
    noise = "pg_restore: error: connection to server failed"
    share = REASON_LIMIT // 2
    rows: tuple[tuple[str, Callable[[int], Log], Reason], ...] = (
        ("at the first read", lambda number: from_second(0, refusal(number), []), own_line),
        ("at the first read, the same line for both", lambda _: from_second(0, FETCH_LINE, []), lambda *_: FETCH_LINE),
        ("after an ordinary line", lambda number: from_second(6, refusal(number), [DATA_LINE]), own_line),
        ("after another error line", lambda number: from_second(6, refusal(number), [noise]), own_line),
        ("after the stream is made", lambda number: from_second(12, refusal(number), None), own_line),
        ("never, and the stream does not exist", lambda _: lambda _: None, lambda *_: NO_READ),
        ("never, and the log is empty", lambda _: lambda _: [], lambda _, times: without_refusal(times[-1])),
        ("never, after an ordinary line", lambda _: lambda _: [DATA_LINE], lambda _, times: without_refusal(times[-1])),
        ("never, after another error line", lambda _: lambda _: [noise], lambda _, times: without_refusal(times[-1], noise)),
        ("never, and every read after the first one fails", lambda _: refused_between(6, share, []), lambda _, times: without_refusal(times[0], later=True)),
        (
            "never, and every read after an error line fails",
            lambda _: refused_between(6, share, [noise]),
            lambda _, times: without_refusal(times[0], noise, later=True),
        ),
        ("never, and only the last read fails", lambda _: refused_between(share - 6, share, []), lambda _, times: without_refusal(times[-2], later=True)),
        ("never, and two reads between good ones fail", lambda _: refused_between(12, 18, [noise]), lambda _, times: without_refusal(times[-1], noise)),
        (
            "never in the first log",
            lambda number: from_second(0, refusal(2), None) if number == 2 else lambda _: None,
            lambda number, _: refusal(2) if number == 2 else NO_READ,
        ),
        (
            "never in a read of the first log, two seconds before the end of its time",
            lambda number: from_second(share - 2 if number == 1 else 0, refusal(number), []),
            lambda number, times: refusal(2) if number == 2 else without_refusal(times[-1]),
        ),
    )
    for arguments, (label, log, reason) in itertools.product(COMMAND_LINES, rows):
        host, session, lines, _ = deploying(arguments[0])
        reads = show_tasks(host, two_failed_tasks(log))
        ended = command_line(host, session, *arguments)
        times = sorted(time for item in reads.values() for time in item)
        place = f"{' '.join(arguments)}, the refusal line comes {label}"
        reasons = [(number, reason(number, reads.get(Shown(number, {}).arn, [0.0, 0.0]))) for number in (1, 2)]
        checks[f"{place}: it names each failed setup and its reason once"] = "postgres setup failed in 2 database task(s)" in ended.error and explained(
            ended, *reasons
        )
        if label.endswith("the end of its time"):
            first = reads[Shown(1, {}).arn]
            checks[f"{place}: the read that the first reason names began before the line came"] = first[-1] < first[0] + share - 2 < first[0] + share
        checks[f"{place}: the logs are read last"] = len(reads) == 2 and ending_order(host, ended, times, arguments)
        decided = (host_off_times(host)[0] if arguments == ("start",) else times[0]) - deployed_at(host)
        checks[f"{place}: the third poll after the second failure decides"] = 80 + 2 * POLL <= decided <= 80 + 3 * POLL
        checks[f"{place}: the reading ends within its limit"] = times[-1] - times[0] <= REASON_LIMIT
        checks[f"{place}: nothing is reported stable"] = not stable(lines)
        if not label.startswith("never"):
            checks[f"{place}: no log is read after its refusal line"] = all(item[-1] - item[0] <= 12 for item in reads.values())
    return checks


def the_failed_setup_of_the_wanted_task_ends_the_command_with_its_reason() -> dict[str, bool]:
    """ECS leaves the task as it is, so three polls see the same failed setup. In the second row its log stays empty, and that must not hold the host on."""
    checks: dict[str, bool] = {}
    refused = "postgres_databases: restore refused: database airflow: the server cannot be read"
    for arguments, (log, line) in itertools.product(COMMAND_LINES, ((from_second(6, refused, [DATA_LINE]), refused), (lambda _: [], ""))):
        host, session, lines, _ = deploying(arguments[0])
        failed = Shown(1, {**SETUP_OK, "postgres_databases": 1}, log=log)

        def shown(_: float, failed: Shown = failed) -> list[Shown]:
            return [failed]

        reads = show_tasks(host, shown)
        ended = command_line(host, session, *arguments)
        times = reads.get(Shown(1, {}).arn, [])
        place, reason = f"{' '.join(arguments)}, {line or 'an empty log'}", line or without_refusal(times[-1] if times else 0)
        checks[f"{place}: it names the task, the container and the code once"] = (
            ended.code == 1 and "postgres setup failed in 1 database task(s)" in ended.error and ended.error.count(fact(1, "postgres_databases")) == 1
        )
        checks[f"{place}: it shows the reason once"] = ended.reasons == [f"task {Shown(1, {}).arn[-8:]}, container postgres_databases: {reason}"]
        checks[f"{place}: the log is read last"] = ending_order(host, ended, times, arguments)
        decided = (host_off_times(host)[0] if arguments == ("start",) else ended.failed_at) - deployed_at(host)
        checks[f"{place}: the third poll decides, and a start turns the host off then"] = 2 * POLL <= decided < 3 * POLL
        checks[f"{place}: nothing is reported stable"] = not stable(lines)
    return checks


def one_failed_database_task_is_named_by_every_later_end() -> dict[str, bool]:
    """The refusal line comes six seconds after the first read. The last end is a healthy replacement whose own log has no closing line."""
    checks: dict[str, bool] = {}
    log = from_second(6, FETCH_LINE, [DATA_LINE])
    ends = {
        "a failed rollout": "rollout FAILED: deployment circuit breaker",
        "the deadline": f"not reached within {STABLE_DEADLINE} s",
        "three failed polls": "ecs describe-tasks failed",
        "an unread log of the replacement": "was not read to its closing line",
    }
    for arguments, (end, named) in itertools.product(COMMAND_LINES, ends.items()):
        host, session, _, _ = deploying(arguments[0])
        replacement = Shown(2, SETUP_OK, closed=False) if end == "an unread log of the replacement" else Shown(2, NOT_STARTED, last="PENDING")

        def shown(age: float, replacement: Shown = replacement) -> list[Shown]:
            return [ended_task(1, FETCH_FAILED, log=log), *([replacement] if age >= 30 else [])]

        show_tasks(host, shown)
        if end == "a failed rollout":
            show_deployments(host, SERVICES["postgres"], lambda age, ours: [ours | {"rolloutState": "FAILED" if age >= 90 else "IN_PROGRESS"}])
        elif end == "three failed polls":
            described = host.handlers[("ecs", "describe-tasks")]

            def refuse(options: dict[str, list[str]], host: RecordHost = host, described: Any = described, begun: float = host.now) -> Reply:
                if host.forced and deployed_at(host) > begun and host.now - deployed_at(host) >= 90:
                    raise StandInError("ServerException")
                return dict(described(options))

            host.handlers[("ecs", "describe-tasks")] = refuse
        ended = command_line(host, session, *arguments)
        checks[f"{' '.join(arguments)}, {end}: it names its own reason, the failed task and why that failed"] = named in ended.error and explained(
            ended, (1, FETCH_LINE)
        )
    return checks


def no_log_is_read_after_an_interrupt_or_beside_a_host_that_may_be_on() -> dict[str, bool]:
    """A signal during the wait, a signal that the cleanup holds and a host-off that is not verified. The error and the exit code stay the same. A signal
    during the wait comes at second 90 or at second 15: the polls have then seen the failed setup of the first task only, or of none, and the error names
    exactly these."""
    checks: dict[str, bool] = {}
    module = importlib.import_module("scripts.infrastructure.host_session")  # the module as it is loaded now: a plant replaces it in sys.modules
    signals = {
        "SIGINT during the wait": (KeyboardInterrupt(), 90, f"KeyboardInterrupt SIGINT; {fact(1)}"),
        "SIGTERM during the wait": (module.TerminationRequested("SIGTERM"), 90, f"TerminationRequested SIGTERM; {fact(1)}"),
        "SIGINT during the wait, before a setup failed": (KeyboardInterrupt(), 15, "KeyboardInterrupt"),
    }
    for label, fault in (
        *((label, "") for label in signals),
        ("SIGINT during the host-off", "second_signal:SIGINT"),
        ("SIGTERM during the host-off", "second_signal:SIGTERM"),
        ("SIGINT during the launch settle", "settle"),
        ("a refused host-off", "deny_host_off"),
        ("a host-off that is not verified", "never_terminate"),
    ):
        host, session, lines, _ = deploying("start")
        host.faults.add(fault)
        reads = show_tasks(host, two_failed_tasks(lambda number: from_second(0, refusal(number), [])))
        if not fault:
            advance = host.advance

            def interrupted(seconds: float, host: RecordHost = host, advance: Any = advance, label: str = label) -> None:
                advance(seconds)
                if host.forced and host.now - deployed_at(host) >= signals[label][1] and host.desired == 1:
                    raise signals[label][0]

            session.clock = dataclasses.replace(session.clock, sleep=interrupted)
        if fault == "settle":
            session.launch_settle = mock.Mock(run=mock.Mock(side_effect=[None, KeyboardInterrupt]))  # the first one settles before the host turns on
        ended = command_line(host, session, "start")
        checks[f"{label}: no log of a failed setup is read"] = reads == {} and ended.reasons == []
        decided = ended.error.strip() == f"start failed: {signals[label][2]}" if not fault else all(fact(number) in ended.error for number in (1, 2))
        checks[f"{label}: the command ends with its own error and exit code 1"] = ended.code == 1 and decided
        verified = "host_off_verified: ok" in lines
        checks[f"{label}: the outcome of the cleanup is the host's"] = verified == (fault not in ("deny_host_off", "never_terminate"))
        checks[f"{label}: the recorded outcome agrees"] = str(session.cleanup_outcome).startswith("host_off_verified" if verified else "host_off_failed")
    return checks


def a_read_is_named_by_the_time_at_which_it_began() -> dict[str, bool]:
    """Each read of the log takes four seconds, so the time after a read is not the time of what it showed."""
    host, session, _, _ = deploying("start")

    def slow(_: float) -> list[str]:
        host.advance(4)
        return []

    reads = show_tasks(host, two_failed_tasks(lambda _: slow))
    ended = command_line(host, session, "start")
    return {
        "each reason names the beginning of its newest good read": explained(
            ended, *((number, without_refusal(reads[Shown(number, {}).arn][-1])) for number in (1, 2))
        )
    }


def empty_databases_after_a_failed_task_name_that_task() -> dict[str, bool]:
    """The setup of the first task fails and its replacement ends well, with a log that shows no data in the catalog database. With ``--new-databases`` the
    command goes on, and a command that ends well names no task and reads no log of a failed one."""
    checks: dict[str, bool] = {}
    for arguments in (*COMMAND_LINES, ("start", "--new-databases", "--keep-on")):
        host, session, lines, _ = deploying(arguments[0])
        reads = show_tasks(host, lambda age: [ended_task(1, FETCH_FAILED), *([Shown(2, SETUP_OK, data=False)] if age >= 30 else [])])
        ended = command_line(host, session, *arguments)
        place, failed = " ".join(arguments), Shown(1, {}).arn
        if "--new-databases" in arguments:
            checks[f"{place}: it ends well, names no task and reads no log of the failed one"] = (
                ended.code == 0 and stable(lines) and ended.reasons == [] and failed not in reads
            )
            continue
        checks[f"{place}: it names the empty databases, the failed task and why that failed"] = "the databases are empty" in ended.error and explained(
            ended, (1, FETCH_LINE)
        )
        checks[f"{place}: the log of the failed task is read last"] = ending_order(host, ended, reads.get(failed, []), arguments)
    return checks


def a_failure_while_the_logs_are_read_changes_nothing_else() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for raised in (KeyboardInterrupt(), RuntimeError("a defect in the reading")):
        host, session, lines, _ = deploying("start")

        def log(_: float, raised: BaseException = raised) -> list[str]:
            raise raised

        reads = show_tasks(host, two_failed_tasks(dict.fromkeys((1, 2), log).__getitem__))
        ended = command_line(host, session, "start")
        label = type(raised).__name__
        checks[f"{label}: the error and the exit code stay"] = ended.code == 1 and all(ended.error.count(fact(number)) == 1 for number in (1, 2))
        checks[f"{label}: the host is off and verified"] = (
            host.desired == 0 and "host_off_verified: ok" in lines and session.cleanup_outcome == "host_off_verified"
        )
        checks[f"{label}: the reading ends and says so"] = len(reads) == 1 and len(ended.reasons) == 1 and label in ended.reasons[0]
    return checks


def a_development_session_closes_its_record_before_it_reads_a_log() -> dict[str, bool]:
    """Its start fails. The record names what failed, and the reasons follow on the command line."""
    with tempfile.TemporaryDirectory(prefix="host_session_answers_") as folder:
        host, session, _, _ = deploying("start")
        records: list[dict[str, Any]] = []

        def log(_: float) -> list[str]:
            records.extend(json.loads(path.read_text(encoding="utf-8")) for path in Path(folder).glob("*.json"))
            return [FETCH_LINE]

        reads = show_tasks(host, two_failed_tasks(lambda _: log))
        ended = command_line(host, session, "session", "--record-folder", folder)
        times = sorted(time for item in reads.values() for time in item)
        closed = records[0] if records else {}
        return {
            "it names each failed setup and its reason": explained(ended, (1, FETCH_LINE), (2, FETCH_LINE)),
            "the logs are read last": ending_order(host, ended, times, ("start",)),
            "the record was closed by then": closed.get("start") == "failed" and closed.get("start_cleanup") == "host_off_verified" and "ended_at" in closed,
            "the record names each failed setup": all(fact(number) in str(closed.get("start_error")) for number in (1, 2)),
        }


def a_hold_that_an_interrupt_ended_reads_no_log() -> dict[str, bool]:
    """The setup of a later database task fails during the hold of a development session, so the stop takes no final dump and names that setup."""
    checks: dict[str, bool] = {}
    for label, signalled in (("Ctrl+C", KeyboardInterrupt), ("no signal", None)):
        host, session, lines, _ = deploying("start")
        host.families["postgres_final_backup"] = BACKUP_FAMILY
        session.names = dataclasses.replace(session.names, one_shot={**session.names.one_shot, "postgres_final_backup": BACKUP_FAMILY})
        session.job_names = deploying("refresh")[1].job_names
        advance = host.advance

        def held(lines: list[str] = lines) -> bool:
            return any(line.startswith("session_ready") for line in lines)

        def tasks(_: float, held: Callable[[], bool] = held) -> list[Shown]:
            return [Shown(1, FETCH_FAILED if held() else SETUP_OK)]

        def sleep(seconds: float, advance: Any = advance, signalled: Any = signalled, held: Any = held, lines: list[str] = lines) -> None:
            advance(seconds)
            if signalled and held() and not any(line.startswith("hold_ended") for line in lines):
                raise signalled

        session.clock = dataclasses.replace(session.clock, sleep=sleep)
        show_tasks(host, tasks)
        with tempfile.TemporaryDirectory(prefix="host_session_answers_") as folder:
            ended = command_line(host, session, "session", "--hold-seconds", "60", "--record-folder", folder)
        shown = [line for line in lines if line.startswith("final_backup_failed")]
        checks[f"{label}: the session ends well and names the failed setup"] = ended.code == 0 and host.desired == 0 and len(shown) == 1 and fact(1) in shown[0]
        checks[f"{label}: the reason follows only without an interrupt"] = len(ended.reasons) == (signalled is None)
    return checks


def a_healthy_database_task_counts_after_two_failed_ones() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for command in COMMANDS:
        host, _, lines, run = deploying(command)
        show_tasks(host, lambda _: [ended_task(1, FETCH_FAILED), ended_task(2, FETCH_FAILED), Shown(3, SETUP_OK)])
        checks[f"{command}: it succeeds"] = failure(run) is None and stable(lines)
    return checks


def a_later_command_counts_only_its_own_failed_tasks() -> dict[str, bool]:
    """One session runs ``start`` and then ``refresh``, and each deployment has one failed task."""
    host, session, lines, run = deploying("start")
    show_tasks(host, lambda age: [ended_task(1, FETCH_FAILED), Shown(2, SETUP_OK if age >= 60 else NOT_STARTED)])
    first = failure(run)
    session.job_names = deploying("refresh")[1].job_names
    show_tasks(host, lambda age: [ended_task(3, FETCH_FAILED), Shown(4, SETUP_OK if age >= 60 else NOT_STARTED)])
    second = failure(session.refresh)
    return {"both commands succeed": (first, second) == (None, None) and sum(line.startswith("services_stable") for line in lines) == 2}


def a_stop_names_the_failed_setup_of_its_own_task_only() -> dict[str, bool]:
    """The start went on beside one failed task. A later stop takes no final dump: once because the stack has no backup service, once because the wanted
    database task then has a failed setup of its own. The stop still ends well, so its exit code stays 0. In the last row Ctrl+C comes after that failure."""
    checks: dict[str, bool] = {}
    for label, setup, fault in (
        ("no backup service", SETUP_OK, ""),
        ("a failed setup", FETCH_FAILED, ""),
        ("a failed setup and an interrupt", FETCH_FAILED, "interrupt_catalog_stop"),
    ):
        host, session, lines, run = deploying("start")
        host.families["postgres_final_backup"] = BACKUP_FAMILY
        session.names = dataclasses.replace(session.names, one_shot={**session.names.one_shot, "postgres_final_backup": BACKUP_FAMILY})
        later: dict[str, int | str] = dict(SETUP_OK)

        def shown_tasks(_: float, later: Exits = later) -> list[Shown]:
            return [ended_task(1, FETCH_FAILED, log=lambda _: [refusal(1)]), Shown(2, dict(later), log=lambda _: [refusal(2)])]

        reads = show_tasks(host, shown_tasks)
        started = failure(run)
        later.update(setup)
        if fault:
            host.services[OPENMETADATA_SERVICE] = dict(host.services[SERVICES["polaris"]])
            session.names = dataclasses.replace(session.names, services={**session.names.services, "openmetadata": OPENMETADATA_SERVICE})
            host.faults.add(fault)
        reads.clear()
        ended = command_line(host, session, "stop", "--force-stop")
        shown = [line for line in lines if line.startswith("final_backup_failed")]
        failed, explained_too = setup is FETCH_FAILED, setup is FETCH_FAILED and not fault
        checks[f"{label}: the stop names its own cause at once and no earlier one"] = (
            started is None and len(shown) == 1 and (fact(2) if failed else "the backup folder cannot be held") in shown[0] and fact(1) not in shown[0]
        )
        reasons = [f"task {Shown(2, {}).arn[-8:]}, container postgres_restore_fetch: {refusal(2)}"] if explained_too else []
        checks[f"{label}: only its own reason is shown, and never after an interrupt"] = ended.code == int(bool(fault)) and ended.reasons == reasons
        asked, verified = host_off_times(host)
        times = [time for item in reads.values() for time in item]
        checks[f"{label}: the host is off and verified before the log is read"] = (
            host.desired == 0
            and "host_off_verified: ok" in lines
            and asked < verified
            and bool(times) == explained_too
            and min(times, default=verified) >= verified
        )
    return checks


def a_database_server_that_does_not_run_is_no_finished_setup() -> dict[str, bool]:
    """ECS can restart the server container inside its task, which stays RUNNING."""
    checks: dict[str, bool] = {}
    for command, status in itertools.product(COMMANDS, ("STOPPED", "PENDING")):
        host, _, lines, run = deploying(command)

        def shown(age: float, status: str = status) -> list[Shown]:
            return [Shown(1, SETUP_OK, server="RUNNING" if age >= 90 else status)]

        show_tasks(host, shown)
        message = failure(run)
        waited = [entry["at"] - deployed_at(host) for entry in host.log if entry["operation"] == "get-log-events" and entry["at"] > deployed_at(host)]
        checks[f"{command}, {status}: it waits for the server and then succeeds"] = message is None and stable(lines) and bool(waited) and min(waited) >= 90
    return checks


def closing_lines_with_two_values_are_refused() -> dict[str, bool]:
    """The last line alone would say that nothing is owed. A log batch that arrives twice repeats a line with the same value, and that is no contradiction."""
    checks: dict[str, bool] = {}
    for command in COMMANDS:
        host, session, lines, run = deploying(command)
        host.databases_lines = [DATA_LINE, f"{CLOSING_LINE} {OWED}"]
        message = failure(run) or ""
        checks[f"{command}, two values: it is refused by name"] = "setup log" in message and "more than one value" in message
        checks[f"{command}, two values: nothing is reported stable and no owed recovery is ruled out"] = not stable(lines) and session.owed_id == ""
        host, session, lines, run = deploying(command)
        host.databases_lines = [DATA_LINE, f"{CLOSING_LINE} none"]
        checks[f"{command}, one value twice: it succeeds"] = failure(run) is None and stable(lines) and session.owed_id == "none"
    return checks


def at(*path: str | int) -> Callable[[Reply], Any]:
    """The object at a path of a reply."""

    def found(reply: Reply) -> Any:
        value: Any = reply
        for step in path:
            value = value[step]
        return value

    return found


def without(*path: str | int) -> Change:
    return lambda reply: at(*path[:-1])(reply).pop(path[-1])


def put(value: object, *path: str | int) -> Change:
    return lambda reply: at(*path[:-1])(reply).__setitem__(path[-1], value)


def add(entry: Callable[[Reply], object], *path: str | int) -> Change:
    return lambda reply: at(*path)(reply).append(entry(reply))


SERVICE_FIELDS: dict[str, object] = {"serviceName": 7, "desiredCount": "1", "runningCount": True, "pendingCount": 0.0, "deployments": {}}
DEPLOYMENT_FIELDS: dict[str, object] = {"id": 7, "status": "", "taskDefinition": None}
TASK_FIELDS: dict[str, object] = {"taskArn": "postgrestask", "lastStatus": "ENDED", "desiredStatus": 1, "taskDefinitionArn": "postgres:9", "containers": None}
CONTAINER_FIELDS: dict[str, object] = {"name": "", "lastStatus": None}


def rows(fields: dict[str, object], *path: str | int) -> Iterator[tuple[str, Change, str]]:
    """Each demanded field left out and of a wrong type: the label, the change and the text that the error must hold."""
    for field, wrong in fields.items():
        place = ".".join(map(str, path)) or "the reply"
        yield f"{place} without {field}", without(*path, field), field
        yield f"{place} with a wrong {field}", put(wrong, *path, field), field


MISSING_POLARIS = {"arn": f"{ACCOUNT_MARK}service/{CLUSTER}/{SERVICES['polaris']}", "reason": "MISSING"}
UNASKED_TASK = f"{ACCOUNT_MARK}task/{CLUSTER}/another"
WRONG_REPLIES: dict[str, list[tuple[str, Change, str]]] = {
    "update-service": [
        *rows({"service": []}),
        *rows(SERVICE_FIELDS, "service"),
        *rows(DEPLOYMENT_FIELDS, "service", "deployments", 0),
        ("another service", put("stand-in-another", "service", "serviceName"), "serviceName"),
        ("a deployment that is no object", add(lambda _: "PRIMARY", "service", "deployments"), "deployment"),
    ],
    "describe-services": [
        *rows({"services": {}, "failures": None}),
        *rows(SERVICE_FIELDS, "services", 0),
        *rows(DEPLOYMENT_FIELDS, "services", 0, "deployments", 0),
        ("a service that is no object", put("stand-in-postgres", "services", 0), "service"),
        ("a deployment that is no object", add(lambda _: "PRIMARY", "services", 0, "deployments"), "deployment"),
        ("an unasked service", add(lambda reply: {**reply["services"][0], "serviceName": "stand-in-another"}, "services"), "services"),
        ("another service in the place of an asked one", put("stand-in-another", "services", 0, "serviceName"), "services"),
        ("a repeated service", add(lambda reply: reply["services"][0], "services"), "services"),
        ("a service left out", without("services", 0), "services"),
        ("a MISSING entry beside the description", add(lambda _: MISSING_POLARIS, "failures"), "services"),
        ("a failure of another reason", add(lambda _: {**MISSING_POLARIS, "reason": "OTHER"}, "failures"), "failures"),
        ("a failure that is no object", add(lambda _: "MISSING", "failures"), "failures"),
    ],
    "list-tasks": [
        *rows({"taskArns": None}),
        ("an entry that is no task ARN", add(lambda _: "postgrestask", "taskArns"), "taskArns"),
        ("a repeated task", add(lambda reply: reply["taskArns"][0], "taskArns"), "taskArns"),
        ("a next page", put("more", "nextToken"), "nextToken"),
    ],
    "describe-tasks": [
        *rows({"tasks": {}, "failures": None}),
        *rows(TASK_FIELDS, "tasks", 0),
        *rows(CONTAINER_FIELDS, "tasks", 0, "containers", 0),
        ("a task that is no object", put("postgrestask", "tasks", 0), "task"),
        ("a container that is no object", add(lambda _: "postgres", "tasks", 0, "containers"), "container"),
        ("a container twice", add(lambda reply: reply["tasks"][0]["containers"][-1], "tasks", 0, "containers"), "containers"),
        ("an exit code that is a truth value", put(False, "tasks", 0, "containers", -1, "exitCode"), "exitCode"),
        ("an exit code that is a text", put("0", "tasks", 0, "containers", -1, "exitCode"), "exitCode"),
        ("a starter that is no text", put(7, "tasks", 0, "startedBy"), "startedBy"),
        ("an unasked task", add(lambda reply: {**reply["tasks"][0], "taskArn": UNASKED_TASK}, "tasks"), "tasks"),
        ("another task in the place of an asked one", put(UNASKED_TASK, "tasks", 0, "taskArn"), "tasks"),
        ("a repeated task", add(lambda reply: reply["tasks"][0], "tasks"), "tasks"),
        ("a task left out", without("tasks", 0), "tasks"),
        ("a MISSING entry beside the description", add(lambda _: {"arn": UNASKED_TASK, "reason": "MISSING"}, "failures"), "failures"),
    ],
}


def change_replies(host: RecordHost, operation: str, change: Change, asks: Callable[[dict[str, list[str]]], bool] = lambda _: True) -> list[float]:
    """Change every reply of ``operation`` that has an item, from the forced deployment of the database service on. The answer lists the times of those
    replies."""
    genuine, begun, times = host.handlers[("ecs", operation)], host.forced.get(SERVICES["postgres"], 0), list[float]()

    def answer(options: dict[str, list[str]]) -> Reply:
        reply = copy.deepcopy(dict(genuine(options)))
        if host.forced.get(SERVICES["postgres"], 0) > begun and any(reply.get(kind) for kind in ("service", "services", "taskArns", "tasks")) and asks(options):
            change(reply)
            times.append(host.now)
        return reply

    host.handlers[("ecs", operation)] = answer
    return times


def ending(action: Callable[[], object]) -> str:
    """How an action ended: ``ok``, or the class and the text of what it raised. A wrong reply must never end it with an error of another kind."""
    try:
        action()
    except Exception as error:
        return f"{type(error).__name__}: {error}"
    return "ok"


def every_wrong_reply_is_refused_by_the_name_of_its_call_and_field() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for operation, table in WRONG_REPLIES.items():
        for command, (label, change, field) in itertools.product(COMMANDS, table):
            host, _, lines, run = deploying(command)
            times = change_replies(host, operation, change)
            end = ending(run)
            _, named, problem = end.partition(f"ecs {operation}: ")
            checks[f"{command}, {operation}, {label}: it ends by the name of the call and the field"] = (
                end.startswith(("HostSessionError: ", "WrongAnswer: ")) and bool(named) and field in problem
            )
            checks[f"{command}, {operation}, {label}: nothing is reported stable and three polls end it"] = (
                not stable(lines) and bool(times) and times[-1] - times[0] <= 2 * POLL
            )
    return checks


def the_second_batch_of_services_passes_the_same_reader() -> dict[str, bool]:
    """ECS describes at most ten services in one call, so an eleventh one is in a batch of its own."""
    checks: dict[str, bool] = {}
    changes = {label: (change, field) for label, change, field in WRONG_REPLIES["describe-services"]}
    for label in ("services.0 without runningCount", "an unasked service", "a repeated service", "a service left out"):
        host, session, _, _ = deploying("refresh")
        extra = {f"extra_{number}": f"stand-in-extra-{number}" for number in range(11 - len(session.names.services))}
        session.names = dataclasses.replace(session.names, services={**session.names.services, **extra})
        polaris = host.services[SERVICES["polaris"]]
        host.services.update({name: dict(polaris) for name in extra.values()})
        whole = [service["serviceName"] for service in session.service_states()] == list(session.names.services.values())
        change, field = changes[label]
        genuine = host.handlers[("ecs", "describe-services")]

        def answer(options: dict[str, list[str]], genuine: Any = genuine, change: Change = change) -> Reply:
            reply = dict(genuine(options))
            if len(options["--services"]) == 1:
                change(reply)
            return reply

        host.handlers[("ecs", "describe-services")] = answer
        end = ending(session.service_states)
        checks[f"{label} in the second batch"] = whole and end.startswith("WrongAnswer: ecs describe-services: ") and field in end
    return checks


def a_restart_needs_the_list_of_the_tasks_that_it_replaces() -> dict[str, bool]:
    """Without that list the restart would wait for no earlier task and report that it is finished while one still runs."""
    host, session, lines, _ = deploying("refresh")
    genuine = host.handlers[("ecs", "list-tasks")]
    host.handlers[("ecs", "list-tasks")] = lambda options: {key: value for key, value in genuine(options).items() if key != "taskArns"}
    before = host.forced.get(SERVICES["polaris"], 0)
    end = ending(lambda: session.restart_service("polaris"))
    return {
        "the restart is refused by the name of the call and the field": end.startswith("WrongAnswer: ecs list-tasks: ") and "taskArns" in end,
        "no deployment is forced and nothing is reported restarted": host.forced.get(SERVICES["polaris"], 0) == before
        and not any(line.startswith("polaris_restart") for line in lines),
    }


def a_job_listing_without_its_list_launches_nothing() -> dict[str, bool]:
    """An absent list is no empty list: a task of the family can run, and a second one must not start beside it."""
    host, session, _, _ = deploying("refresh")
    launched = len([entry for entry in host.log if entry["operation"] == "run-task"])
    genuine = host.handlers[("ecs", "list-tasks")]
    host.handlers[("ecs", "list-tasks")] = lambda options: {key: value for key, value in genuine(options).items() if key != "taskArns"}
    end = ending(lambda: session.one_shot("host_prepare", 600))
    return {
        "the one-shot is refused by the name of the call and the field": "ecs list-tasks: " in end and "taskArns" in end,
        "no task is launched": len([entry for entry in host.log if entry["operation"] == "run-task"]) == launched,
        "the state of the family counts as running": session.family_tasks_running("stand-in-host-prepare"),
    }


def a_service_that_still_wants_a_task_is_not_stopped() -> dict[str, bool]:
    """ECS has not placed the task yet, or its answer is older than the request that set the count to zero."""
    host, session, _, _ = deploying("refresh")
    host.services[SERVICES["polaris"]].update(desired=1, running=0)
    wanted = session.service_stopped(SERVICES["polaris"])
    host.services[SERVICES["polaris"]].update(desired=0)
    stopped = session.service_stopped(SERVICES["polaris"])
    host.faults.add("pending_stuck")
    return {
        "desired 1, running 0 and pending 0 is not stopped": wanted is False,
        "all three at 0 is stopped": stopped,
        "a service at zero with a pending task is not stopped": not session.service_stopped(SERVICES["polaris"]),
    }


class Refused(Exception):
    """What a reader raises in the cases below."""


def task(number: int, last: str = "RUNNING", desired: str = "RUNNING", **fields: object) -> Reply:
    container = {"name": "one", "lastStatus": "RUNNING"}
    shown = {"taskArn": f"{ACCOUNT_MARK}task/{CLUSTER}/{number:032x}", "taskDefinitionArn": POSTGRES_DEFINITION, "lastStatus": last, "desiredStatus": desired}
    return {**shown, "containers": [container, {"name": "two", "lastStatus": "STOPPED", "exitCode": 0}], **fields}


def service(name: str, **fields: object) -> Reply:
    deployment = {"id": "ecs-svc/1", "status": "PRIMARY", "taskDefinition": POSTGRES_DEFINITION}
    return {"serviceName": name, "desiredCount": 1, "runningCount": 0, "pendingCount": 1, "deployments": [deployment], **fields}


def all_refused(read: Callable[[Any], object], replies: Iterable[object]) -> bool:
    """True when the reader refuses each reply with the caller's own error."""
    for reply in replies:
        try:
            read(reply)
        except Refused:
            continue
        return False
    return True


Places = list[tuple[tuple[str | int, ...], dict[str, object]]]
SERVICE_PLACES: Places = [((), SERVICE_FIELDS), (("deployments", 0), DEPLOYMENT_FIELDS)]


def wrong_replies(valid: Reply, places: Places) -> Iterator[Reply]:
    """Every reply made from a valid one by leaving out a demanded field or by giving it another type."""
    for path, fields in places:
        for _, change, _ in rows(fields, *path):
            reply = copy.deepcopy(valid)
            change(reply)
            yield reply


def readers() -> Any:
    return importlib.import_module("scripts.infrastructure.ecs_answers")  # the module as it is loaded now: a plant replaces it in sys.modules


def orders() -> list[list[int]]:
    """Every order of one, two and three asked items."""
    return [list(order) for size in (1, 2, 3) for order in itertools.permutations((1, 2, 3), size)]


def the_service_readers_accept_only_whole_answers() -> dict[str, bool]:
    """Every reply that one change of a valid one makes wrong is refused, and every valid one gives exactly the asked services."""
    whole, wrong = True, True
    for order, absent in itertools.product(orders(), (0, 1)):
        asked = [f"service_{number}" for number in order]
        missing = [{"arn": name, "reason": "MISSING"} for name in asked[:absent]]
        services = [service(name) for name in reversed(asked[absent:])]
        reply = {"services": services, "failures": missing}
        found = readers().services_answer(reply, asked, Refused)
        whole &= set(found) == set(asked[absent:]) and all(item["serviceName"] == name for name, item in found.items())
        places: Places = [((), {"services": None, "failures": None})]
        places += [(("services", index, *path), fields) for index in range(len(services)) for path, fields in SERVICE_PLACES]
        bad = [*wrong_replies(reply, places), reply | {"services": [*services, service("unasked")]}]
        bad += [reply | {"failures": [*missing, {"arn": asked[-1], "reason": "MISSING"}]}, reply | {"failures": [*missing, {"arn": asked[-1]}]}]
        if services:
            bad += [reply | {"services": services * 2}, reply | {"services": [service("unasked"), *services[1:]]}, reply | {"services": services[1:]}]
        if len(services) > 1:
            bad.append(reply | {"services": [services[0], *services[:-1]]})
        wrong &= all_refused(partial(readers().services_answer, asked=asked, refuse=Refused), bad)
    empty = service("one", desiredCount=0, pendingCount=0, deployments=[])
    whole &= readers().services_answer({"services": [empty], "failures": []}, ["one"], Refused) == {"one": empty}
    updated = {"service": service("one")}
    whole &= readers().update_answer(updated, "one", Refused) == updated["service"]
    changed: Places = [((), {"service": None}), *((("service", *path), fields) for path, fields in SERVICE_PLACES)]
    wrong &= all_refused(partial(readers().update_answer, name="one", refuse=Refused), [*wrong_replies(updated, changed), {"service": service("unasked")}])
    return {"every valid answer gives exactly the asked services": whole, "every wrong answer is refused": wrong}


def the_task_readers_accept_only_whole_answers() -> dict[str, bool]:
    """The same for a listing and for the description of the listed tasks, in every state that ECS gives a task."""
    whole, wrong = True, True
    for order in orders():
        arns = [str(task(number)["taskArn"]) for number in order]
        tasks = [task(number) for number in sorted(order)]
        reply = {"tasks": tasks, "failures": []}
        whole &= [item["taskArn"] for item in readers().tasks_answer(reply, arns, Refused)] == arns
        whole &= readers().task_page({"taskArns": arns}, Refused) == arns
        places: Places = [((), {"tasks": None, "failures": None})]
        for index in range(len(arns)):
            places += [(("tasks", index), TASK_FIELDS), (("tasks", index, "containers", 1), CONTAINER_FIELDS)]
        changed = [tasks[1:], [*tasks, task(9)], [*tasks[1:], task(9)], tasks * 2]
        bad = [*wrong_replies(reply, places), *(reply | {"tasks": item} for item in changed), reply | {"failures": [{"arn": arns[0], "reason": "MISSING"}]}]
        wrong &= all_refused(partial(readers().tasks_answer, asked=arns, refuse=Refused), bad)
        pages: list[object] = [{}, {"taskArns": [*arns, arns[0]]}, {"taskArns": arns, "nextToken": "more"}, {"taskArns": [*arns, 7]}, arns]
        wrong &= all_refused(partial(readers().task_page, refuse=Refused), pages)
    states = ("PROVISIONING", "PENDING", "ACTIVATING", "RUNNING", "DEACTIVATING", "STOPPING", "DEPROVISIONING", "STOPPED")
    for last, desired in itertools.product(states, ("RUNNING", "STOPPED")):
        early = task(1, last, desired, containers=[{"name": "one", "lastStatus": "PENDING"}])
        whole &= readers().tasks_answer({"tasks": [early], "failures": []}, [early["taskArn"]], Refused) == [early]
    whole &= readers().task_page({"taskArns": []}, Refused) == []
    return {"every valid answer gives exactly the asked tasks in the asked order": whole, "every wrong answer is refused": wrong}


def the_closing_lines_have_one_value() -> dict[str, bool]:
    closing = [f"{CLOSING_LINE} {value}" for value in ("none", OWED)]
    read = partial(readers().closing_value, refuse=Refused)
    return {
        "one value is the answer, also when its line comes twice": [read(["a line", line, line]) for line in closing] == ["none", OWED],
        "no whole line and two values are refused": all_refused(read, ([], ["a line"], closing, closing[::-1], [f"{closing[0]} "])),
    }


CASES: dict[str, Callable[[], dict[str, bool]]] = {
    "answers_a_failed_setup_never_costs_a_healthy_replacement_its_time": a_failed_setup_never_costs_a_healthy_replacement_its_time,
    "answers_two_failed_database_tasks_end_the_command": two_failed_database_tasks_end_the_command_with_each_reason,
    "answers_the_failed_setup_of_the_wanted_task": the_failed_setup_of_the_wanted_task_ends_the_command_with_its_reason,
    "answers_a_stop_names_the_failed_setup_of_its_own_task_only": a_stop_names_the_failed_setup_of_its_own_task_only,
    "answers_one_failed_database_task_is_named_by_every_later_end": one_failed_database_task_is_named_by_every_later_end,
    "answers_no_log_is_read_after_an_interrupt": no_log_is_read_after_an_interrupt_or_beside_a_host_that_may_be_on,
    "answers_a_read_is_named_by_the_time_at_which_it_began": a_read_is_named_by_the_time_at_which_it_began,
    "answers_empty_databases_after_a_failed_task": empty_databases_after_a_failed_task_name_that_task,
    "answers_a_failure_while_the_logs_are_read": a_failure_while_the_logs_are_read_changes_nothing_else,
    "answers_a_session_closes_its_record_before_it_reads_a_log": a_development_session_closes_its_record_before_it_reads_a_log,
    "answers_a_hold_that_an_interrupt_ended_reads_no_log": a_hold_that_an_interrupt_ended_reads_no_log,
    "answers_a_healthy_database_task_counts_after_two_failed_ones": a_healthy_database_task_counts_after_two_failed_ones,
    "answers_a_later_command_counts_only_its_own_failed_tasks": a_later_command_counts_only_its_own_failed_tasks,
    "answers_a_database_server_that_does_not_run": a_database_server_that_does_not_run_is_no_finished_setup,
    "answers_closing_lines_with_two_values": closing_lines_with_two_values_are_refused,
    "answers_every_wrong_reply_is_refused_by_name": every_wrong_reply_is_refused_by_the_name_of_its_call_and_field,
    "answers_the_second_batch_of_services": the_second_batch_of_services_passes_the_same_reader,
    "answers_a_restart_needs_its_list_of_tasks": a_restart_needs_the_list_of_the_tasks_that_it_replaces,
    "answers_a_job_listing_without_its_list": a_job_listing_without_its_list_launches_nothing,
    "answers_a_service_that_still_wants_a_task": a_service_that_still_wants_a_task_is_not_stopped,
    "answers_the_service_readers_accept_only_whole_answers": the_service_readers_accept_only_whole_answers,
    "answers_the_task_readers_accept_only_whole_answers": the_task_readers_accept_only_whole_answers,
    "answers_the_closing_lines_have_one_value": the_closing_lines_have_one_value,
}
