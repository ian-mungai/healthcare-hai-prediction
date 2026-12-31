"""Cases of ``scripts.orchestration.trigger_dag``: the trigger and the bounded ``--status``, ``--settle`` and ``--clear-failed`` of one run, on a stand-in.

    .venv/bin/python -B -m scripts.orchestration.trigger_dag_cases --output <report.json>

A trigger creates the Airflow run before it polls, so a lost connection after the create leaves a queued run that the scheduler starts later. The owner
then reads the run's state (``--status``) and settles it (``--settle``): the DAG is paused and a run that has not ended is marked failed, then read again
until it is terminal, all within ``--wait-seconds``. An absent or already ended run is left as it is. Every case runs ``main`` with the token secret and the
API replaced by a stand-in that keeps the runs in memory; nothing reaches Airflow or AWS.
"""

from __future__ import annotations

import argparse
import ast
import contextlib
import email.message
import io
import json
import re
import shlex
import sys
import time
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from orchestration import ingestion_schedule
from orchestration.training_contract import PIPELINE_ACTIVE_DAGS, PIPELINE_DAG, PIPELINE_STAGES
from scripts.infrastructure import create_project_secrets
from scripts.orchestration import airflow_api, trigger_dag
from scripts.orchestration.airflow_api import AirflowApiError
from scripts.orchestration.airflow_api_fake import State

PAUSE_EVENT_NAMES = (
    "patch_dag",
    "patch_dags",
    "bulk_dags",
    "cli_dag_pause",
    "cli_dag_unpause",
)  # Airflow 3.4.1: the routes and CLI commands that set is_paused

DATE = "Wed, 09 Dec 2026 10:00:00 GMT"  # an HTTP Date header (IMF-fixdate), as uvicorn sends it
LOCAL = 1_796_810_400.5  # this machine's wall clock (epoch seconds) when a stand-in reply came
DAG = "gold_transform_dag"
RUN = "silver_abcdef12"
SILVER = "silver_12345678"


class StandIn:
    """An Airflow API that keeps runs and the paused flag in memory. ``down`` makes every call fail as a lost connection; ``down_after`` fails every call
    after the first N; ``sticky`` keeps a run in its state after a mark (a scheduler that has not applied it)."""

    def __init__(self, runs: dict[str, str] | None = None, down: bool = False, down_after: int | None = None, sticky: bool = False) -> None:
        self.states = dict(runs or {})
        self.paused: dict[str, bool] = {}
        self.calls: list[str] = []
        self.confs: list[dict[str, Any]] = []
        self.notes: dict[str, str | None] = {}
        self.run_confs: dict[str, dict[str, Any]] = {}
        self.event_log: list[dict[str, Any]] = []  # the audit log of Airflow (eventLogs), as the API answers its rows
        self.token_reads = 0
        # The reservations that the launch store stand-in holds, by run ID, and the run IDs whose reservation the command read.
        self.reservations: dict[str, dict[str, Any] | Exception] = {}
        self.reservation_reads: list[str] = []
        self.down = down
        self.down_after = down_after
        self.sticky = sticky
        self.window: str | None = "2026-12-01T00:00:00Z"  # what the server's first reply gives (``AirflowApi.window_start``): its Date less one second
        self.asked: list[tuple[str, str | int | None]] = []  # each listing read and the window start (runs) or audit row ID (audit filters) it asked for
        self.last_id = 0  # the ID of the newest audit log row that the plan's first read sees (``AirflowApi.newest_event_id``)

    def call(self, name: str) -> None:
        self.calls.append(name)
        if self.down or (self.down_after is not None and len(self.calls) > self.down_after):
            raise AirflowApiError(f"GET /dags/{DAG}: ConnectionRefusedError")

    def dag(self, dag_id: str) -> dict[str, Any] | None:
        """The DAG's record. A DAG that no case set is paused, as a fresh deployment creates it."""
        self.call("dag")
        return {"dag_id": dag_id, "is_paused": self.paused.get(dag_id, True)}

    def unpause(self, dag_id: str) -> None:
        self.call("unpause")
        self.paused[dag_id] = False

    def pause(self, dag_id: str) -> None:
        self.call("pause")
        self.paused[dag_id] = True

    def trigger(self, dag_id: str, dag_run_id: str, conf: dict[str, Any], note: str | None = None) -> dict[str, Any]:
        self.call("trigger")
        self.confs.append(dict(conf))
        self.run_confs[dag_run_id] = dict(conf)
        self.states[dag_run_id] = "queued"
        self.notes[dag_run_id] = note
        return {"dag_run_id": dag_run_id, "state": "queued"}

    def window_start(self) -> str | None:
        return self.window

    def clock_readings(self) -> list[dict[str, Any]]:
        """Each reply with its Date header's text and this machine's wall clock (``AirflowApi.clock_readings``): one reply, as the stand-in's read."""
        return [{"date": DATE, "local": LOCAL}]

    def runs(self, dag_id: str, states: tuple[str, ...] = (), since: str | None = None) -> list[dict[str, Any]]:
        self.call("runs")
        self.asked.append(("runs", since))
        return [
            {"dag_id": dag_id, "dag_run_id": run, "state": state, "note": self.notes.get(run), "conf": self.run_confs.get(run)}
            for run, state in self.states.items()
        ]

    def events(self, pattern: str, after_id: int = 0) -> list[dict[str, Any]]:
        """Every row of the audit log whose event name holds ``pattern``, as ``event_pattern`` filters them: one whole page, rows at or below ``after_id`` too
        (the reader leaves them out)."""
        self.call("events")
        self.asked.append((f"events {pattern}", after_id))
        return [row for row in self.event_log if pattern.lower() in str(row.get("event", pattern)).lower()]  # a row without its event answers every filter

    def newest_event_id(self) -> int:
        self.call("newest")
        return self.last_id

    def run(self, dag_id: str, dag_run_id: str) -> dict[str, Any]:
        self.call("run")
        if dag_run_id not in self.states:
            raise AirflowApiError(f"GET /dags/{dag_id}/dagRuns/{dag_run_id}: status 404: not found")
        return {"dag_run_id": dag_run_id, "state": self.states[dag_run_id], "note": self.notes.get(dag_run_id)}

    def task_states(self, dag_id: str, dag_run_id: str) -> dict[str, str | None]:
        self.call("task_states")
        return {"pin_silver": None if self.states[dag_run_id] == "queued" else self.states[dag_run_id]}

    def mark_failed(self, dag_id: str, dag_run_id: str) -> None:
        self.call("mark_failed")
        if not self.sticky:
            self.states[dag_run_id] = "failed"


def invoke(api: StandIn, arguments: list[str]) -> tuple[int, dict[str, Any] | None, str, float]:
    """Run ``main`` with the stand-in; returns the exit code, the JSON it printed, its error text and the seconds it took."""
    out, err = io.StringIO(), io.StringIO()
    started = time.monotonic()

    def read_secret(deadline: float) -> str:
        api.token_reads += 1
        return "SYNTHETIC-secret"

    def read_reservation(run_id: str, model: str, deadline: float) -> dict[str, Any] | None:
        api.reservation_reads.append(run_id)
        found = api.reservations.get(run_id)
        if isinstance(found, Exception):
            raise found
        return found

    with (
        mock.patch.object(trigger_dag, "read_token_secret", read_secret),
        mock.patch.object(trigger_dag, "reservation_of", read_reservation),
        mock.patch.object(trigger_dag, "AirflowApi", lambda port, secret, deadline=None: api),
        mock.patch.object(trigger_dag, "POLL_SECONDS", 0.05),
        contextlib.redirect_stdout(out),
        contextlib.redirect_stderr(err),
    ):
        try:
            code = trigger_dag.main(arguments)
        except SystemExit as stopped:
            code = stopped.code if isinstance(stopped.code, int) else 2
    printed = out.getvalue().strip()
    return code, json.loads(printed) if printed else None, err.getvalue(), time.monotonic() - started


def paged_answer(key: str, rows: list[Any], total: int) -> Callable[..., dict[str, Any]]:
    """The Airflow API's answer to the one page request of a listing: the rows up to the request's limit, and ``total``."""

    def answer(_method: str, path: str, *_: Any, **__: Any) -> dict[str, Any]:
        query = dict(part.split("=", 1) for part in path.partition("?")[2].split("&"))
        return {key: rows[: int(query["limit"])], "total_entries": total}

    return answer


def through_pages(key: str, rows: list[Any], total: int, read: Callable[[Any], list[Any]]) -> list[Any]:
    """``read`` of the real one-page reader (``AirflowApi.page``) over ``rows`` and the ``total`` its page answers."""
    with mock.patch.object(airflow_api.AirflowApi, "request", side_effect=paged_answer(key, rows, total)):
        return read(airflow_api.AirflowApi(8080, "synthetic"))


def status(*extra: str) -> list[str]:
    return ["--dag", DAG, "--run-id", RUN, "--status", "--wait-seconds", "5", *extra]


def settle(seconds: str = "5") -> list[str]:
    return ["--dag", DAG, "--run-id", RUN, "--settle", "--wait-seconds", seconds]


def lost_after_create() -> dict[str, bool]:
    """The finding: the create succeeds, the first poll loses the connection, the command fails and the run stays queued."""
    api = StandIn(down_after=4)  # the pause read, the unpause, its read and the trigger answer; the first poll does not
    code, _, error, _ = invoke(api, ["--dag", DAG, "--mode", "real", "--run-id", RUN, "--silver-snapshot-run", SILVER, "--wait-seconds", "5"])
    return {
        "a trigger that loses the connection after the create exits 1 and names the run": code == 1 and RUN in error,
        "the run it created is still queued in Airflow": api.states.get(RUN) == "queued",
    }


def status_cases() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for state in ("queued", "running", "success", "failed"):
        api = StandIn({RUN: state})
        code, printed, _, _ = invoke(api, status())
        checks[f"status of a {state} run prints its state and changes nothing"] = (
            code == 0 and printed is not None and printed["state"] == state and "mark_failed" not in api.calls and "pause" not in api.calls
        )
    api = StandIn()
    code, printed, _, _ = invoke(api, status())
    checks["status of a run Airflow does not hold prints absent"] = code == 0 and printed is not None and printed["state"] == "absent"
    api = StandIn(down=True)
    code, printed, error, _ = invoke(api, status())
    checks["status without a connection exits 1, prints nothing and names the run and the cause"] = (
        code == 1 and printed is None and RUN in error and "ConnectionRefusedError" in error
    )
    return checks


def settle_cases() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for state in ("queued", "running"):
        api = StandIn({RUN: state})
        code, printed, _, _ = invoke(api, settle())
        checks[f"settle of a {state} run pauses the DAG, marks the run failed and prints the terminal state"] = (
            code == 0
            and printed is not None
            and printed["state"] == "failed"
            and printed["marked_failed"] is True
            and api.paused.get(DAG) is True
            and api.calls.index("pause") < api.calls.index("mark_failed")
        )
    for state in ("success", "failed"):
        api = StandIn({RUN: state})
        code, printed, _, _ = invoke(api, settle())
        checks[f"settle of a {state} run pauses the DAG and leaves the run as it is"] = (
            code == 0 and printed is not None and printed["state"] == state and "mark_failed" not in api.calls and api.paused.get(DAG) is True
        )
    api = StandIn()
    code, printed, _, _ = invoke(api, settle())
    checks["settle of an absent run pauses the DAG and prints absent"] = (
        code == 0 and printed is not None and printed["state"] == "absent" and "mark_failed" not in api.calls and api.paused.get(DAG) is True
    )
    api = StandIn({RUN: "queued"}, down=True)
    code, printed, error, _ = invoke(api, settle())
    checks["settle without a connection exits 1 and names the run and the cause"] = (
        code == 1 and printed is None and RUN in error and "ConnectionRefusedError" in error
    )
    api = StandIn({RUN: "queued"}, sticky=True)
    code, printed, error, seconds = invoke(api, settle("1"))
    checks[f"settle of a run that stays queued after the mark ends at its deadline with exit 1 ({seconds:.1f} s)"] = (
        code == 1 and printed is None and RUN in error and seconds < 3
    )
    return checks


DRIFT = "drift_monitoring_dag"
DRIFT_RUN = "drift_ols_abcdef12"
DRIFT_TASKS = {"drift_run": "failed", "decide": "upstream_failed", "trigger_training": "upstream_failed"}


class Clearable(StandIn):
    """A stand-in that keeps task states and clears them: a cleared run is queued again, as the scheduler sees it after the clear call."""

    def __init__(self, runs: dict[str, str] | None = None, tasks: dict[str, str | None] | None = None, **options: Any) -> None:
        super().__init__(runs, **options)
        self.tasks = dict(DRIFT_TASKS if tasks is None else tasks)
        self.cleared: list[tuple[str, str, list[str]]] = []

    def task_states(self, dag_id: str, dag_run_id: str) -> dict[str, str | None]:
        self.call("task_states")
        return dict(self.tasks)

    def clear(self, dag_id: str, dag_run_id: str, task_ids: list[str]) -> None:
        self.call("clear")
        self.cleared.append((dag_id, dag_run_id, list(task_ids)))
        self.states[dag_run_id] = "queued"


def clear(run: str = DRIFT_RUN, dag: str = DRIFT, *extra: str) -> list[str]:
    return ["--dag", dag, "--run-id", run, "--clear-failed", "--wait-seconds", "5", *extra]


def clear_cases() -> dict[str, bool]:
    """``--clear-failed`` runs the failed tasks of one failed run again in the same run: a launch the preflight refused wrote no claim, so the same run and
    job launch when the cause is gone. Only a failed run with a failed task is cleared, and only its failed tasks."""
    checks: dict[str, bool] = {}
    api = Clearable({DRIFT_RUN: "failed"})
    code, printed, _, _ = invoke(api, clear())
    checks["clear of a failed run unpauses the DAG and clears its failed and upstream failed tasks in the same run"] = (
        code == 0
        and printed is not None
        and api.cleared == [(DRIFT, DRIFT_RUN, ["decide", "drift_run", "trigger_training"])]
        and api.paused.get(DRIFT) is False
        and printed["cleared"] == ["decide", "drift_run", "trigger_training"]
        and printed["state"] == "queued"
        and printed["run_id"] == DRIFT_RUN
    )
    partial_api = Clearable({DRIFT_RUN: "failed"}, {"drift_run": "success", "decide": "failed", "trigger_training": "upstream_failed"})
    invoke(partial_api, clear())
    checks["clear leaves a task that succeeded as it is"] = partial_api.cleared == [(DRIFT, DRIFT_RUN, ["decide", "trigger_training"])]
    for state in ("queued", "running", "success"):
        refusing = Clearable({DRIFT_RUN: state})
        code, printed, error, _ = invoke(refusing, clear())
        checks[f"clear of a {state} run is refused and clears nothing"] = (
            code == 1 and printed is None and state in error and not refusing.cleared and "unpause" not in refusing.calls
        )
    missing = Clearable()
    code, printed, error, _ = invoke(missing, clear())
    checks["clear of a run Airflow does not hold is refused and clears nothing"] = code == 1 and printed is None and "absent" in error and not missing.cleared
    none_failed = Clearable({DRIFT_RUN: "failed"}, {"drift_run": "success", "decide": "success"})
    code, printed, error, _ = invoke(none_failed, clear())
    checks["clear of a failed run with no failed task is refused and clears nothing"] = (
        code == 1 and printed is None and "no failed task" in error and not none_failed.cleared
    )
    down = Clearable({DRIFT_RUN: "failed"}, down=True)
    code, printed, error, _ = invoke(down, clear())
    checks["clear without a connection exits 1 and names the run and the cause"] = code == 1 and printed is None and DRIFT_RUN in error and not down.cleared
    checks["clear needs a run ID and takes no mode and not status"] = all(
        invoke(Clearable({DRIFT_RUN: "failed"}), arguments)[0] == 2
        for arguments in (
            ["--dag", DRIFT, "--clear-failed", "--wait-seconds", "5"],
            [*clear(), "--mode", "real"],
            [*clear(), "--status"],
            [*clear(), "--settle"],
        )
    )
    other = Clearable({RUN: "failed"})
    code, printed, _, _ = invoke(other, clear(RUN, DAG))
    checks["clear works for the other workflows too"] = code == 0 and other.cleared == [(DAG, RUN, ["decide", "drift_run", "trigger_training"])]
    started = Clearable({DRIFT_RUN: "failed"})
    code, _, error, _ = invoke(started, ["--dag", DRIFT, "--mode", "real", "--wait-seconds", "5"])
    checks["the drift DAG cannot be triggered by hand, only read and cleared"] = (
        code == 1 and "drift_monitoring_dag" in error and not started.calls and started.token_reads == 0
    )
    return checks


def parse_cases() -> dict[str, bool]:
    def refused(arguments: list[str]) -> bool:
        return invoke(StandIn({RUN: "queued"}), arguments)[0] == 2

    checks = {
        "status without a run ID is refused": refused(["--dag", DAG, "--status", "--wait-seconds", "5"]),
        "settle without a run ID is refused": refused(["--dag", DAG, "--settle", "--wait-seconds", "5"]),
        "status and settle together are refused": refused(["--dag", DAG, "--run-id", RUN, "--status", "--settle", "--wait-seconds", "5"]),
        "a trigger without a mode is refused": refused(["--dag", DAG, "--run-id", RUN, "--wait-seconds", "5"]),
        "status with a mode is refused": refused([*status("--mode", "real")]),
        "a workflow the trigger does not name is refused": refused(["--dag", "unlisted_dag", "--mode", "real", "--wait-seconds", "5"]),
        "an option the trigger does not know is refused": refused(["--dag", DAG, "--mode", "real", "--statement", "x", "--wait-seconds", "5"]),
    }
    code = invoke(StandIn({RUN: "queued"}), ["--dag", DAG, "--run-id", RUN, "--settle", "--wait-seconds", "0"])[0]
    checks["settle with no wait time is refused"] = code == 1
    return checks


def trigger_cases() -> dict[str, bool]:
    """The trigger itself: it activates the DAG, creates the run and waits for its end."""

    class Ends(StandIn):
        def run(self, dag_id: str, dag_run_id: str) -> dict[str, Any]:
            record = super().run(dag_id, dag_run_id)
            self.states[dag_run_id] = "success"
            return record

    api = Ends()
    code, printed, _, _ = invoke(api, ["--dag", DAG, "--mode", "real", "--run-id", RUN, "--silver-snapshot-run", SILVER, "--wait-seconds", "5"])
    ingestion = Ends()
    started, ended, _, _ = invoke(ingestion, ["--dag", "ingestion_dag", "--mode", "real", "--run-id", RUN, "--wait-seconds", "5"])
    extra = invoke(Ends(), ["--dag", "ingestion_dag", "--mode", "real", "--run-id", RUN, "--silver-snapshot-run", SILVER, "--wait-seconds", "5"])[0]
    return {
        "a trigger that ends in success exits 0 with the run's end state": code == 0
        and printed is not None
        and printed["state"] == "success"
        and api.calls[:4] == ["dag", "unpause", "dag", "trigger"],
        "ingestion_dag triggers with its run ID and mode only": started == 0 and ended is not None and ended["state"] == "success",
        "ingestion_dag refuses a silver snapshot run": extra != 0,
    }


TEST_ROOT = "ingestion_test/ingestion_0a1b2c3d/"


def publisher_cases() -> dict[str, bool]:
    """``--run-kind`` and ``--capture-root`` of ingestion_dag are checked exactly as the preflight checks a publisher request, before the secret is read and
    before any Airflow call."""
    from orchestration.ecs_launch import LaunchRefused
    from orchestration.ecs_preflight import require_publisher_request
    from orchestration.interface import SubmissionRequest

    class Ends(StandIn):
        def run(self, dag_id: str, dag_run_id: str) -> dict[str, Any]:
            record = super().run(dag_id, dag_run_id)
            self.states[dag_run_id] = "success"
            return record

    base = ["--dag", "ingestion_dag", "--mode", "real", "--run-id", RUN, "--wait-seconds", "5"]

    def triggered(*extra: str) -> tuple[int, StandIn]:
        api = Ends()
        return invoke(api, [*base, *extra])[0], api

    def preflight_accepts(kind: str, root: str) -> bool:
        request = SubmissionRequest("publisher_run", RUN, "real", 1, "ingestion_dag", "job", "manual__x", publisher={"kind": kind, "capture_root": root})
        try:
            require_publisher_request(request)
        except LaunchRefused:
            return False
        return True

    both, api = triggered("--run-kind", "monthly", "--capture-root", TEST_ROOT)
    kind_only, kind_api = triggered("--run-kind", "monthly")
    root_only, root_api = triggered("--capture-root", TEST_ROOT)
    explicit, explicit_api = triggered("--run-kind", "bootstrap", "--capture-root", "raw/")
    plain, plain_api = triggered()
    kinds = ("bootstrap", "monthly", "weekly", "", "Monthly", "monthly\n", " bootstrap")
    roots = ("raw/", TEST_ROOT, "raw", "", "lakehouse/", "ingestion_test/t1/", "ingestion_test/../raw/", "raw/\n", TEST_ROOT + "x/", TEST_ROOT.upper())
    pairs = [(kind, root) for kind in kinds for root in roots]
    same, refused_quietly = True, True
    for kind, root in pairs:
        code, quiet = triggered("--run-kind", kind, "--capture-root", root)
        same = same and ((code == 0) == preflight_accepts(kind, root))
        if code != 0:
            refused_quietly = refused_quietly and not quiet.calls and quiet.token_reads == 0 and not quiet.confs
    kind_alone = [triggered("--run-kind", kind) for kind in kinds]
    root_alone = [triggered("--capture-root", root) for root in roots]
    other_api = Ends()
    other_code, _, other_error, _ = invoke(
        other_api, ["--dag", DAG, "--mode", "real", "--run-id", RUN, "--silver-snapshot-run", SILVER, "--wait-seconds", "5", "--run-kind", "monthly"]
    )
    root_other_api = Ends()
    root_other_code = invoke(
        root_other_api, ["--dag", DAG, "--mode", "real", "--run-id", RUN, "--silver-snapshot-run", SILVER, "--wait-seconds", "5", "--capture-root", "raw/"]
    )[0]
    code, _, error, _ = invoke(StandIn(), [*base, "--run-kind", "weekly"])
    return {
        "a kind and a test root reach the run's conf": both == 0
        and api.confs == [{"run_id": RUN, "mode": "real", "run_kind": "monthly", "capture_root": TEST_ROOT}],
        "a kind alone sends the kind and leaves the root to the form": kind_only == 0
        and kind_api.confs == [{"run_id": RUN, "mode": "real", "run_kind": "monthly"}],
        "a root alone sends the root and leaves the kind to the form": root_only == 0
        and root_api.confs == [{"run_id": RUN, "mode": "real", "capture_root": TEST_ROOT}],
        "the explicit defaults are sent as given": explicit == 0
        and explicit_api.confs == [{"run_id": RUN, "mode": "real", "run_kind": "bootstrap", "capture_root": "raw/"}],
        "without either option the conf holds the run and the mode only": plain == 0 and plain_api.confs == [{"run_id": RUN, "mode": "real"}],
        f"the trigger accepts exactly the {len(pairs)} kind and root pairs that the preflight accepts": same,
        "every refused pair is refused before the secret is read and before any Airflow call": refused_quietly,
        "a kind alone is accepted exactly when the preflight accepts it with the default root": all(
            (code == 0) == preflight_accepts(kind, "raw/") for (code, _), kind in zip(kind_alone, kinds, strict=True)
        ),
        "a root alone is accepted exactly when the preflight accepts it with the default kind": all(
            (code == 0) == preflight_accepts("bootstrap", root) for (code, _), root in zip(root_alone, roots, strict=True)
        ),
        "a refused kind names the preflight's reason": code == 1 and "publisher_request_has_wrong_kind" in error,
        "another workflow refuses a run kind before any call": other_code == 1
        and "run kind" in other_error
        and not other_api.calls
        and other_api.token_reads == 0,
        "another workflow refuses a capture root before any call": root_other_code == 1 and not root_other_api.calls and root_other_api.token_reads == 0,
        "status with a run kind is refused": invoke(StandIn({RUN: "queued"}), status("--run-kind", "monthly"))[0] == 2,
        "settle with a capture root is refused": invoke(StandIn({RUN: "queued"}), [*settle(), "--capture-root", "raw/"])[0] == 2,
    }


BASE = "features_0b5e0001"
OTHER_BASE = "features_0b5e0002"
RESEARCH_RUN = "research_5e5ea4c1"
HAI_TYPE = "HAI_1"


class Ends(StandIn):
    """A stand-in whose runs end in success at the first poll."""

    def run(self, dag_id: str, dag_run_id: str) -> dict[str, Any]:
        record = super().run(dag_id, dag_run_id)
        self.states[dag_run_id] = "success"
        return record


def refused_quietly(arguments: list[str], words: str) -> bool:
    """The command exits 1, names ``words`` and reads no secret and calls no API."""
    api = Ends()
    code, printed, error, _ = invoke(api, arguments)
    return code == 1 and printed is None and words in error and not api.calls and api.token_reads == 0


def first(api: StandIn) -> dict[str, Any]:
    """The first conf the stand-in received, or an empty one when it received none."""
    return api.confs[0] if api.confs else {}


def reservation(model: str, drift: str | None = None, **changes: Any) -> dict[str, Any]:
    """The reservation that the drift decision of ``BASE`` writes for the training run of ``model``: the scope of a request for all six types on the primary
    population and the aws lane, with ``changes``, and the drift run that decided."""
    from orchestration import training_contract as contract

    features = contract.model_features_run_id(BASE, model)
    scope = {"model": model, "population": "primary", "hai_types": list(contract.HAI_TYPES), "mlflow": "aws", "base_run": BASE, "features_run": features}
    record = {"schema_version": 1, "event": "reservation", "job": f"train_{model}", "at": "2026-12-10T00:00:00+00:00"}
    return {
        **record,
        "run_id": contract.trained_run_id(BASE, model),
        "scope": {**scope, **changes},
        "drift_run": drift or contract.model_drift_run_id(features),
    }


def reserved(api: StandIn, model: str, **changes: Any) -> StandIn:
    """``api`` with the launch store stand-in holding the reservation of ``model``'s training run on ``BASE`` (``reservation``)."""
    found = reservation(model, **changes)
    api.reservations[found["run_id"]] = found
    return api


def reservation_cases() -> dict[str, bool]:
    """A training start of a drift training group model is checked against the reservation that the launch store holds under its run ID, before the secret
    is read and before any call to Airflow, as the launch preflight checks its launch."""
    from botocore.exceptions import ClientError

    from orchestration import training_contract as contract

    train = ["--dag", "training_dag", "--mode", "real", "--model", "m6", "--base-run", BASE, "--wait-seconds", "5"]
    run = contract.trained_run_id(BASE, "m6")
    deciding = contract.model_drift_run_id(contract.model_features_run_id(BASE, "m4"))
    union = ["HAI_1", "HAI_2"]

    def refused(api: StandIn, arguments: list[str], words: tuple[str, ...], hidden: tuple[str, ...] = ()) -> bool:
        code, printed, error, _ = invoke(api, arguments)
        named = all(word in error for word in words) and not any(word in error for word in hidden)
        return code == 1 and printed is None and named and not api.calls and api.token_reads == 0 and api.reservation_reads == [run]

    other_types = reserved(Ends(), "m6", drift=deciding, hai_types=union)
    other_population = reserved(Ends(), "m6", drift=deciding, hai_types=union, population="sensitivity")
    unknown = reserved(Ends(), "m6", drift=deciding, hai_types=union, review_note="synthetic_marker_value")
    same, reversed_order = reserved(Ends(), "m6", drift=deciding, hai_types=union), reserved(Ends(), "m6", drift=deciding, hai_types=union)
    stored_reversed = [reserved(Ends(), "m6", drift=deciding, hai_types=union[::-1]) for _ in range(2)]
    stored_codes = [
        invoke(api, [*train[:8], "--hai-types", *types, "--wait-seconds", "5"])[0] for api, types in zip(stored_reversed, (union, union[::-1]), strict=True)
    ]
    same_code = invoke(same, [*train[:8], "--hai-types", *union, "--wait-seconds", "5"])[0]
    reversed_code = invoke(reversed_order, [*train[:8], "--hai-types", *union[::-1], "--wait-seconds", "5"])[0]
    unreadable = Ends()
    unreadable.reservations[run] = ClientError({"Error": {"Code": "AccessDenied", "Message": "synthetic"}}, "GetObject")
    outside, latest = Ends(), Ends()
    outside_code = invoke(outside, ["--dag", "training_dag", "--mode", "real", "--model", "m3", "--base-run", BASE, "--wait-seconds", "5"])[0]
    latest_code = invoke(latest, ["--dag", "training_dag", "--mode", "real", "--model", "m1", "--wait-seconds", "5"])[0]
    return {
        "a manual start of a reserved run with other types is refused before any call, naming the run, the reserving drift run and the setting name": refused(
            other_types, [*train[:8], "--hai-types", "HAI_1", "--wait-seconds", "5"], (run, deciding, "hai_types"), ("HAI_1", "HAI_2")
        ),
        "a manual start of a reserved run with another population is refused before any call, never naming a value": refused(
            other_population, [*train[:8], "--hai-types", *union, "--wait-seconds", "5"], (run, deciding, "population"), ("sensitivity", "primary")
        ),
        "a reservation with a setting this code does not know is refused without its value": refused(
            unknown, [*train[:8], "--hai-types", *union, "--wait-seconds", "5"], (run, "setting this code does not know"), ("synthetic_marker_value",)
        ),
        "a manual start with the reserved settings is sent, the types in any order": same_code == 0
        and reversed_code == 0
        and first(same).get("hai_types") == union
        and first(reversed_order).get("run_id") == run,
        "a reservation stored with its types in another order binds the same settings, the start naming them in either order": stored_codes == [0, 0]
        and all(first(api).get("run_id") == run for api in stored_reversed),
        "a manual start of a run of the group with no reservation is refused before any call": refused(Ends(), train, (run, "no reservation")),
        "a launch store that cannot be read refuses the start before any call": refused(unreadable, train, ("launch store cannot be read", "ClientError")),
        "a model outside the group reads no reservation": outside_code == 0 and not outside.reservation_reads,
        "a latest run of a group model that holds no reservation is sent": latest_code == 0 and first(latest).get("features_run") == "latest",
    }


def base_run_cases() -> dict[str, bool]:
    """A base run names the derived runs of the chain of ``orchestration.training_contract``: the training run of a model, the features run it fits on and the
    research run. The conf must be the one the DAGs build for themselves, so a hand start joins the runs that the chain starts."""
    from orchestration import training_contract as contract

    train = ["--dag", "training_dag", "--mode", "real", "--model", "m1", "--base-run", BASE, "--wait-seconds", "5"]
    features = contract.model_features_run_id(BASE, "m1")
    trained = contract.trained_run_id(BASE, "m1")
    api = reserved(Ends(), "m1")
    code, printed, _, _ = invoke(api, train)
    sensitivity = reserved(Ends(), "m1", population="sensitivity", hai_types=[HAI_TYPE])
    invoke(sensitivity, [*train, "--population", "sensitivity", "--hai-types", HAI_TYPE])
    explicit = reserved(Ends(), "m1")
    explicit_code = invoke(explicit, [*train, "--run-id", trained, "--features-run", features])[0]
    hand = Ends()
    invoke(hand, ["--dag", "training_dag", "--mode", "real", "--model", "m3", "--wait-seconds", "5"])
    other = reserved(Ends(), "m4")
    invoke(other, [*train[:5], "m4", *train[6:]])
    expected_training = {
        "run_id": trained,
        "mode": "real",
        "features_run": features,
        "population": "primary",
        "hai_types": list(contract.HAI_TYPES),
        "trigger": "manual",
        "mlflow": "aws",
        "model": "m1",
        "base_run": BASE,
    }
    research = ["--dag", "research_dag", "--mode", "real", "--base-run", BASE, "--wait-seconds", "5"]
    research_api = Ends()
    research_code, research_printed, _, _ = invoke(research_api, research)
    types_api = Ends()
    invoke(types_api, [*research, "--hai-types", HAI_TYPE, "--population", "sensitivity"])
    chained = contract.research_requests("m1", trained, BASE, "primary", list(contract.HAI_TYPES), "aws")[0]["conf"]
    second_run = contract.research_run_id(BASE, 2)
    attempt_api, first_attempt_api = Ends(), Ends()
    attempt_code, attempt_printed, _, _ = invoke(attempt_api, [*research, "--research-attempt", "2"])
    invoke(first_attempt_api, [*research, "--research-attempt", "1"])
    serve = ["--dag", "serving_deploy_dag", "--mode", "real", "--hai-type", HAI_TYPE, "--wait-seconds", "5"]
    canary_api, stable_api, unnamed_api = Ends(), Ends(), Ends()
    canary_code = invoke(canary_api, [*serve, "--deploy-mode", "canary", "--research-run", RESEARCH_RUN])[0]
    stable_code = invoke(stable_api, [*serve, "--deploy-mode", "stable"])[0]
    invoke(unnamed_api, ["--dag", "model_promotion_dag", "--mode", "real", "--hai-type", HAI_TYPE, "--model-version", "7", "--wait-seconds", "5"])
    return {
        "training with a base run triggers the derived training run on the derived features run and names the base run": code == 0
        and printed is not None
        and printed["run_id"] == trained
        and api.confs == [expected_training],
        "the derived training run is the run the drift DAG chains for the model": trained
        == contract.model_training_run_id(contract.model_drift_run_id(features), "m1"),
        "the population and HAI types of a training run with a base run are sent as given": first(sensitivity).get("population") == "sensitivity"
        and first(sensitivity).get("hai_types") == [HAI_TYPE]
        and first(sensitivity).get("run_id") == trained,
        "the run ID and the features run may be named when they are the derived ones": explicit_code == 0 and explicit.confs == [expected_training],
        "another model derives its own runs": first(other).get("run_id") == contract.trained_run_id(BASE, "m4")
        and first(other).get("features_run") == contract.model_features_run_id(BASE, "m4"),
        "training without a base run keeps the hand start: latest features, no base run in the conf": "base_run" not in first(hand)
        and first(hand).get("features_run") == "latest",
        "a base run with another run ID is refused before any call": refused_quietly([*train, "--run-id", RUN], "derived"),
        "a base run with another features run is refused before any call": refused_quietly([*train, "--features-run", BASE], "features"),
        "a training run of the base on the features run of another base is refused before any call": refused_quietly(
            [*train[:6], "--run-id", trained, "--features-run", contract.model_features_run_id(OTHER_BASE, "m1"), "--wait-seconds", "5"],
            f"is not the training run of the features run {contract.model_features_run_id(OTHER_BASE, 'm1')}",
        ),
        "a new training run on a named features run is refused before any call": refused_quietly(
            [*train[:6], "--features-run", features, "--wait-seconds", "5"], f"is not the training run of the features run {features}"
        ),
        "a base run with no model is refused before any call": refused_quietly([*train[:4], *train[6:]], "model"),
        "a base run that is not a run ID is refused before any call": refused_quietly([*train[:7], "latest", *train[8:]], "run ID"),
        "a workflow that takes no base run refuses it before any call": all(
            refused_quietly(["--dag", dag, "--mode", "real", "--base-run", BASE, *extra, "--wait-seconds", "5"], "base run")
            for dag, extra in (
                ("ingestion_dag", ()),
                ("gold_transform_dag", ("--silver-snapshot-run", SILVER)),
                ("model_promotion_dag", ("--hai-type", HAI_TYPE, "--model-version", "7")),
                ("serving_deploy_dag", ("--hai-type", HAI_TYPE, "--deploy-mode", "stable")),
            )
        ),
        "research triggers the research run derived from the base run with the conf the training DAG sends": research_code == 0
        and research_printed is not None
        and research_printed["run_id"] == contract.research_run_id(BASE)
        and research_api.confs == [chained],
        "the research population and HAI types are sent as given": first(types_api).get("hai_types") == [HAI_TYPE]
        and first(types_api).get("population") == "sensitivity",
        "research without a base run is refused before any call": refused_quietly(
            ["--dag", "research_dag", "--mode", "real", "--wait-seconds", "5"], "base_run"
        ),
        "research with another run ID is refused before any call": refused_quietly([*research, "--run-id", RUN], "derived"),
        "research on the local MLflow lane is refused before any call": refused_quietly([*research, "--mlflow", "local"], "mlflow=local"),
        "research attempt 2 triggers the research run of that attempt and records the attempt in the conf": attempt_code == 0
        and attempt_printed is not None
        and attempt_printed["run_id"] == second_run != contract.research_run_id(BASE)
        and attempt_api.confs == [{**chained, "run_id": second_run, "research_attempt": 2}],
        "research attempt 1 is the default run with no attempt in the conf": first_attempt_api.confs == [chained],
        "a research attempt outside 1 to 99 is refused before any call": refused_quietly([*research, "--research-attempt", "0"], "research attempt")
        and refused_quietly([*research, "--research-attempt", "100"], "research attempt"),
        "a research run ID that is not the attempt's derived run is refused before any call": refused_quietly(
            [*research, "--research-attempt", "2", "--run-id", contract.research_run_id(BASE)], "derived"
        )
        and refused_quietly([*research, "--research-attempt", "2", "--run-id", RUN], "derived"),
        "the derived run of attempt 2 may be named": invoke(Ends(), [*research, "--research-attempt", "2", "--run-id", second_run])[0] == 0,
        "a workflow that is not research refuses a research attempt before any call": refused_quietly([*train, "--research-attempt", "2"], "research attempt"),
        "a research attempt without a base run is refused before any call": refused_quietly(
            ["--dag", "research_dag", "--mode", "real", "--research-attempt", "2", "--wait-seconds", "5"], "base run"
        ),
        "a canary deploy names the research run and the type and the mode and nothing else": canary_code == 0
        and canary_api.confs
        == [{"run_id": first(canary_api).get("run_id"), "mode": "real", "hai_type": HAI_TYPE, "deploy_mode": "canary", "research_run": RESEARCH_RUN}],
        "a stable deploy leaves the research run to the form": stable_code == 0
        and stable_api.confs
        == [{"run_id": first(stable_api).get("run_id"), "mode": "real", "hai_type": HAI_TYPE, "deploy_mode": "stable", "research_run": "latest"}],
        "a canary deploy without a research run ID is refused before any call": refused_quietly([*serve, "--deploy-mode", "canary"], "research run")
        and refused_quietly([*serve, "--deploy-mode", "canary", "--research-run", "latest"], "research run"),
        "a stable deploy that names a research run is refused before any call": refused_quietly(
            [*serve, "--deploy-mode", "stable", "--research-run", RESEARCH_RUN], "research run"
        ),
        "a deploy without a mode or with another mode is refused before any call": refused_quietly(serve, "serving")
        and refused_quietly([*serve, "--deploy-mode", "rollout"], "serving"),
        "a deploy without a type is refused before any call": refused_quietly(
            ["--dag", "serving_deploy_dag", "--mode", "real", "--deploy-mode", "stable", "--wait-seconds", "5"], "serving"
        ),
        "a workflow that is not a deploy refuses a deploy mode and a research run before any call": refused_quietly(
            [*train[:8], "--deploy-mode", "stable", "--wait-seconds", "5"], "deploy"
        )
        and refused_quietly(["--dag", "research_dag", "--mode", "real", "--base-run", BASE, "--research-run", RESEARCH_RUN, "--wait-seconds", "5"], "deploy"),
        "the promotion of a version keeps its own options": unnamed_api.confs
        == [{"run_id": first(unnamed_api).get("run_id"), "mode": "promote", "hai_type": HAI_TYPE, "model_version": "7", "mlflow": "aws"}],
    }


FEATURES_RUN = "features_fixed_effects_0a0a0a06"


def drift_attempt_cases() -> dict[str, bool]:
    """The drift check of a model run cannot launch again once its launch ended, so ``--drift-attempt N`` (2 to 99) starts it as a run of its own: the run
    ID derives from the model's features run and the attempt, and every refusal comes before the secret is read and before any Airflow call."""
    from orchestration import training_contract as contract

    class Ends(StandIn):
        def run(self, dag_id: str, dag_run_id: str) -> dict[str, Any]:
            record = super().run(dag_id, dag_run_id)
            self.states[dag_run_id] = "success"
            return record

    start = ["--dag", DRIFT, "--mode", "real", "--model", "m6", "--features-run", FEATURES_RUN, "--wait-seconds", "5"]
    second = contract.model_drift_run_id(FEATURES_RUN, 2)
    api = Ends()
    code, printed, _, _ = invoke(api, [*start, "--drift-attempt", "2"])
    named = Ends()
    named_code = invoke(named, [*start, "--drift-attempt", "2", "--run-id", second])[0]
    later = Ends()
    later_code = invoke(later, [*start[:7], f"{FEATURES_RUN}_2", *start[8:], "--drift-attempt", "3"])[0]
    return {
        "drift attempt 2 triggers the drift run of that attempt with the conf the features DAG builds and names the attempt": code == 0
        and printed is not None
        and printed["run_id"] == second != contract.model_drift_run_id(FEATURES_RUN)
        and api.confs == [{"run_id": second, "mode": "real", "mlflow": "aws", "model": "m6", "features_run": FEATURES_RUN, "drift_attempt": 2}],
        "the derived run of attempt 2 may be named": named_code == 0 and named.confs == api.confs,
        "the drift DAG without an attempt is still refused before any call": refused_quietly(start, "features DAG"),
        "attempt 1 is the features DAG's run and is refused before any call": refused_quietly([*start, "--drift-attempt", "1"], "features DAG"),
        "a drift attempt outside 2 to 99 is refused before any call": refused_quietly([*start, "--drift-attempt", "0"], "drift attempt")
        and refused_quietly([*start, "--drift-attempt", "100"], "drift attempt"),
        "a drift run ID that is not the attempt's derived run is refused before any call": refused_quietly(
            [*start, "--drift-attempt", "2", "--run-id", RUN], "derived"
        )
        and refused_quietly([*start, "--drift-attempt", "2", "--run-id", contract.model_drift_run_id(FEATURES_RUN)], "derived"),
        "an attempt that is not above the features run's own takes a first check's run ID and is refused before any call": all(
            refused_quietly([*start[:7], f"{FEATURES_RUN}_{own}", *start[8:], "--drift-attempt", str(attempt)], "first drift check")
            for own, attempt in ((2, 2), (3, 2), (3, 3), (99, 99))
        ),
        "an attempt above a later features run's own is triggered under that attempt's run ID": later_code == 0
        and later.confs
        == [
            {
                "run_id": contract.model_drift_run_id(f"{FEATURES_RUN}_2", 3),
                "mode": "real",
                "mlflow": "aws",
                "model": "m6",
                "features_run": f"{FEATURES_RUN}_2",
                "drift_attempt": 3,
            }
        ],
        "a drift attempt needs a model of the contract and a features run ID": refused_quietly(
            ["--dag", DRIFT, "--mode", "real", "--features-run", FEATURES_RUN, "--drift-attempt", "2", "--wait-seconds", "5"], "model"
        )
        and refused_quietly(["--dag", DRIFT, "--mode", "real", "--model", "m6", "--drift-attempt", "2", "--wait-seconds", "5"], "features run")
        and refused_quietly([*start[:7], "latest", *start[8:], "--drift-attempt", "2"], "features run"),
        "a workflow that is not the drift check refuses a drift attempt before any call": refused_quietly(
            ["--dag", "training_dag", "--mode", "real", "--model", "m1", "--base-run", BASE, "--drift-attempt", "2", "--wait-seconds", "5"], "drift attempt"
        ),
        "a drift attempt is refused with a status, settle or clear action": all(
            invoke(Ends(), ["--dag", DRIFT, flag, "--run-id", second, "--drift-attempt", "2", "--wait-seconds", "5"])[0] == 2
            for flag in ("--status", "--settle", "--clear-failed")
        ),
    }


LIVE = "drift_live_check_dag"
LIVE_FORM = Path(__file__).resolve().parents[2] / "dags/drift_live_check_dag.py"


def live_check_cases() -> dict[str, bool]:
    """The on-demand live drift check is started by hand with a run ID, a model and an HAI type: the form of ``dags/drift_live_check_dag.py`` and no other
    option. Every refusal comes before the secret is read and before any Airflow call."""

    class Ends(StandIn):
        def run(self, dag_id: str, dag_run_id: str) -> dict[str, Any]:
            record = super().run(dag_id, dag_run_id)
            self.states[dag_run_id] = "success"
            return record

    start = ["--dag", LIVE, "--mode", "real", "--model", "m2", "--hai-type", HAI_TYPE, "--wait-seconds", "5"]
    api, named = Ends(), Ends()
    code, printed, _, _ = invoke(api, start)
    named_code = invoke(named, [*start, "--run-id", RUN])[0]
    declared = {
        key.value
        for node in ast.walk(ast.parse(LIVE_FORM.read_text()))
        if isinstance(node, ast.Dict)
        for key in node.keys
        if isinstance(key, ast.Constant) and key.value in {"run_id", "mode", "model", "hai_type"}
    }
    refused_with = {
        "--features-run": (FEATURES_RUN, "features run"),
        "--base-run": (BASE, "base run"),
        "--drift-attempt": ("2", "drift attempt"),
        "--deploy-mode": ("stable", "deploy"),
        "--research-run": (RESEARCH_RUN, "deploy"),
        "--model-version": ("7", "model version"),
        "--silver-snapshot-run": (SILVER, "silver"),
        "--gold-snapshot-run": (SILVER, "gold"),
        "--run-kind": ("monthly", "run kind"),
        "--capture-root": ("raw/", "capture root"),
        "--research-attempt": ("2", "research attempt"),
        "--population": ("sensitivity", "takes only"),
        "--mlflow": ("local", "takes only"),
        "--hai-types": ("HAI_6", "takes only"),
        "--trigger": ("drift:anything", "takes only"),
        "--promotion-mode": ("rollback", "takes only"),
    }
    return {
        "the live check triggers with the run, the mode, the model and the type and nothing else": code == 0
        and printed is not None
        and printed["state"] == "success"
        and api.confs == [{"run_id": first(api).get("run_id"), "mode": "real", "model": "m2", "hai_type": HAI_TYPE}]
        and re.fullmatch(trigger_dag.RUN_ID.pattern, str(first(api).get("run_id"))) is not None
        and re.fullmatch("drift_elastic_net_[a-f0-9]{8}", str(first(api).get("run_id"))) is not None,
        "a named run ID is used as given": named_code == 0 and named.confs == [{"run_id": RUN, "mode": "real", "model": "m2", "hai_type": HAI_TYPE}],
        "the conf keys are exactly the parameters of the DAG's form": set(first(api)) == declared == {"run_id", "mode", "model", "hai_type"},
        "a run ID that is not a run ID is refused before any call": refused_quietly([*start, "--run-id", "latest"], "run ID"),
        "a mode other than real is refused before any call": refused_quietly([*start[:3], "promote", *start[4:]], "mode"),
        "a live check without a model or without a type is refused before any call": refused_quietly([*start[:4], *start[6:]], "live drift check")
        and refused_quietly([*start[:6], *start[8:]], "live drift check"),
        "a model or a type outside the contract is stopped by the parser": invoke(Ends(), [*start[:5], "m7", *start[6:]])[0] == 2
        and invoke(Ends(), [*start[:7], "HAI_9", *start[8:]])[0] == 2,
        "every option of another workflow is refused before any call": all(
            refused_quietly([*start, flag, value], words) for flag, (value, words) in refused_with.items()
        ),
        "the status of a live run can be read": invoke(StandIn({RUN: "success"}), ["--dag", LIVE, "--status", "--run-id", RUN, "--wait-seconds", "5"])[0] == 0,
    }


PIPELINE_RUN = "pipeline_0a1b2c3d"
BRONZE_RUN = "bronze_0a1b2c3d"
BRONZE = "bronze_dag"
RETRY = "ingestion_retry_dag"
ORIGINAL = "ingestion_0a1b2c3d"
ORIGINAL_ATTEMPT = "ingestion_0a1b2c3d_2"
RETRY_RUN = "ingestion_retry_0a1b2c3d_2"


def bronze_cases() -> dict[str, bool]:
    """``bronze_dag`` is started by hand with a bronze run ID (a new one when absent) and no other option; its status, settle and clear-failed take its
    runs, and it is activated alone (a hand start of one DAG activates only that DAG)."""
    base = ["--dag", BRONZE, "--mode", "real", "--wait-seconds", "5"]

    def started(*extra: str) -> tuple[int, Ends]:
        api = Ends()
        return invoke(api, [*base, *extra])[0], api

    plain_code, plain = started()
    named_code, named = started("--run-id", BRONZE_RUN)
    made = plain.confs[0]["run_id"] if plain.confs else ""
    clearable = Clearable({BRONZE_RUN: "failed"}, {"bronze_stage": "success", "source_objects": "success", "bronze_load": "failed"})
    cleared = invoke(clearable, ["--dag", BRONZE, "--clear-failed", "--run-id", BRONZE_RUN, "--wait-seconds", "5"])
    settling = StandIn({BRONZE_RUN: "running"})
    settled = invoke(settling, ["--dag", BRONZE, "--settle", "--run-id", BRONZE_RUN, "--wait-seconds", "5"])
    return {
        "a start with no run ID makes a bronze run ID and sends the mode only": plain_code == 0
        and re.fullmatch(r"bronze_[a-f0-9]{8}", made) is not None
        and plain.confs == [{"run_id": made, "mode": "real"}],
        "a named bronze run is sent as given": named_code == 0 and named.confs == [{"run_id": BRONZE_RUN, "mode": "real"}],
        "a hand start activates the bronze DAG alone": plain.paused == {BRONZE: False},
        "a run ID of another name is refused before any call": all(
            refused_quietly([*base, "--run-id", bad], "run ID")
            for bad in ("silver_0a1b2c3d", "ingestion_0a1b2c3d", "pipeline_0a1b2c3d", "latest", "bronze_0a1b2c3", "bronze_0a1b2c3d_1")
        ),
        "an option of another workflow is refused before any call": all(
            refused_quietly([*base, flag, value], words)
            for flag, value, words in (
                ("--silver-snapshot-run", SILVER, "silver snapshot"),
                ("--start-from", "bronze", "start"),
                ("--run-kind", "monthly", "run kind"),
            )
        ),
        "the status of a bronze run can be read": invoke(
            StandIn({BRONZE_RUN: "success"}), ["--dag", BRONZE, "--status", "--run-id", BRONZE_RUN, "--wait-seconds", "5"]
        )[0]
        == 0,
        "settle marks a running bronze run failed": settled[0] == 0 and settling.states[BRONZE_RUN] == "failed",
        "clear-failed runs the failed task of a failed bronze run again": cleared[0] == 0 and clearable.cleared == [(BRONZE, BRONZE_RUN, ["bronze_load"])],
    }


def activation_cases() -> dict[str, bool]:
    """A hand start of the first DAG activates the whole inventory of the pipeline first (a fresh deployment creates every DAG paused), the children before the
    first DAG, and names the DAG that cannot be activated; no run is created then."""
    inventory = list(PIPELINE_ACTIVE_DAGS)
    base = ["--dag", PIPELINE_DAG, "--mode", "real", "--wait-seconds", "5"]
    order: list[str] = []

    class Recording(Ends):
        def unpause(self, dag_id: str) -> None:
            order.append(dag_id)
            super().unpause(dag_id)

    class Missing(Ends):
        def unpause(self, dag_id: str) -> None:
            if dag_id == "silver_transform_dag":
                raise AirflowApiError("GET /dags/silver_transform_dag: status 404: not found")
            super().unpause(dag_id)

    api = Recording()
    api.paused = {dag: True for dag in inventory}
    code = invoke(api, base)[0]
    missing = Missing()
    miss_code, printed, error, _ = invoke(missing, base)
    return {
        "every DAG of the inventory is unpaused before the run is created": code == 0
        and api.paused == {dag: False for dag in inventory}
        and api.calls[: 3 * len(inventory) + 1] == ["dag", "unpause", "dag"] * len(inventory) + ["trigger"],
        "the children are activated before the first DAG": order[-1] == PIPELINE_DAG and sorted(order) == sorted(inventory),
        "a DAG that cannot be activated is named and nothing is created": miss_code == 1
        and printed is None
        and "silver_transform_dag" in error
        and "cannot be activated" in error
        and "trigger" not in missing.calls,
        "a hand start of another workflow activates that workflow alone": invoke(
            Ends(), ["--dag", DAG, "--mode", "real", "--run-id", RUN, "--silver-snapshot-run", SILVER, "--wait-seconds", "5"]
        )[0]
        == 0,
    }


def unpause_cases() -> dict[str, bool]:
    """An unpause is sent only for a DAG that reads paused, once, and the pause state read afterwards decides what it did, not its answer."""
    start = ["--dag", DAG, "--mode", "real", "--run-id", RUN, "--silver-snapshot-run", SILVER, "--wait-seconds", "5"]

    class Active(Ends):
        def dag(self, dag_id: str) -> dict[str, Any] | None:
            self.paused.setdefault(dag_id, False)
            return super().dag(dag_id)

    class Lost(Ends):
        def unpause(self, dag_id: str) -> None:
            super().unpause(dag_id)
            raise AirflowApiError(f"PATCH /dags/{dag_id}: TimeoutError")

    class Ignored(Ends):
        def unpause(self, dag_id: str) -> None:
            self.call("unpause")

    class Unknown(Ends):
        def dag(self, dag_id: str) -> dict[str, Any] | None:
            self.call("dag")
            return None

    class NoState(Ends):
        def dag(self, dag_id: str) -> dict[str, Any] | None:
            self.call("dag")
            return {"dag_id": dag_id}

    active, lost, ignored, unknown, silent = Active(), Lost(), Ignored(), Unknown(), NoState()
    active_code = invoke(active, start)[0]
    lost_code = invoke(lost, start)[0]
    ignored_code, _, ignored_error, _ = invoke(ignored, start)
    unknown_code, _, unknown_error, _ = invoke(unknown, start)
    silent_code, _, silent_error, _ = invoke(silent, start)
    return {
        "a DAG that reads active is not unpaused": active_code == 0 and "unpause" not in active.calls and "trigger" in active.calls,
        "an unpause that takes effect and loses its answer creates the run, and is sent once": lost_code == 0
        and lost.calls.count("unpause") == 1
        and "trigger" in lost.calls,
        "an unpause that is answered and takes no effect creates no run": ignored_code == 1
        and "cannot be activated" in ignored_error
        and ignored.calls.count("unpause") == 1
        and "trigger" not in ignored.calls,
        "a DAG that Airflow does not hold is named and nothing is sent": unknown_code == 1
        and "cannot be activated" in unknown_error
        and "unpause" not in unknown.calls
        and "trigger" not in unknown.calls,
        "a DAG record without its pause state is not unpaused and creates no run": silent_code == 1
        and DAG in silent_error
        and "unpause" not in silent.calls
        and "trigger" not in silent.calls,
    }


REGEX_EXTRA = json.dumps({"host_name": "synthetic", "full_command": repr(["airflow", "dags", "pause", "--treat-dag-id-as-regex", "-y", "^gold_.*"])})


def identity_cases() -> dict[str, bool]:
    """A start carries a marker that a run read returns, so a reader can tell the run from one that another actor made. A start with ``--require-active`` and
    the read ``--active`` never change a pause state; ``--activate`` is the operator's own unpause. A request that meets HTTP 409 names the status."""
    start = ["--dag", DAG, "--mode", "real", "--run-id", RUN, "--silver-snapshot-run", SILVER, "--wait-seconds", "5"]
    marker = "publish_fault_test:" + "0123456789abcdef" * 2
    activate = ["--dag", DAG, "--activate", "--wait-seconds", "5"]

    class Active(Ends):
        def dag(self, dag_id: str) -> dict[str, Any] | None:
            self.paused.setdefault(dag_id, False)
            return super().dag(dag_id)

    class Ignored(Ends):
        def unpause(self, dag_id: str) -> None:
            self.call("unpause")

    class Taken(Active):
        def trigger(self, dag_id: str, dag_run_id: str, conf: dict[str, Any], note: str | None = None) -> dict[str, Any]:
            self.call("trigger")
            raise AirflowApiError(f"POST /dags/{dag_id}/dagRuns: status 409: the run exists")

    marked = Active()
    marked_code = invoke(marked, [*start, "--marker", marker, "--require-active"])[0]
    read = invoke(marked, status())
    unmarked = Active()
    invoke(unmarked, start)
    paused = Ends()
    paused_code, paused_out, paused_error, _ = invoke(paused, [*start, "--marker", marker, "--require-active"])
    pipeline = Ends()
    pipeline.paused = {dag: False for dag in PIPELINE_ACTIVE_DAGS} | {"silver_transform_dag": True}
    pipeline_code, _, pipeline_error, _ = invoke(pipeline, ["--dag", PIPELINE_DAG, "--mode", "real", "--require-active", "--wait-seconds", "5"])
    taken = Taken()
    taken_code, _, taken_error, _ = invoke(taken, start)
    gone = Active(down=True)
    gone_code, _, gone_error, _ = invoke(gone, [*start, "--require-active"])
    reads_paused = Ends()
    off_code, off, _, _ = invoke(reads_paused, ["--dag", DAG, "--active", "--wait-seconds", "5"])
    reads_active = Active()
    on_code, on, _, _ = invoke(reads_active, ["--dag", DAG, "--active", "--wait-seconds", "5"])
    inventory = Ends()
    inventory.paused = {dag: False for dag in PIPELINE_ACTIVE_DAGS} | {"silver_transform_dag": True}
    part_code, part, _, _ = invoke(inventory, ["--dag", PIPELINE_DAG, "--active", "--wait-seconds", "5"])
    lost = Ends(down=True)
    lost_code, lost_out, lost_error, _ = invoke(lost, ["--dag", DAG, "--active", "--wait-seconds", "5"])
    operator = Ends()
    operator_code, operator_out, _, _ = invoke(operator, activate)
    already = Active()
    already_code = invoke(already, activate)[0]
    stuck = Ignored()
    stuck_code, _, stuck_error, _ = invoke(stuck, activate)

    class Repaused(Ends):
        def dag(self, dag_id: str) -> dict[str, Any] | None:
            record = super().dag(dag_id)
            if "unpause" in self.calls:
                self.paused[dag_id] = True  # another actor pauses the DAG after the unpause: the final read reads paused
            return record

    repaused = Repaused()
    repaused_code, repaused_out, _, _ = invoke(repaused, activate)
    listing = Active()
    invoke(listing, [*start, "--marker", marker])
    listing.calls.clear()
    list_code, listed, _, _ = invoke(listing, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
    empty = Ends()
    empty_code, none_listed, _, _ = invoke(empty, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
    broken_listing = Active(down=True)
    broken_code, broken_out, broken_error, _ = invoke(broken_listing, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
    audited = Active()
    audited.event_log = [
        {"event_log_id": 3, "when": "2026-12-09T10:00:03Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": true, "method": "PATCH"}'},
        {"event_log_id": 4, "when": "2026-12-09T10:00:04Z", "event": "patch_dag", "dag_id": "silver_transform_dag", "extra": '{"is_paused": true}'},
        {"event_log_id": 5, "when": "2026-12-09T10:00:05Z", "event": "patch_dags", "dag_id": None, "extra": '{"is_paused": false}'},
        {"event_log_id": 6, "when": "2026-12-09T10:00:06Z", "event": "cli_dag_pause", "dag_id": DAG, "extra": None},
        {"event_log_id": 7, "when": "2026-12-09T10:00:07Z", "event": "get_dag", "dag_id": DAG, "extra": None},
        {"event_log_id": 8, "when": "2026-12-09T10:00:08Z", "event": "bulk_dags", "dag_id": None, "extra": '{"actions": []}'},
        {"event_log_id": 9, "when": "2026-12-09T10:00:09Z", "event": "cli_dag_unpause", "dag_id": DAG, "extra": None},
        {"event_log_id": 10, "when": "2026-12-09T10:00:10Z", "event": "patch_dag_run", "dag_id": DAG, "extra": '{"note": "x"}'},
        {"event_log_id": 11, "when": "2026-12-09T10:00:11Z", "event": "cli_dag_pause", "dag_id": "^gold_.*", "extra": REGEX_EXTRA},
        {"event_log_id": 12, "when": "2026-12-09T10:00:12Z", "event": "cli_dag_unpause", "dag_id": "^gold_.*", "extra": REGEX_EXTRA},
    ]
    audit_code, audit_out, _, _ = invoke(audited, ["--dag", DAG, "--runs", "--wait-seconds", "5"])

    class Unlisted(Active):
        def events(self, pattern: str, after_id: int = 0) -> list[dict[str, Any]]:
            self.call("events")
            raise AirflowApiError("the event log listing of the DAG has no row list or no total")

    unlisted = Unlisted()
    unlisted_code, unlisted_out, unlisted_error, _ = invoke(unlisted, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
    expected_events = [
        {"id": 3, "when": "2026-12-09T10:00:03Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": true, "method": "PATCH"}'},
        {"id": 4, "when": "2026-12-09T10:00:04Z", "event": "patch_dag", "dag_id": "silver_transform_dag", "extra": '{"is_paused": true}'},
        {"id": 5, "when": "2026-12-09T10:00:05Z", "event": "patch_dags", "dag_id": None, "extra": '{"is_paused": false}'},
        {"id": 6, "when": "2026-12-09T10:00:06Z", "event": "cli_dag_pause", "dag_id": DAG, "extra": None},
        {"id": 8, "when": "2026-12-09T10:00:08Z", "event": "bulk_dags", "dag_id": None, "extra": '{"actions": []}'},
        {"id": 9, "when": "2026-12-09T10:00:09Z", "event": "cli_dag_unpause", "dag_id": DAG, "extra": None},
        {"id": 11, "when": "2026-12-09T10:00:11Z", "event": "cli_dag_pause", "dag_id": "^gold_.*", "extra": REGEX_EXTRA},
        {"id": 12, "when": "2026-12-09T10:00:12Z", "event": "cli_dag_unpause", "dag_id": "^gold_.*", "extra": REGEX_EXTRA},
    ]
    alone: dict[str, Any] = {}
    for name in PAUSE_EVENT_NAMES:
        single = Active()
        single.event_log = [{"event_log_id": 1, "when": "2026-12-09T10:00:01Z", "event": name, "dag_id": DAG, "extra": None}]
        alone[name] = invoke(single, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
    malformed = Active()
    malformed.event_log = [
        {"event_log_id": 2, "when": "2026-12-09T10:00:02Z", "dag_id": DAG, "extra": '{"is_paused": true}'},
        {"when": "2026-12-09T10:00:03Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": true}'},
        {"event_log_id": 4, "when": "2026-12-09T10:00:04Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": false}'},
        {"event_log_id": 4, "when": "2026-12-09T10:00:05Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": true}'},
    ]
    malformed_code, malformed_out, _, _ = invoke(malformed, ["--dag", DAG, "--runs", "--wait-seconds", "5"])

    class OddRuns(Active):
        def runs(self, dag_id: str, states: tuple[str, ...] = (), since: str | None = None) -> list[Any]:
            rows = super().runs(dag_id, states)
            return [*rows, None, *rows]

    odd = OddRuns()
    invoke(odd, [*start, "--marker", marker])
    odd_code, odd_out, _, _ = invoke(odd, ["--dag", DAG, "--runs", "--wait-seconds", "5"])

    class OtherDag(Active):
        def dag(self, dag_id: str) -> dict[str, Any] | None:
            record = super().dag(dag_id)
            return None if record is None else {**record, "dag_id": "silver_transform_dag"}

    other_dag_read = invoke(OtherDag(), ["--dag", DAG, "--runs", "--wait-seconds", "5"])
    resume = {"event_log_id": 1, "when": "2026-12-09T10:00:01Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": false}'}
    pause = {"event_log_id": 2, "when": "2026-12-09T10:00:02Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": true}'}

    class Bound(Active):
        """The audit log and run listing through the real paged reader, as ``edit(filter, rows)`` changes each filter's rows to its pages and total."""

        def __init__(self, edit: Callable[[str, list[Any]], tuple[list[Any], int]], runs: Callable[[list[Any]], tuple[list[Any], int]] | None = None) -> None:
            super().__init__()
            self.edit, self.run_edit = edit, runs

        def events(self, pattern: str, after_id: int = 0) -> list[Any]:
            rows, total = self.edit(pattern, super().events(pattern))
            return through_pages("event_logs", rows, total, lambda api: api.events(pattern))

        def runs(self, dag_id: str, states: tuple[str, ...] = (), since: str | None = None) -> list[Any]:
            rows = super().runs(dag_id, states)
            if self.run_edit is None:
                return rows
            listed, total = self.run_edit(rows)
            return through_pages("dag_runs", listed, total, lambda api: api.runs(dag_id, states))

    def bound_runs(api: Active) -> tuple[int, dict[str, Any] | None]:
        api.event_log = [resume, pause]
        invoke(api, [*start, "--marker", marker])
        code, out, _, _ = invoke(api, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
        return code, out

    def whole(_pattern: str, rows: list[Any]) -> tuple[list[Any], int]:
        return rows, len(rows)

    repeated = bound_runs(Bound(lambda pattern, rows: ([*rows, rows[0]], len(rows) + 1) if pattern == "patch_dag" else (rows, len(rows))))
    short_filter = bound_runs(Bound(lambda pattern, rows: (rows, len(rows) + (pattern == "patch_dags"))))
    foreign_event = bound_runs(
        Bound(lambda pattern, rows: ([*rows, {**resume, "event_log_id": 3}], len(rows) + 1) if pattern == "cli_dag_pause" else (rows, len(rows)))
    )
    short_runs = bound_runs(Bound(whole, lambda rows: (rows, len(rows) + 1)))
    other_dag = bound_runs(Bound(whole, lambda rows: ([*rows, {**rows[0], "dag_id": "silver_transform_dag", "dag_run_id": "silver_1a2b3c4d"}], len(rows) + 1)))
    printed = [{"id": 1, "when": "2026-12-09T10:00:01Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": false}'}]
    printed.append({**printed[0], "id": 2, "when": "2026-12-09T10:00:02Z", "extra": '{"is_paused": true}'})
    paged = trigger_dag.AirflowApi(8080, "synthetic")
    answer = {"dag_runs": [{"dag_run_id": RUN, "state": "success"}, None, {"dag_run_id": RUN, "state": "failed"}, {"state": "queued"}], "total_entries": 4}
    with mock.patch.object(trigger_dag.AirflowApi, "request", return_value=answer):
        paged_rows = paged.runs(DAG)
    short = {"dag_runs": [{"dag_run_id": RUN, "state": "success"}], "total_entries": 1}
    with mock.patch.object(trigger_dag.AirflowApi, "request", side_effect=[{**short, "total_entries": 2}, {"dag_runs": [], "total_entries": 2}]):
        try:
            paged.runs(DAG)
            short_refused = False
        except AirflowApiError:
            short_refused = True
    unrelated = bound_runs(
        Bound(
            lambda pattern, rows: (
                ([*rows, {**resume, "event_log_id": 5, "event": "synthetic_unrelated"}], len(rows) + 1) if pattern == "patch_dag" else (rows, len(rows))
            )
        )
    )
    observer = bound_runs(
        Bound(
            lambda pattern, rows: (
                ([*rows, {**resume, "event_log_id": 6, "event": "patch_dag_observer"}], len(rows) + 1) if pattern == "patch_dag" else (rows, len(rows))
            )
        )
    )

    class OnePage(Active):
        """The patch_dag filter through the real one-page reader, its one page what ``page`` makes of the filter's rows."""

        def __init__(self, page: Callable[[list[Any]], Any]) -> None:
            super().__init__()
            self.answer = page

        def events(self, pattern: str, after_id: int = 0) -> list[Any]:
            rows = super().events(pattern)
            if pattern != "patch_dag":
                return rows
            with mock.patch.object(airflow_api.AirflowApi, "request", side_effect=[self.answer(rows)]):
                return airflow_api.AirflowApi(8080, "synthetic").events(pattern)

    try:
        not_json = bound_runs(OnePage(lambda _rows: json.JSONDecodeError("Expecting value", "{", 0)))
    except json.JSONDecodeError:
        not_json = (1, None)
    no_total = bound_runs(OnePage(lambda rows: {"event_logs": rows}))
    next_page = bound_runs(OnePage(lambda rows: {"event_logs": rows[:1], "total_entries": len(rows)}))
    other_dag_runs = bound_runs(OtherDag())
    return {
        "--runs names a filter that answers a row of an unrelated event in unread and leaves that row out": unrelated[0] == 0
        and (unrelated[1] or {}).get("pause_events") == printed
        and (unrelated[1] or {}).get("unread") == ["the audit log filter patch_dag answered a row of an event it does not name"],
        "--runs leaves out a row whose event holds its filter but is outside the closed list, with nothing unread (control)": observer[0] == 0
        and (observer[1] or {}).get("pause_events") == printed
        and "unread" not in (observer[1] or {}),
        "--runs names the filter in unread when its one page is not JSON, with no row of it": not_json[0] == 0
        and (not_json[1] or {}).get("pause_events") == []
        and (not_json[1] or {}).get("unread") == ["the audit log filter patch_dag was not read whole"],
        "--runs keeps the rows of a page that names a total past them and names the filter in unread, never reading a next page": next_page[0] == 0
        and (next_page[1] or {}).get("pause_events") == printed[:1]
        and (next_page[1] or {}).get("unread") == ["the audit log filter patch_dag was not read whole"],
        "--runs keeps the rows of a page that names no total and names the filter in unread": no_total[0] == 0
        and (no_total[1] or {}).get("pause_events") == printed
        and (no_total[1] or {}).get("unread") == ["the audit log filter patch_dag was not read whole"],
        "--runs still reads the runs and the audit log when the DAG read answers another DAG, its pause state null and named in unread": other_dag_runs[0] == 0
        and (other_dag_runs[1] or {}).get("active", False) is None
        and (other_dag_runs[1] or {}).get("pause_events") == printed
        and (other_dag_runs[1] or {}).get("unread") == ["the pause state of the DAG was not read"],
        "--runs prints a row that one audit filter answers twice alike each time and names the filter in unread, so its reader refuses the repeat": repeated[0]
        == 0
        and (repeated[1] or {}).get("pause_events") == [printed[0], printed[0], printed[1]]
        and (repeated[1] or {}).get("unread") == ["the audit log filter patch_dag answered one row ID twice"],
        "--runs keeps the rows of every filter read whole and names a later filter whose pages are short in unread": short_filter[0] == 0
        and (short_filter[1] or {}).get("pause_events") == printed
        and (short_filter[1] or {}).get("unread") == ["the audit log filter patch_dags was not read whole"],
        "--runs leaves out a row whose event its filter does not name and names that filter in unread": foreign_event[0] == 0
        and (foreign_event[1] or {}).get("pause_events") == printed
        and (foreign_event[1] or {}).get("unread") == ["the audit log filter cli_dag_pause answered a row of an event it does not name"],
        "--runs keeps the rows of a short run listing and names it in unread": short_runs[0] == 0
        and [row.get("run_id") for row in (short_runs[1] or {}).get("runs", [])] == [RUN]
        and (short_runs[1] or {}).get("unread") == ["the DAG run listing was not read whole"],
        "--runs prints no pause state for a DAG read that Airflow answers with another DAG": other_dag_read[0] == 0
        and (other_dag_read[1] or {}).get("active", False) is None,
        "--runs leaves out a run of another DAG and names it in unread": other_dag[0] == 0
        and [row.get("run_id") for row in (other_dag[1] or {}).get("runs", [])] == [RUN]
        and (other_dag[1] or {}).get("unread") == ["the DAG run listing answered a run of another DAG"],
        "--runs prints an audit row without its event, one without its ID and two rows that share an ID as answered, never dropping one": malformed_code == 0
        and (malformed_out or {}).get("pause_events")
        == [
            {"id": 2, "when": "2026-12-09T10:00:02Z", "dag_id": DAG, "extra": '{"is_paused": true}'},
            {"id": 4, "when": "2026-12-09T10:00:04Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": false}'},
            {"id": 4, "when": "2026-12-09T10:00:05Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": true}'},
            {"when": "2026-12-09T10:00:03Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": true}'},
        ],
        "--runs prints a run row that is not an object and a repeated run row as answered, never dropping one": odd_code == 0
        and [row if row is None else row.get("run_id") for row in (odd_out or {}).get("runs", [])] == [RUN, None, RUN],
        "the API's paged run listing returns a row that is not an object, a repeated ID and a row without its ID, and refuses only a listing that is not "
        "its total": paged_rows == answer["dag_runs"] and short_refused,
        "a marker is sent as the note of the new run": marked_code == 0 and marked.notes.get(RUN) == marker,
        "--runs prints the pause state, every run with its state, note and submitted conf, and the pause events, and reads only those": list_code == 0
        and listed
        == {
            "dag": DAG,
            "active": True,
            "runs": [{"run_id": RUN, "state": "success", "note": marker, "conf": {"run_id": RUN, "mode": "real", "silver_snapshot_run": SILVER}}],
            "pause_events": [],
            "window_start": listing.window,
            "audit_id": 0,
            "clock": [{"date": DATE, "local": LOCAL}],
        }
        and set(listing.calls) == {"dag", "runs", "events", "newest"},
        "--runs of a paused DAG with no run prints active false and an empty list": empty_code == 0
        and none_listed
        == {
            "dag": DAG,
            "active": False,
            "runs": [],
            "pause_events": [],
            "window_start": "2026-12-01T00:00:00Z",
            "audit_id": 0,
            "clock": [{"date": DATE, "local": LOCAL}],
        },
        "--runs lists every row of the closed pause-event list once each, in order, whatever DAG or regex it names, and no other event": audit_code == 0
        and (audit_out or {}).get("pause_events") == expected_events,
        "the pause and resume events are the closed list of Airflow 3.4.1 (the API's patch_dag, patch_dags and bulk_dags, the CLI's dag_pause and "
        "dag_unpause)": tuple(trigger_dag.PAUSE_EVENTS) == PAUSE_EVENT_NAMES,
        **{
            f"--runs lists a {name} row of the DAG": alone[name][0] == 0 and [row["event"] for row in (alone[name][1] or {}).get("pause_events", [])] == [name]
            for name in PAUSE_EVENT_NAMES
        },
        "--runs whose event log cannot be shown complete exits 1 and prints nothing": unlisted_code == 1 and unlisted_out is None and DAG in unlisted_error,
        "--runs without a connection exits 1 and prints nothing": broken_code == 1 and broken_out is None and DAG in broken_error,
        "--runs takes nothing but the DAG and the wait": all(
            (refused := invoke(Ends(), ["--dag", DAG, "--runs", "--wait-seconds", "5", *extra]))[0] == 2 and "takes only" in refused[2]
            for extra in (["--mode", "real"], ["--run-id", RUN], ["--marker", marker], ["--require-active"])
        ),
        "a start without a marker sends no note": unmarked.notes.get(RUN) is None,
        "a run read prints the note": read[0] == 0 and read[1] is not None and read[1].get("note") == marker,
        "a run that Airflow does not hold prints no note": invoke(StandIn(), status())[1]
        == {"dag": DAG, "run_id": RUN, "state": "absent", "tasks": {}, "note": None},
        "a start that requires the DAG active does not unpause a DAG that reads active": "unpause" not in marked.calls and "trigger" in marked.calls,
        "a paused DAG is refused with no unpause and no run": paused_code == 1
        and paused_out is None
        and "unpause" not in paused.calls
        and "trigger" not in paused.calls
        and DAG in paused_error,
        "the refusal gives the command that activates the DAG": f"--dag {DAG} --activate" in paused_error,
        "one paused DAG of the inventory refuses the first DAG and nothing is unpaused": pipeline_code == 1
        and "silver_transform_dag" in pipeline_error
        and "unpause" not in pipeline.calls
        and "trigger" not in pipeline.calls,
        "a request that meets HTTP 409 exits 1 and names the status, once": taken_code == 1
        and "HTTP status 409" in taken_error
        and taken.calls.count("trigger") == 1
        and "unpause" not in taken.calls,
        "a DAG that cannot be read is refused with no unpause": gone_code == 1
        and "unpause" not in gone.calls
        and "trigger" not in gone.calls
        and DAG in gone_error,
        "--active prints false for a paused DAG and changes nothing": off_code == 0
        and off == {"dag": DAG, "active": False}
        and set(reads_paused.calls) == {"dag"},
        "--active prints true for an active DAG": on_code == 0 and on == {"dag": DAG, "active": True} and set(reads_active.calls) == {"dag"},
        "--active of the first DAG reads the whole inventory and prints false when one is paused": part_code == 0
        and part == {"dag": PIPELINE_DAG, "active": False}
        and set(inventory.calls) == {"dag"},
        "--active without a connection exits 1 and prints nothing": lost_code == 1 and lost_out is None and DAG in lost_error,
        "--activate unpauses a paused DAG once and prints active": operator_code == 0
        and operator_out == {"dag": DAG, "active": True}
        and operator.calls.count("unpause") == 1,
        "--activate leaves an active DAG alone": already_code == 0 and "unpause" not in already.calls,
        "--activate that takes no effect exits 1 and names the DAG": stuck_code == 1 and DAG in stuck_error,
        "--activate whose final read is false exits 1 and prints no success": repaused_code == 1 and not (repaused_out or {}).get("active", False),
        "--active and --activate take nothing but the DAG and the wait": all(
            invoke(Ends(), [*base, *extra])[0] == 2
            for base in (["--dag", DAG, "--active", "--wait-seconds", "5"], ["--dag", DAG, "--activate", "--wait-seconds", "5"])
            for extra in (["--mode", "real"], ["--run-id", RUN], ["--marker", marker], ["--require-active"])
        ),
        "a marker and --require-active are refused with --status and --settle": all(
            invoke(Ends(), [*base, *extra])[0] == 2 for base in (status(), settle()) for extra in (["--marker", marker], ["--require-active"])
        ),
        "a marker that is not a plain token is refused before any call": all(
            refused_quietly([*start, "--marker", bad], "marker") for bad in ("has space", "x" * 300, "a;b", "")
        ),
    }


def pipeline_cases() -> dict[str, bool]:
    """The first DAG is started by hand with a ``pipeline_<hex>`` run ID (a new one when absent), a validated ``--start-from`` stage and, for its ingestion
    stage, the run kind and capture root that ``ingestion_dag`` takes. Every refusal comes before the secret is read and before any Airflow call."""
    base = ["--dag", PIPELINE_DAG, "--mode", "real", "--wait-seconds", "5"]

    def started(*extra: str) -> tuple[int, Ends]:
        api = Ends()
        return invoke(api, [*base, *extra])[0], api

    plain_code, plain = started()
    named_code, named = started("--run-id", PIPELINE_RUN, "--start-from", "silver")
    kind_code, kind = started("--run-id", PIPELINE_RUN, "--run-kind", "monthly", "--capture-root", "ingestion_test/ingestion_0a1b2c3d/")
    stages = PIPELINE_STAGES
    each = {stage: started("--run-id", PIPELINE_RUN, "--start-from", stage) for stage in stages}
    made = plain.confs[0]["run_id"] if plain.confs else ""
    return {
        "a start with no run ID makes a pipeline run ID and sends the mode only": plain_code == 0
        and re.fullmatch(r"pipeline_[a-f0-9]{8}", made) is not None
        and plain.confs == [{"run_id": made, "mode": "real"}],
        "a named run and a later start are sent as given": named_code == 0
        and named.confs == [{"run_id": PIPELINE_RUN, "mode": "real", "start_from": "silver"}],
        "a run kind and a capture root reach the conf": kind_code == 0
        and kind.confs == [{"run_id": PIPELINE_RUN, "mode": "real", "run_kind": "monthly", "capture_root": "ingestion_test/ingestion_0a1b2c3d/"}],
        "every stage of the contract is a start the trigger takes": all(code == 0 for code, _ in each.values()) and len(each) == len(stages) == 5,
        "a stage outside the contract is stopped by the parser": all(
            invoke(Ends(), [*base, "--start-from", bad])[0] == 2 for bad in ("metadata", "training", "silver_transform_dag", "")
        ),
        "a run ID of another name is refused before any call": all(
            refused_quietly([*base, "--run-id", bad], "run ID")
            for bad in ("silver_0a1b2c3d", "bronze_0a1b2c3d", "ingestion_0a1b2c3d", "latest", "pipeline_0a1b2c3")
        ),
        "an option of another workflow is refused before any call": refused_quietly([*base, "--silver-snapshot-run", SILVER], "silver snapshot"),
        "a start stage on another workflow is refused before any call": refused_quietly(
            ["--dag", DAG, "--mode", "real", "--run-id", RUN, "--silver-snapshot-run", SILVER, "--wait-seconds", "5", "--start-from", "bronze"], "start"
        ),
        "a refused kind names the preflight's reason": refused_quietly([*base, "--run-kind", "weekly"], "publisher_request_has_wrong_kind"),
        "the status of a pipeline run can be read": invoke(
            StandIn({PIPELINE_RUN: "success"}), ["--dag", PIPELINE_DAG, "--status", "--run-id", PIPELINE_RUN, "--wait-seconds", "5"]
        )[0]
        == 0,
        "status with a start stage is refused": invoke(
            StandIn({PIPELINE_RUN: "queued"}), ["--dag", PIPELINE_DAG, "--status", "--run-id", PIPELINE_RUN, "--wait-seconds", "5", "--start-from", "bronze"]
        )[0]
        == 2,
    }


FAILED_RETRY_TASKS: dict[str, str | None] = {
    "preflight": "failed",
    "job": "upstream_failed",
    "evidence": "upstream_failed",
    "gate": "failed",
    "start_pipeline": "failed",
}


class EndsFailed(Clearable):
    """A stand-in whose runs end in failure at the first poll, with the task states of a retry day whose preflight failed."""

    def __init__(self, runs: dict[str, str] | None = None) -> None:
        super().__init__(runs, FAILED_RETRY_TASKS)

    def run(self, dag_id: str, dag_run_id: str) -> dict[str, Any]:
        record = super().run(dag_id, dag_run_id)
        self.states[dag_run_id] = "failed"
        return record


def retry_cases() -> dict[str, bool]:
    """``ingestion_retry_dag`` is started by hand with ``--original-run`` (an ingestion run ID) and ``--day`` (2 or 3), which its form takes in place of a
    run ID. The retry's own run ID derives from the two, so ``--run-id`` may name only that run; the capture root is the only other option. Every refusal
    comes before the secret is read and before any Airflow call, and the conf carries the form's parameters and no run ID."""
    base = ["--dag", RETRY, "--mode", "real", "--wait-seconds", "5"]

    def started(*extra: str) -> tuple[int, Ends]:
        api = Ends()
        return invoke(api, [*base, *extra])[0], api

    day2_code, day2 = started("--original-run", ORIGINAL, "--day", "2")
    day3_code, day3 = started("--original-run", ORIGINAL_ATTEMPT, "--day", "3")
    root_code, root = started("--original-run", ORIGINAL, "--day", "2", "--capture-root", TEST_ROOT)
    named_code, named = started("--original-run", ORIGINAL, "--day", "2", "--run-id", RETRY_RUN)
    printed = invoke(Ends(), [*base, "--original-run", ORIGINAL, "--day", "2"])[1]
    failing = EndsFailed()
    failed_code, failed_printed, _, _ = invoke(failing, [*base, "--original-run", ORIGINAL, "--day", "2"])
    clearing = EndsFailed({RETRY_RUN: "failed"})
    cleared_code = invoke(clearing, ["--dag", RETRY, "--clear-failed", "--run-id", RETRY_RUN, "--wait-seconds", "5"])[0]
    return {
        "a retry that ends failed exits 1 and prints the failed state and the failed tasks": failed_code == 1
        and failed_printed is not None
        and failed_printed["state"] == "failed"
        and failed_printed["tasks"] == FAILED_RETRY_TASKS,
        "clear-failed runs the failed tasks of a failed retry again": cleared_code == 0
        and clearing.cleared == [(RETRY, RETRY_RUN, ["evidence", "gate", "job", "preflight", "start_pipeline"])],
        "a retry start sends the original run, the day and the mode, and no run ID": day2_code == 0
        and day2.confs == [{"original_run": ORIGINAL, "day": 2, "mode": "real"}],
        "the retry runs under the run ID that its original run and day give": list(day2.states) == [RETRY_RUN]
        and printed is not None
        and printed["run_id"] == RETRY_RUN
        and printed["dag"] == RETRY,
        "a later attempt of the original run puts its suffix before day 3": day3_code == 0
        and day3.confs == [{"original_run": ORIGINAL_ATTEMPT, "day": 3, "mode": "real"}]
        and list(day3.states) == ["ingestion_retry_0a1b2c3d_2_3"],
        "a capture root reaches the conf": root_code == 0 and root.confs == [{"original_run": ORIGINAL, "day": 2, "mode": "real", "capture_root": TEST_ROOT}],
        "a run ID that is the derived run is accepted": named_code == 0 and list(named.states) == [RETRY_RUN],
        "a hand start activates the retry DAG alone": day2.paused == {RETRY: False},
        "a retry without its original run or its day is refused before any call": all(
            refused_quietly([*base, *extra], words)
            for extra, words in ((["--day", "2"], "--original-run"), (["--original-run", ORIGINAL], "--day"), ([], "--original-run"))
        ),
        "an original run that is not an ingestion run ID is refused before any call": all(
            refused_quietly([*base, "--original-run", bad, "--day", "2"], "original run ID")
            for bad in ("latest", "bronze_0a1b2c3d", "pipeline_0a1b2c3d", "ingestion_retry_0a1b2c3d_2", "ingestion_0a1b2c3", "scheduled")
        ),
        "a day outside days 2 and 3 is refused before any call": all(
            refused_quietly([*base, "--original-run", ORIGINAL, "--day", bad], "retry day") for bad in ("0", "1", "4", "31", "-2")
        ),
        "a day that is not a whole number is stopped by the parser": invoke(Ends(), [*base, "--original-run", ORIGINAL, "--day", "2.5"])[0] == 2,
        "a run ID that is not the derived run is refused before any call": all(
            refused_quietly([*base, "--original-run", ORIGINAL, "--day", "2", "--run-id", bad], "derived run")
            for bad in ("ingestion_retry_0a1b2c3d_3", "ingestion_0a1b2c3d", "ingestion_retry_ffffffff_2")
        ),
        "a run kind is refused before any call": refused_quietly([*base, "--original-run", ORIGINAL, "--day", "2", "--run-kind", "retry"], "run kind"),
        "a capture root outside the form is refused before any call": all(
            refused_quietly([*base, "--original-run", ORIGINAL, "--day", "2", "--capture-root", bad], "publisher_request_has_wrong_capture_root")
            for bad in ("raw", "other/", "ingestion_test/latest/")
        ),
        "the status of a retry run can be read": invoke(
            StandIn({RETRY_RUN: "success"}), ["--dag", RETRY, "--status", "--run-id", RETRY_RUN, "--wait-seconds", "5"]
        )[0]
        == 0,
        "status with a day or an original run is refused": all(
            invoke(StandIn({RETRY_RUN: "queued"}), ["--dag", RETRY, "--status", "--run-id", RETRY_RUN, "--wait-seconds", "5", *extra])[0] == 2
            for extra in (["--day", "2"], ["--original-run", ORIGINAL])
        ),
    }


FLAG_VALUES = {
    "--start-from": "bronze",
    "--run-id": RUN,
    "--silver-snapshot-run": SILVER,
    "--gold-snapshot-run": SILVER,
    "--run-kind": "monthly",
    "--capture-root": "raw/",
    "--base-run": BASE,
    "--features-run": FEATURES_RUN,
    "--research-attempt": "2",
    "--drift-attempt": "2",
    "--population": "sensitivity",
    "--hai-types": "HAI_6",
    "--trigger": "drift:anything",
    "--mlflow": "aws",
    "--model": "m2",
    "--hai-type": HAI_TYPE,
    "--model-version": "7",
    "--promotion-mode": "rollback",
    "--deploy-mode": "stable",
    "--research-run": RESEARCH_RUN,
    "--original-run": ORIGINAL,
    "--day": "2",
}
# What each workflow's form takes besides the mode and the wait: the contract, written out here and not read from the command.
ACCEPTED_FLAGS = {
    "bronze_dag": {"--run-id"},
    "pipeline_dag": {"--run-id", "--start-from", "--run-kind", "--capture-root"},
    "ingestion_dag": {"--run-id", "--run-kind", "--capture-root"},
    "ingestion_retry_dag": {"--run-id", "--original-run", "--day", "--capture-root"},
    "silver_transform_dag": {"--run-id"},
    "gold_transform_dag": {"--run-id", "--silver-snapshot-run"},
    "features_base_dag": {"--run-id", "--gold-snapshot-run"},
    "training_dag": {"--run-id", "--base-run", "--features-run", "--population", "--hai-types", "--trigger", "--mlflow", "--model"},
    "research_dag": {"--run-id", "--base-run", "--research-attempt", "--population", "--hai-types", "--mlflow"},
    "model_promotion_dag": {"--run-id", "--hai-type", "--model-version", "--promotion-mode", "--mlflow"},
    "serving_deploy_dag": {"--run-id", "--hai-type", "--deploy-mode", "--research-run"},
    "drift_live_check_dag": {"--run-id", "--model", "--hai-type"},
    "drift_monitoring_dag": {"--run-id", "--model", "--features-run", "--drift-attempt", "--mlflow"},
}
REQUIRED_FLAGS = {
    "ingestion_retry_dag": ("--original-run", "--day"),
    "gold_transform_dag": ("--silver-snapshot-run",),
    "features_base_dag": ("--gold-snapshot-run",),
    "training_dag": ("--model",),
    "research_dag": ("--base-run",),
    "model_promotion_dag": ("--hai-type", "--model-version"),
    "serving_deploy_dag": ("--hai-type", "--deploy-mode"),
    "drift_live_check_dag": ("--model", "--hai-type"),
    "drift_monitoring_dag": ("--model", "--features-run", "--drift-attempt"),
}


def every_workflow_takes_only_its_options() -> dict[str, bool]:
    """An option that a workflow's form does not take is refused when it is given, whatever its value and even when it equals the default, before the secret
    is read and before any Airflow call. The table of accepted options is the contract of the forms, and each workflow is tried with each option outside it."""
    results = {}
    for dag, accepted in ACCEPTED_FLAGS.items():
        needed = REQUIRED_FLAGS.get(dag, ())
        base = ["--dag", dag, "--mode", "real", *[part for flag in needed for part in (flag, FLAG_VALUES[flag])], "--wait-seconds", "5"]
        outside = sorted(set(FLAG_VALUES) - accepted - set(needed))
        refused = []
        for flag in outside:
            api = Ends()
            code, printed, _, _ = invoke(api, [*base, flag, FLAG_VALUES[flag]])
            refused.append(code == 1 and printed is None and not api.calls and api.token_reads == 0)
        results[f"{dag} refuses each of its {len(outside)} unsupported options before any call"] = bool(outside) and all(refused)
    return results


def printed_start_cases() -> dict[str, bool]:
    """Each start that ``create_project_secrets`` prints runs as it is copied, with the part of an ingestion run ID that it asks for, and creates the bronze run
    of that ingestion run. The example beside it follows the same rule."""
    printed = [step for step in create_project_secrets.LATER if " -m scripts.orchestration.trigger_dag " in step.command]
    checks = {"the list of the project secrets prints the start of the bronze DAG": len(printed) == 1}
    for step in printed:
        for ingestion in ("ingestion_0123abcd", "ingestion_0123abcd_2"):
            bronze = ingestion_schedule.bronze_run_for(ingestion)
            api = Ends()
            command = step.command.replace("<ingestion run ID without ingestion_>", ingestion.removeprefix("ingestion_"))
            code, _, error, _ = invoke(api, shlex.split(command)[3:])
            started = code == 0 and list(api.states) == [bronze]
            checks[f"it starts {bronze} for {ingestion}: {step.command}{'' if started else f' -> exit {code}: {error.strip()}'}"] = started
        examples = re.findall(r"(ingestion_\S+) gives (bronze_[0-9a-z_]+)", step.when)
        checks["its example is the rule of the ingestion schedule"] = len(examples) == 1 and ingestion_schedule.bronze_run_for(examples[0][0]) == examples[0][1]
    return checks


MALFORMED_DAG = {  # an HTTP 200 answer of the DAG read that is no DAG record
    "truncated JSON": b"{",
    "a JSON array": b"[]",
    "a JSON string": b'"synthetic"',
    "a JSON number": b"7",
    "JSON true": b"true",
    "bytes that are not UTF-8": b"\xff\xfe",
    "arrays nested deeper than the decoder reads": b"[" * 200_000,
}


def headers_of(*dates: str) -> email.message.Message:
    """The headers of one HTTP reply: one Date header for each of ``dates``."""
    headers = email.message.Message()
    for date in dates:
        headers["Date"] = date
    return headers


class AnsweredDag(Ends):
    """An active DAG whose record read answers HTTP 200 with ``raw`` through the real API client, with one pause row in the audit log."""

    def __init__(self, raw: bytes) -> None:
        super().__init__()
        self.raw = raw
        self.event_log = [{"event_log_id": 1, "when": "2026-12-09T10:00:01Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": true}'}]

    def dag(self, dag_id: str) -> dict[str, Any] | None:
        self.call("dag")
        connection = SimpleNamespace(
            connect=lambda: None,
            request=lambda *_a, **_k: None,
            close=lambda: None,
            sock=None,
            getresponse=lambda: SimpleNamespace(status=200, read=lambda: self.raw, headers=headers_of(DATE)),
        )
        with mock.patch.object(airflow_api.http.client, "HTTPConnection", return_value=connection):
            found: dict[str, Any] | None = airflow_api.AirflowApi(8080, "synthetic").dag(dag_id)
        return found


def malformed_dag_cases() -> dict[str, bool]:
    """Reads are independent: a DAG read that Airflow answers with HTTP 200 and a body that is no DAG record (not JSON, not UTF-8, nested past the decoder
    or JSON that is no object) is one gap, the pause state null and named in unread, and the runs and every audit log filter are still read and printed."""
    checks: dict[str, bool] = {}
    pause = [{"id": 1, "when": "2026-12-09T10:00:01Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": true}'}]
    for how, raw in MALFORMED_DAG.items():
        api = AnsweredDag(raw)
        try:
            code, printed, _, _ = invoke(api, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
        except (ValueError, RecursionError, AttributeError):  # a decoder or shape error that escapes the producer fails the case, never the group
            code, printed = 1, None
        checks[f"--runs whose DAG read answers {how}: exit 0, active null and named in unread, the runs and every audit filter read"] = (
            code == 0
            and printed is not None
            and printed.get("active", False) is None
            and printed.get("unread") == ["the pause state of the DAG was not read"]
            and printed.get("runs") == []
            and printed.get("pause_events") == pause
            and api.calls.count("events") == len(PAUSE_EVENT_NAMES)
            and "runs" in api.calls
        )
    control = AnsweredDag(json.dumps({"dag_id": DAG, "is_paused": False}).encode())
    code, printed, _, _ = invoke(control, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
    checks["--runs whose DAG read answers the DAG's record through the real client (control): active true, nothing unread"] = (
        code == 0 and printed is not None and printed.get("active") is True and "unread" not in printed and printed.get("pause_events") == pause
    )
    return checks


def page_limit_cases() -> dict[str, bool]:
    """No Airflow page holds more rows than its request's limit: a run listing, an audit log or a task instance page of one row more than its limit is
    refused, and a page of the limit's rows is read."""
    checks: dict[str, bool] = {}
    reads: dict[str, tuple[str, int, Callable[[airflow_api.AirflowApi], object]]] = {
        "run listing": ("dag_runs", airflow_api.PAGE_SIZE, lambda api: api.runs(DAG)),
        "audit log": ("event_logs", airflow_api.PAGE_SIZE, lambda api: api.events("patch_dag")),
        "task instance": ("task_instances", airflow_api.TASK_LIMIT, lambda api: api.task_states(DAG, RUN)),
    }
    for name, (key, limit, read) in reads.items():
        for count in (limit, limit + 1):
            rows = [
                {
                    "event_log_id": number,
                    "dag_id": DAG,
                    "dag_run_id": RUN if name == "task instance" else f"run_{number}",
                    "task_id": f"task_{number}",
                    "map_index": -1,
                    "state": "success",
                }
                for number in range(count)
            ]
            with mock.patch.object(airflow_api.AirflowApi, "request", return_value={key: rows, "total_entries": count}):
                try:
                    read(airflow_api.AirflowApi(8080, "synthetic"))
                    refused = False
                except AirflowApiError:
                    refused = True
            label = "of one row more than its limit is refused" if count > limit else "of its limit's rows is read (control)"
            checks[f"a page of the {name} {label}"] = refused == (count > limit)
    return checks


def instances_of(rows: list[dict[str, Any]], dag: str = DAG, run: str = RUN) -> list[dict[str, Any]]:
    """Task instance rows as Airflow answers them: each names its DAG, its run and its map index (-1 unless the row gives one)."""
    return [{"dag_id": dag, "dag_run_id": run, "map_index": -1, **row} for row in rows]


def row_identity_cases() -> dict[str, bool]:
    """No task instance is read twice: an answer that names one task ID in two rows is refused, whether the rows agree or not, and an answer of distinct
    task IDs is read."""
    checks: dict[str, bool] = {}
    for label, rows in (
        ("distinct task IDs is read (control)", [{"task_id": "one", "state": "failed"}, {"task_id": "two", "state": "success"}]),
        ("one task ID in two rows of contradictory states is refused", [{"task_id": "one", "state": "failed"}, {"task_id": "one", "state": "success"}]),
        ("one task ID in two equal rows is refused", [{"task_id": "one", "state": "success"}, {"task_id": "one", "state": "success"}]),
    ):
        with mock.patch.object(airflow_api.AirflowApi, "request", return_value={"task_instances": instances_of(rows), "total_entries": len(rows)}):
            try:
                airflow_api.AirflowApi(8080, "synthetic").task_states(DAG, RUN)
                refused = False
            except AirflowApiError:
                refused = True
        checks[f"a task instance answer of {label}"] = refused == ("refused" in label)
    return checks


SINCE = "2026-12-09T10:00:00Z"


def window_query(path: str) -> dict[str, str]:
    return dict(part.split("=", 1) for part in path.partition("?")[2].split("&"))


def window_cases() -> dict[str, bool]:
    """``--runs --since --after-id`` reads the runs changed in the window and the audit rows above the row ID only: the run listing asks Airflow for
    ``updated_at_gte``, and each audit filter asks for its newest page by ID (``order_by=-event_log_id``, no time filter), so rows before the plan's last row
    never fill the one page; an audit row above the ID counts whatever its time and one at or below it never does; the two options are taken together, only
    with ``--runs`` and in their one form."""
    asked: list[str] = []

    def answer(_method: str, path: str, *_: Any, **__: Any) -> dict[str, Any]:
        asked.append(path)
        query = window_query(path)
        old = [{"dag_id": DAG, "dag_run_id": f"old_{number}", "state": "success", "changed": "2026-12-01T00:00:00Z"} for number in range(150)]
        rows = [*old, {"dag_id": DAG, "dag_run_id": RUN, "state": "running", "changed": "2026-12-09T10:05:00Z"}]
        if "updated_at_gte" in query:
            rows = [row for row in rows if row["changed"] >= query["updated_at_gte"]]
        if path.startswith("/eventLogs"):
            return {"event_logs": [], "total_entries": 0}
        return {"dag_runs": rows[: int(query["limit"])], "total_entries": len(rows)}

    api = airflow_api.AirflowApi(8080, "synthetic")
    with mock.patch.object(airflow_api.AirflowApi, "request", side_effect=answer):
        try:
            read: list[Any] | None = api.runs(DAG, since=SINCE)
            api.events("patch_dag", after_id=5)
        except (AirflowApiError, TypeError):
            read = None
    runs_query = window_query(asked[0]) if asked else {}
    audit_query = window_query(asked[1]) if len(asked) > 1 else {}

    def audit(rows: list[dict[str, Any]], after: int = 2) -> tuple[int, dict[str, Any] | None, str, float]:
        late = StandIn()
        late.paused[DAG] = False
        late.event_log = rows
        return invoke(late, ["--dag", DAG, "--runs", "--since", SINCE, "--after-id", str(after), "--wait-seconds", "5"])

    def row(number: int, when: str) -> dict[str, Any]:
        return {"event_log_id": number, "when": when, "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": false}'}

    inside = row(3, "2000-01-01T00:00:00Z")  # above the ID, stamped long before the window: a row of the test all the same
    below = [row(1, "2026-12-09T10:00:05Z"), row(2, "2026-12-09T10:00:06Z")]  # at or below the ID, stamped inside the window: no row of the test
    mixed = audit([*below, inside])
    printed = [{"id": 3, "when": inside["when"], "event": "patch_dag", "dag_id": DAG, "extra": inside["extra"]}]
    only_below = audit(below)

    def refused(arguments: list[str]) -> bool:
        return invoke(StandIn({RUN: "queued"}), arguments)[0] == 2

    return {
        "the run listing asks Airflow for the runs changed at or after --since (updated_at_gte) on its one page": runs_query.get("updated_at_gte") == SINCE
        and runs_query.get("limit") == str(airflow_api.PAGE_SIZE),
        "each audit filter asks Airflow for its newest page by row ID, with no time filter": audit_query.get("order_by") == "-event_log_id"
        and audit_query.get("event_pattern") == "patch_dag"
        and "after" not in audit_query
        and "before" not in audit_query
        and audit_query.get("limit") == str(airflow_api.PAGE_SIZE),
        "a DAG whose runs before the window fill more than a page is read whole within the window": read is not None
        and [item.get("dag_run_id") for item in read] == [RUN],
        "--runs --since --after-id keeps an audit row above the ID stamped in the year 2000 and leaves out the rows at or below it, with nothing unread": mixed[
            0
        ]
        == 0
        and (mixed[1] or {}).get("pause_events") == printed
        and "unread" not in (mixed[1] or {}),
        "--runs --since --after-id with only rows at or below the ID prints no pause event and nothing unread": only_below[0] == 0
        and (only_below[1] or {}).get("pause_events") == []
        and "unread" not in (only_below[1] or {}),
        "--runs --since --after-id prints the ID it read after": (mixed[1] or {}).get("audit_id") == 2,
        "--since without --after-id is refused": refused(["--dag", DAG, "--runs", "--since", SINCE, "--wait-seconds", "5"]),
        "--after-id without --since is refused": refused(["--dag", DAG, "--runs", "--after-id", "2", "--wait-seconds", "5"]),
        "--since without --runs is refused": refused([*status("--since", SINCE, "--after-id", "2")]),
        "--after-id without --runs is refused": refused([*status("--after-id", "2")]),
        "--since in another form than YYYY-MM-DDTHH:MM:SSZ is refused": refused(
            ["--dag", DAG, "--runs", "--since", "2026-12-09 10:00", "--after-id", "2", "--wait-seconds", "5"]
        ),
        "--after-id below 0 or not a whole number is refused": refused(["--dag", DAG, "--runs", "--since", SINCE, "--after-id", "-1", "--wait-seconds", "5"])
        and refused(["--dag", DAG, "--runs", "--since", SINCE, "--after-id", "1.5", "--wait-seconds", "5"]),
        "--runs names no reason about a window of audit rows among the closed reasons": not any(
            "outside its window" in why for why in trigger_dag.unread_reasons()
        ),
    }


ENVELOPE_KEYS = {"runs": "dag_runs", "events": "event_logs", "task_states": "task_instances"}


def read_through(call: str, page: dict[str, Any]) -> tuple[str, int]:
    """What the real one-page reader of ``call`` does with a reply of ``page`` (``refused`` as ``PartialListing`` or ``AirflowApiError``, ``crashed`` on any
    other error, else ``read``), and how many requests it sent."""
    sent = 0

    def answer(*_: Any, **__: Any) -> dict[str, Any]:
        nonlocal sent
        sent += 1
        return json.loads(json.dumps(page))

    api = airflow_api.AirflowApi(8080, "synthetic")
    reads: dict[str, Callable[[], object]] = {
        "runs": lambda: api.runs(DAG),
        "events": lambda: api.events("patch_dag"),
        "task_states": lambda: api.task_states(DAG, RUN),
    }
    with mock.patch.object(airflow_api.AirflowApi, "request", side_effect=answer):
        try:
            reads[call]()
            return "read", sent
        except AirflowApiError:
            return "refused", sent
        except (TypeError, KeyError, AttributeError, ValueError):  # the reader's own error is the refusal: any other error is a crash
            return "crashed", sent


def continuation_cases() -> dict[str, bool]:
    """A reply that names another page, by any signal, leaves its listing unproven and sends no second request: an Airflow ``next_cursor``, a
    ``previous_cursor`` or a ``total_entries_limit`` (the cursor mode's members), a total that is not the row count (past it, or no whole number), and any
    member of the reply that its model does not hold (a next link). The offset mode's reply, its cursor members null, is read."""
    checks: dict[str, bool] = {}
    for call, key in ENVELOPE_KEYS.items():
        row = {"dag_id": DAG, "dag_run_id": RUN, "event_log_id": 1, "task_id": "one", "map_index": -1, "state": "success"}
        base = {key: [row], "total_entries": 1}
        offset = {"total_entries_limit": None, "next_cursor": None, "previous_cursor": None}
        signals: dict[str, tuple[dict[str, Any], bool]] = {
            "the offset members all null (control)": (base | offset, False),
            "no member beside the rows and the total (control)": (base, False),
            "a next_cursor, the total as many as the rows": (base | {"next_cursor": "synthetic"}, True),
            "a next_cursor and a capped total (total_entries_limit)": (base | {"next_cursor": "synthetic", "total_entries_limit": 1}, True),
            "a total_entries_limit alone": (base | {"total_entries_limit": 1}, True),
            "a previous_cursor": (base | {"previous_cursor": "synthetic"}, True),
            "a next link": (base | {"next": "/api/v2/next"}, True),
            "a nextToken": (base | {"nextToken": "synthetic"}, True),
            "a total past the rows": (base | {"total_entries": 2}, True),
            "a total of true": (base | {"total_entries": True}, True),
            "a total of 1.0": (base | {"total_entries": 1.0}, True),
            "no total": ({key: [row]}, True),
        }
        for label, (page, refused) in signals.items():
            word, sent = read_through(call, page)
            checks[f"the {call} reader on a reply with {label}: " + ("refused" if refused else "read") + ", one request"] = (
                word == "refused"
            ) == refused and sent == 1
    return checks


def server_time_cases() -> dict[str, bool]:
    """The window's start is the Date header of the first reply the client receives, less one second (a whole-second clock), and nothing else: not the
    local clock and not a later reply. A first reply with no Date header, a Date that is not an HTTP date in GMT, or two Date headers gives none."""
    checks: dict[str, bool] = {}

    def window_after(*replies: tuple[int, email.message.Message]) -> str | None:
        queue = list(replies)

        def getresponse() -> Any:
            status, headers = queue.pop(0)
            return SimpleNamespace(status=status, read=lambda: b"{}", headers=headers)

        connection = SimpleNamespace(connect=lambda: None, request=lambda *_a, **_k: None, close=lambda: None, sock=None, getresponse=getresponse)
        api = airflow_api.AirflowApi(8080, "synthetic")
        with mock.patch.object(airflow_api.http.client, "HTTPConnection", return_value=connection):
            for _ in replies:
                with contextlib.suppress(AirflowApiError):
                    api.request("GET", "/dags/x", expect=(200, 500))
        window: str | None = api.window_start()
        return window

    bad = {
        "no Date header": [],
        "a Date that is no date": ["yesterday"],
        "a Date in another zone": ["Wed, 09 Dec 2026 11:00:00 +0100"],
        "a Date with no zone": ["Wed, 09 Dec 2026 10:00:00"],
        "an obsolete RFC 850 Date": ["Wednesday, 09-Dec-26 10:00:00 GMT"],
        "a Date that is no real day": ["Wed, 31 Feb 2026 10:00:00 GMT"],
        "a weekday that conflicts with its date": ["Mon, 09 Dec 2026 10:00:00 GMT"],
        "year 0001 (read as 2001 by a two-digit-year parser)": ["Mon, 01 Jan 0001 00:00:00 GMT"],
        "a year before 1970": ["Wed, 31 Dec 1969 23:59:59 GMT"],
        "a leap second": ["Wed, 09 Dec 2026 10:00:60 GMT"],
        "a lower-case weekday": ["wed, 09 Dec 2026 10:00:00 GMT"],
        "a trailing space": [DATE + " "],
        "a trailing line break": [DATE + "\n"],
        "Arabic-Indic digits": ["Wed, 09 Dec 2026 \u0661\u0660:00:00 GMT"],
        "two Date headers": [DATE, DATE],
    }
    checks["the first reply's Date, less one second, is the window's start"] = window_after((200, headers_of(DATE))) == "2026-12-09T09:59:59Z"
    checks["a later reply's Date is not used"] = (
        window_after((200, headers_of(DATE)), (200, headers_of("Wed, 09 Dec 2026 10:09:00 GMT"))) == "2026-12-09T09:59:59Z"
    )
    checks["a first reply that answers an error status still gives its Date"] = window_after((500, headers_of(DATE))) == "2026-12-09T09:59:59Z"
    checks["a first reply with no usable Date gives none, though a later reply has one"] = window_after((200, headers_of()), (200, headers_of(DATE))) is None
    checks["no reply gives none"] = airflow_api.AirflowApi(8080, "synthetic").window_start() is None
    for label, dates in bad.items():
        checks[f"a first reply with {label} gives none"] = window_after((200, headers_of(*dates))) is None
    checks["a leap day of a leap year is read"] = window_after((200, headers_of("Tue, 29 Feb 2028 00:00:00 GMT"))) == "2028-02-28T23:59:59Z"
    return checks


def clock_reading_cases() -> dict[str, bool]:
    """Every reply the client receives is noted with its Date header's text (None when it holds none or more than one) and this machine's wall clock when
    its headers came: the client trusts neither clock. ``--runs`` prints the notes as ``clock``."""
    checks: dict[str, bool] = {}

    def read_after(*replies: tuple[int, email.message.Message], times: list[float]) -> list[dict[str, Any]]:
        queue = list(replies)

        def getresponse() -> Any:
            status, headers = queue.pop(0)
            return SimpleNamespace(status=status, read=lambda: b"{}", headers=headers)

        connection = SimpleNamespace(connect=lambda: None, request=lambda *_a, **_k: None, close=lambda: None, sock=None, getresponse=getresponse)
        api = airflow_api.AirflowApi(8080, "synthetic")
        with (
            mock.patch.object(airflow_api.http.client, "HTTPConnection", return_value=connection),
            mock.patch.object(airflow_api, "sign_token", return_value="synthetic"),
            mock.patch.object(airflow_api.time, "time", side_effect=times),
        ):
            for _ in replies:
                with contextlib.suppress(AirflowApiError):
                    api.request("GET", "/dags/x", expect=(200, 500))
        return api.clock_readings()

    later = "Wed, 09 Dec 2026 10:00:07 GMT"
    checks["each reply is noted in order with its Date header and the wall clock of its arrival"] = read_after(
        (200, headers_of(DATE)), (200, headers_of(later)), times=[10.25, 20.5]
    ) == [{"date": DATE, "local": 10.25}, {"date": later, "local": 20.5}]
    checks["a reply that answers an error status is noted"] = read_after((500, headers_of(DATE)), times=[3.0]) == [{"date": DATE, "local": 3.0}]
    checks["a reply with no Date header, or with two, is noted with no date"] = read_after(
        (200, headers_of()), (200, headers_of(DATE, DATE)), times=[1.0, 2.0]
    ) == [{"date": None, "local": 1.0}, {"date": None, "local": 2.0}]
    checks["a reply with a Date that is no HTTP date is noted as the header's text (its reader refuses it)"] = read_after(
        (200, headers_of("yesterday")), times=[1.0]
    ) == [{"date": "yesterday", "local": 1.0}]
    checks["no reply gives no note"] = airflow_api.AirflowApi(8080, "synthetic").clock_readings() == []
    api = StandIn()
    api.paused[DAG] = False
    code, printed, _, _ = invoke(api, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
    checks["--runs prints the clock notes of its replies"] = code == 0 and (printed or {}).get("clock") == [{"date": DATE, "local": LOCAL}]
    return checks


def task_state_cases() -> dict[str, bool]:
    """A task instance row names its state: the member is required, and is null or one of Airflow's states (a state of another type is refused by the
    client's own error). ``--clear-failed`` reads the same rows, so an omitted state refuses the clear: nothing is unpaused or cleared."""
    checks: dict[str, bool] = {}
    for label, rows, refused in (
        ("a state of null (control)", [{"task_id": "one", "state": None}], False),
        ("a state of failed (control)", [{"task_id": "one", "state": "failed"}], False),
        ("no state member", [{"task_id": "one"}], True),
        ("a state of an object", [{"task_id": "one", "state": {}}], True),
        ("a state of a number", [{"task_id": "one", "state": 1}], True),
        ("a state of a list", [{"task_id": "one", "state": []}], True),
    ):
        word, _ = read_through("task_states", {"task_instances": instances_of(rows), "total_entries": len(rows)})
        checks[f"a task instance row with {label}: " + ("refused with the client's error" if refused else "read")] = (word == "refused") == refused
    one = {"task_id": "one", "state": "success"}
    for label, answer in (
        ("no row", []),
        ("a row of another DAG", instances_of([one, {**one, "task_id": "two", "dag_id": DRIFT}])),
        ("a row of another run", instances_of([one, {**one, "task_id": "two", "dag_run_id": DRIFT_RUN}])),
        ("a row that names no DAG", [{"dag_run_id": RUN, "map_index": -1, **one}]),
        ("a row that names no run", [{"dag_id": DAG, "map_index": -1, **one}]),
        ("a row that gives no map index", [{"dag_id": DAG, "dag_run_id": RUN, **one}]),
        ("a map index of text", instances_of([{**one, "map_index": "0"}])),
        ("a map index of true", instances_of([{**one, "map_index": True}])),
        ("a map index below -1", instances_of([{**one, "map_index": -2}])),
        ("a mapped instance twice", instances_of([{**one, "map_index": 1}, {**one, "map_index": 1, "state": "failed"}])),
    ):
        word, _ = read_through("task_states", {"task_instances": answer, "total_entries": len(answer)})
        checks[f"a task instance answer with {label}: refused with the client's error"] = word == "refused"
    every = [{"task_id": f"task_{number}", "state": state} for number, state in enumerate(sorted(State.finished | State.unfinished, key=str))]
    word, _ = read_through("task_states", {"task_instances": instances_of(every), "total_entries": len(every)})
    checks["a task instance answer with every state that Airflow has is read"] = word == "read"
    for label, second in (("an omitted state", None), ("a state of an object", {})):
        pair: list[dict[str, Any]] = [{"task_id": "one", "state": "failed"}, {"task_id": "two"}]
        if second is not None:
            pair[1]["state"] = second
        api = Clearable({DRIFT_RUN: "failed"})
        vars(api)["task_states"] = airflow_api.AirflowApi(8080, "synthetic").task_states
        page = {"task_instances": instances_of(pair, DRIFT, DRIFT_RUN), "total_entries": len(pair)}
        with mock.patch.object(airflow_api.AirflowApi, "request", return_value=page):
            code, printed, error, _ = invoke(api, clear())
        checks[f"--clear-failed on a run whose second task has {label}: refused, nothing unpaused and nothing cleared"] = (
            code == 1 and printed is None and bool(error) and not api.cleared and "unpause" not in api.calls
        )
    return checks


def mapped_task_cases() -> dict[str, bool]:
    """A run whose task is mapped (the trigger of a drift run) is read whole, each instance as ``task[index]``. ``--clear-failed`` names the task once, which
    clears every instance of it, whatever instances failed."""
    rows: list[dict[str, Any]] = [{"task_id": "decide", "state": "success"}]
    rows += [{"task_id": "trigger_training", "map_index": index, "state": "failed" if index in (1, 3) else "success"} for index in range(4)]
    rows += [{"task_id": "await_training", "state": "upstream_failed"}]
    page = {"task_instances": instances_of(rows, DRIFT, DRIFT_RUN), "total_entries": len(rows)}
    wanted = {f"{row['task_id']}[{row['map_index']}]" if "map_index" in row else row["task_id"]: row["state"] for row in rows}
    checks: dict[str, bool] = {}
    api = Clearable({DRIFT_RUN: "failed"})
    vars(api)["task_states"] = airflow_api.AirflowApi(8080, "synthetic").task_states
    with mock.patch.object(airflow_api.AirflowApi, "request", return_value=page):
        code, printed, _, _ = invoke(api, ["--dag", DRIFT, "--run-id", DRIFT_RUN, "--status", "--wait-seconds", "5"])
        checks["--status prints each instance of a mapped task by its index"] = code == 0 and (printed or {}).get("tasks") == wanted
        code, printed, _, _ = invoke(api, clear())
    names = ["await_training", "trigger_training"]
    checks["--clear-failed clears a mapped task with two failed instances by its task ID, once"] = (
        code == 0 and api.cleared == [(DRIFT, DRIFT_RUN, names)] and (printed or {}).get("cleared") == names
    )
    return checks


def plan_window_cases() -> dict[str, bool]:
    """``--runs`` with no ``--since`` (the baseline's read) reads the audit log's newest row ID first of all and asks each audit filter for the rows above it,
    asks the run listing for no window (every run, to refuse a named run that exists), and prints the window and the ID. With no usable server time the
    window prints null (the baseline's reader refuses) and the audit log is still read by ID. Audit rows from before the plan's last row never fill a
    filter's one page."""
    checks: dict[str, bool] = {}
    window = "2026-12-01T00:00:00Z"
    api = StandIn()
    api.paused[DAG] = False
    api.last_id = 41
    code, printed, _, _ = invoke(api, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
    audit = [(read, since) for read, since in api.asked if read.startswith("events")]
    checks["--runs with no --since reads the newest audit row ID before any other read"] = code == 0 and api.calls[:1] == ["newest"]
    checks["--runs with no --since asks each audit filter for the rows above that ID, and the runs for no window"] = (
        code == 0
        and ("runs", None) in api.asked
        and sorted(read for read, _ in audit) == sorted(f"events {name}" for name in PAUSE_EVENT_NAMES)
        and all(since == 41 for _, since in audit)
    )
    checks["--runs with no --since prints that window and that ID"] = (
        printed is not None and printed.get("window_start") == window and printed.get("audit_id") == 41
    )
    api = StandIn()
    api.paused[DAG] = False
    api.last_id = 41
    code, printed, _, _ = invoke(api, ["--dag", DAG, "--runs", "--since", SINCE, "--after-id", "7", "--wait-seconds", "5"])
    checks["--runs --since --after-id reads no newest ID, asks the runs for --since and every audit filter for --after-id, and prints both"] = (
        code == 0
        and "newest" not in api.calls
        and printed is not None
        and printed.get("window_start") == SINCE
        and printed.get("audit_id") == 7
        and all(since == (SINCE if read == "runs" else 7) for read, since in api.asked)
    )
    api = StandIn()
    api.paused[DAG] = False
    api.window = None
    code, printed, _, _ = invoke(api, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
    checks["--runs with no usable server time prints a null window and still reads the audit log by ID"] = (
        code == 0
        and printed is not None
        and "window_start" in printed
        and printed["window_start"] is None
        and printed.get("audit_id") == 0
        and all(since == 0 for read, since in api.asked if read.startswith("events"))
    )
    api = StandIn()
    api.paused[DAG] = False
    api.down_after = 0
    code, printed, error, _ = invoke(api, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
    checks["--runs whose newest audit row ID cannot be read exits 1 and prints no listing"] = code == 1 and printed is None and bool(error)

    history: list[dict[str, Any]] = [
        {"event_log_id": 200 + number, "when": "2000-01-01T00:00:00Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": false}'}
        for number in range(101)
    ]
    recent: dict[str, Any] = {"event_log_id": 400, "when": "2000-01-01T00:00:01Z", "event": "patch_dag", "dag_id": DAG, "extra": '{"is_paused": true}'}

    def answer(_method: str, path: str, *_: Any, **__: Any) -> dict[str, Any]:
        query = window_query(path)
        if not path.startswith("/eventLogs"):
            return {"dag_runs": [], "total_entries": 0}
        rows = sorted([*history, recent], key=lambda row: -int(row["event_log_id"]))
        if "event_pattern" not in query:  # the newest row of the whole log
            return {"event_logs": rows[: int(query["limit"])], "total_entries": len(rows)}
        match = query["event_pattern"] == "patch_dag"
        return {"event_logs": rows[: int(query["limit"])] if match else [], "total_entries": len(rows) if match else 0}

    for label, arguments, whole, want in (
        ("after the ID 300 (the page reaches it)", ["--since", SINCE, "--after-id", "300"], True, [400]),
        ("after the ID 100 (the page ends above it)", ["--since", SINCE, "--after-id", "100"], False, [400]),
        ("with no ID (the newest row is read first: 400)", [], True, []),
    ):
        real = airflow_api.AirflowApi(8080, "synthetic")
        vars(real)["dag"] = lambda dag_id: {"dag_id": dag_id, "is_paused": False}
        with (
            mock.patch.object(airflow_api.AirflowApi, "request", side_effect=answer),
            mock.patch.object(airflow_api.AirflowApi, "window_start", return_value=window),
            mock.patch.object(trigger_dag, "AirflowApi", lambda port, secret, deadline=None, real=real: real),
            mock.patch.object(trigger_dag, "read_token_secret", lambda deadline: "SYNTHETIC-secret"),
            contextlib.redirect_stdout(io.StringIO()) as out,
        ):
            code = trigger_dag.main(["--dag", DAG, "--runs", *arguments, "--wait-seconds", "5"])
        found = json.loads(out.getvalue())
        read_whole = found.get("unread", []) == [] and [row["id"] for row in found["pause_events"]] == want
        checks[f"101 audit rows from 2000 and a newer one, read through the real client {label}: " + ("read whole" if whole else "not whole")] = code == 0 and (
            read_whole == whole
        )
    return checks


def audit_reach_cases() -> dict[str, bool]:
    """The audit log's one page is placed by row ID. A page whose total is above its rows shows every row above ``after_id`` only when every row has an ID,
    the IDs fall strictly from the newest and the oldest row is at or below ``after_id``; any other page is refused with its rows (``PartialListing``) and no
    second request is sent. A page that holds its whole total is read in any order. The newest row's ID is one row's, or 0 for an empty log."""
    checks: dict[str, bool] = {}

    def page(ids: list[Any], total: int, **members: Any) -> dict[str, Any]:
        rows = [
            {"event_log_id": number, "event": "patch_dag", "when": "2000-01-01T00:00:00Z"} if number is not None else {"event": "patch_dag"} for number in ids
        ]
        return {"event_logs": rows, "total_entries": total, **members}

    def read(reply: dict[str, Any], after: Any) -> tuple[str, int, list[Any]]:
        sent: list[str] = []

        def answer(_method: str, path: str, *_: Any, **__: Any) -> dict[str, Any]:
            sent.append(path)
            return json.loads(json.dumps(reply))

        api = airflow_api.AirflowApi(8080, "synthetic")
        with mock.patch.object(airflow_api.AirflowApi, "request", side_effect=answer):
            try:
                rows = api.events("patch_dag", after_id=after)
                return "read", len(sent), rows
            except airflow_api.PartialListing as error:
                return "partial", len(sent), error.rows
            except AirflowApiError:
                return "refused", len(sent), []

    descending = list(range(120, 20, -1))
    for label, reply, after, word in (
        ("a page of 100 of 150 rows whose oldest row is at the ID", page(descending, 150), 21, "read"),
        ("a page of 100 of 150 rows whose oldest row is below the ID", page(descending, 150), 40, "read"),
        ("a page of 100 of 150 rows whose oldest row is one above the ID", page(descending, 150), 20, "partial"),
        ("a page of 100 of 150 rows with ID 0 (every row)", page(descending, 150), 0, "partial"),
        ("a page of its whole total of 100 rows above the ID", page(descending, 100), 0, "read"),
        ("a whole page in no order", page([5, 9, 7], 3), 0, "read"),
        ("a page of 3 of 4 rows out of order, the oldest the ID", page([9, 5, 7], 4), 5, "partial"),
        ("a page of 3 of 4 rows with a repeated ID, the oldest the ID", page([9, 7, 7], 4), 7, "partial"),
        ("a page of 3 of 4 rows whose middle row names no ID, the oldest the ID", page([9, None, 5], 4), 5, "partial"),
        ("a page of 3 of 4 rows whose ID is true", page([9, 7, True], 4), 1, "partial"),
        ("a page of 3 of 4 rows whose ID is 8.0", page([9, 8.0, 7], 4), 1, "partial"),
        ("a page of 3 of 4 rows whose IDs fall (control)", page([9, 7, 5], 4), 5, "read"),
        ("a page of 3 of 2 rows (a total below its rows)", page([9, 7, 5], 2), 5, "partial"),
        ("a page of 0 of 4 rows", page([], 4), 5, "partial"),
        ("a page of 0 rows of a total of 0 (an empty filter)", page([], 0), 5, "read"),
        ("a page that names a cursor beside a page that reaches the ID", page([9, 7, 5], 4, next_cursor="x"), 5, "partial"),
        ("a page that names a next link beside a page that reaches the ID", page([9, 7, 5], 4, next="/api/v2/next"), 5, "partial"),
        ("a page that names a capped total beside a page that reaches the ID", page([9, 7, 5], 4, total_entries_limit=3), 5, "partial"),
    ):
        got, sent, rows = read(reply, after)
        checks[f"{label}: {word}, one request"] = got == word and sent == 1 and (word == "read" or rows == reply["event_logs"] or word == "refused")
    bad_ids: list[tuple[str, Any]] = [("a negative ID", -1), ("a bool for an ID", True), ("a text for an ID", "5"), ("a float for an ID", 5.0)]
    for label, bad in bad_ids:
        got, sent, _ = read(page([9, 7, 5], 3), bad)
        checks[f"the audit read after {label} is refused, no request sent"] = got == "refused" and sent == 0

    def newest(reply: Any) -> tuple[str, int | None]:
        api = airflow_api.AirflowApi(8080, "synthetic")
        with mock.patch.object(airflow_api.AirflowApi, "request", side_effect=lambda *_a, **_k: json.loads(json.dumps(reply))):
            try:
                return "read", api.newest_event_id()
            except AirflowApiError:
                return "refused", None

    newest_cases: list[tuple[str, Any, int | None]] = [
        ("one row of ID 40 among 40", page([40], 40), 40),
        ("one row of ID 1 of a log of 1", page([1], 1), 1),
        ("no row of an empty log", page([], 0), 0),
        ("no row of a log that counts 3", page([], 3), None),
        ("two rows beside a limit of one", page([40, 39], 40), None),
        ("one row naming no ID", page([None], 5), None),
        ("one row of ID 0", page([0], 5), None),
        ("one row of ID true", page([True], 5), None),
        ("one row of ID 3.0", page([3.0], 5), None),
        ("one row of ID -4", page([-4], 5), None),
        ("a total below its rows", page([40], 0), None),
        ("a cursor beside the row", page([40], 40, next_cursor="x"), None),
        ("a reply that is no object", [40], None),
        ("a reply with no row list", {"total_entries": 1}, None),
    ]
    for label, answered, want in newest_cases:
        got, found = newest(answered)
        checks[f"the newest audit row ID of {label}: " + ("read" if want is not None else "refused")] = (
            (got == "read" and found == want) if want is not None else got == "refused"
        )
    return checks


def audit_identity_cases() -> dict[str, bool]:
    """One audit row ID is one row: the raw rows of every filter are compared before any row is left out. Two filters that answer one ID as different rows
    (a non-pause row of one filter and a pause row of another) name that in unread; identical copies from filters that overlap do not."""
    checks: dict[str, bool] = {}
    apart = "the audit log filters answered one row ID as different rows"
    row: dict[str, Any] = {"when": "2026-12-09T10:00:01Z", "dag_id": DAG, "extra": '{"is_paused": false}'}
    for label, rows, named in (
        (
            "a non-pause row of the patch_dag filter and an unpause row of the cli_dag_unpause filter under one ID",
            [{**row, "event_log_id": 145, "event": "patch_dag_observer"}, {**row, "event_log_id": 145, "event": "cli_dag_unpause", "extra": None}],
            True,
        ),
        (
            "two rows of distinct IDs (control)",
            [{**row, "event_log_id": 145, "event": "patch_dag_observer"}, {**row, "event_log_id": 146, "event": "cli_dag_unpause", "extra": None}],
            False,
        ),
        (
            "one patch_dags row, which the patch_dag filter and the patch_dags filter both answer alike (control)",
            [{**row, "event_log_id": 147, "event": "patch_dags"}],
            False,
        ),
    ):
        api = StandIn()
        api.paused[DAG] = False
        api.event_log = rows
        code, printed, _, _ = invoke(api, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
        unread = (printed or {}).get("unread", [])
        checks[f"{label}: " + ("named in unread" if named else "nothing unread")] = code == 0 and (apart in unread) == named and (named or not unread)
    for label, first, second, named in (
        ("1 beside 1 (control)", 1, 1, False),
        ("1 beside true", 1, True, True),
        ("1 beside 1.0", 1, 1.0, True),
        ("1 beside 2", 1, 2, True),
        ("1 beside null", 1, None, True),
        ("false beside 0", False, 0, True),
    ):
        api = StandIn()
        api.paused[DAG] = False
        api.event_log = [{**row, "event_log_id": 148, "event": "patch_dags_observer"}]
        original = api.events

        def typed(pattern: str, after_id: int = 0, first: Any = first, second: Any = second, original: Any = original) -> list[dict[str, Any]]:
            return [{**item, "try_number": first if pattern == "patch_dag" else second} for item in original(pattern, after_id)]

        vars(api)["events"] = typed
        code, printed, _, _ = invoke(api, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
        unread = (printed or {}).get("unread", [])
        checks[f"one audit row ID answered with try_number {label}: " + ("named in unread" if named else "nothing unread")] = (
            code == 0 and (apart in unread) == named
        )
    checks["the cross-filter identity reason is among the closed reasons"] = apart in trigger_dag.unread_reasons()
    return checks


def missing_member_cases() -> dict[str, bool]:
    """A member that Airflow's models always send is not null when it is absent: a run row that lacks its ``note`` or its ``conf`` is printed without that
    member, so its reader refuses that row alone, and a row that holds them as null prints them as null."""
    checks: dict[str, bool] = {}
    for label, change, expected in (
        ("a note and a conf of null (control)", {}, {"run_id": RUN, "state": "running", "note": None, "conf": None}),
        ("no note member", {"note": ...}, {"run_id": RUN, "state": "running", "conf": None}),
        ("no conf member", {"conf": ...}, {"run_id": RUN, "state": "running", "note": None}),
    ):
        row: dict[str, Any] = {"dag_id": DAG, "dag_run_id": RUN, "state": "running", "note": None, "conf": None}
        for name in change:
            del row[name]
        api = StandIn()
        api.paused[DAG] = False

        def listed(dag_id: str, states: tuple[str, ...] = (), since: str | None = None, row: dict[str, Any] = row) -> list[dict[str, Any]]:
            return [row]

        vars(api)["runs"] = listed
        code, printed, _, _ = invoke(api, ["--dag", DAG, "--runs", "--wait-seconds", "5"])
        checks[f"--runs on a run row with {label}: printed as {sorted(expected)}"] = code == 0 and (printed or {}).get("runs") == [expected]
    return checks


GROUPS: dict[str, Callable[[], dict[str, bool]]] = {
    "lost connection": lost_after_create,
    "status": status_cases,
    "settle": settle_cases,
    "clear": clear_cases,
    "parse": parse_cases,
    "trigger": trigger_cases,
    "publisher request": publisher_cases,
    "base run": base_run_cases,
    "reservation": reservation_cases,
    "drift attempt": drift_attempt_cases,
    "live check": live_check_cases,
    "pipeline": pipeline_cases,
    "bronze": bronze_cases,
    "retry": retry_cases,
    "activation": activation_cases,
    "unpause": unpause_cases,
    "identity": identity_cases,
    "malformed DAG reply": malformed_dag_cases,
    "page limits": page_limit_cases,
    "row identity": row_identity_cases,
    "window": window_cases,
    "continuation": continuation_cases,
    "server time": server_time_cases,
    "clock readings": clock_reading_cases,
    "task state": task_state_cases,
    "mapped task": mapped_task_cases,
    "plan window": plan_window_cases,
    "audit identity": audit_identity_cases,
    "audit reach": audit_reach_cases,
    "missing member": missing_member_cases,
    "accepted options": every_workflow_takes_only_its_options,
    "printed start": printed_start_cases,
}


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--output", type=Path, required=True, help="the report file to write")
    arguments = parser.parse_args()
    results = {name: group() for name, group in GROUPS.items()}
    arguments.output.parent.mkdir(parents=True, exist_ok=True)
    arguments.output.write_text(json.dumps(results, indent=2, sort_keys=True) + "\n")
    failed = [f"{group}: {name}" for group, checks in results.items() for name, ok in checks.items() if not ok]
    for line in failed:
        sys.stdout.write(f"FAIL {line}\n")
    total = sum(len(checks) for checks in results.values())
    sys.stdout.write(f"trigger_dag cases: {total - len(failed)} of {total} checks passed\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
