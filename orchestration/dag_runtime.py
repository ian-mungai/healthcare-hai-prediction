"""Build manual pipeline tasks that launch their jobs through the direct ECS launch library and retain failed runs.

A DAG of one job is one chain of four tasks (``build_job_chain``): ``preflight`` (the gates, no launch), ``job`` (the one ECS task of the job, in the
launch pool), ``evidence`` (the durable launch record says the job and its acceptance checks passed) and ``gate`` (runs after a failure too, fails the DAG
run unless the three passed and carries the asset event). The training DAG still has one task per step (``build_tasks``): ``run_step`` runs
a task's fixed template through ``orchestration/airflow_steps.py``, where a job step launches or joins its job's one ECS task and a control step (acquire,
seal, release, the gates) launches nothing. The training job is launched by the launch task of the run's slot, which alone takes the host pool, so two
trainings run side by side (``build_slot_launches``).
There is no other path: the DAGs hold no broker client.

The readers of the Airflow API below trust the form of this project's own Airflow's answers and decide only on which runs and tasks exist, on their states and
on when a run was queued last, which tells that somebody cleared it. Four limits follow. A value of ``decide`` that somebody edits by hand in Airflow is
followed without a warning. A run that was deleted before it saved its marker reads as not started. Another program that answers on Airflow's port is
believed. A later Airflow that changes the form of an answer makes the task fail visibly, because a reader takes no default for a field that is missing.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import http.client
import importlib
import json
import logging
import math
import os
import re
import time
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import timedelta
from functools import partial
from pathlib import Path
from typing import Any, Literal, NamedTuple, TypedDict

from airflow.sdk import Asset, TriggerRule, get_current_context, task
from airflow.utils.state import State

from orchestration.ingestion_schedule import RETRY_KIND, pipeline_after_retry, resolve_kind, resolve_retry, resolve_run_id, retry_run_id
from orchestration.interface import SubmissionRequest
from orchestration.training_contract import (
    AWAIT_ALONE_TASK,
    CHOOSE_SLOT_TASK,
    CLOSE_RETRIES,
    CLOSE_RETRY_DELAY,
    DAG_PARAM_DEFAULTS,
    DAGS,
    FEATURE_DAGS,
    LAUNCH_LANES,
    LAUNCH_STEP,
    MODELS,
    PIPELINE_DAG,
    PIPELINE_RUN,
    PIPELINE_STAGE_DAGS,
    RESEARCH_MODELS,
    SCOPE_KEYS,
    STABLE_DEPLOY_TASK,
    TRAINING_SLOTS,
    compose_run_id,
    drift_attempt_of,
    features_trigger_task,
    launch_task,
    metadata_run_for_base,
    model_drift_run_id,
    model_features_run_id,
    model_label,
    model_training_run_id,
    parameters_for,
    research_dag_run_id,
    route_run_conf,
    run_id_parts,
    serving_parameters_for,
    setting_differences,
    sorted_types,
    trained_run_id,
    trained_scope,
    training_family,
)

LOG = logging.getLogger(__name__)
RESEARCH_DAG = "research_dag"
# The longest wait of a training run for a model that trains alone: that model's features and drift runs and the 6 hour deadline of its training task. The wait
# polls each minute and frees its executor slot between polls (the scheduler runs a few tasks at once, and the run it waits for needs one).
ALONE_WAIT_LIMIT = timedelta(hours=8)
ALONE_POLL = timedelta(seconds=60)
STEP_TIMEOUT = timedelta(hours=26)
# The DAG parameter that selects the producer run a pin reads ("latest" when absent), and the asset each committing task emits.
SELECTIONS = {"pin_silver": "silver_snapshot_run", "pin_gold": "gold_snapshot_run", "metadata_run": "features_run"}
# A model set's features DAG builds from the base run that the base DAG published: its form names that run, not a gold run.
MODEL_SELECTIONS = {"pin_gold": "base_snapshot_run"}
# The serving deployment's form names the research run whose record names the candidate of a canary.
SERVING_DAG = "serving_deploy_dag"
SERVE_TEMPLATE = "serve_deploy"
PROMOTION_DAG = "model_promotion_dag"
SERVING_SELECTIONS = {SERVE_TEMPLATE: "research_run"}
# The drift check reads one model run's published set: its form names that run, and the check's job needs the features job of that run to have passed.
DRIFT_DAG = "drift_monitoring_dag"
DRIFT_SELECTIONS = {"drift_run": "features_run"}
# The on-demand live check of a baseline: its form names the model and the HAI type, and it reads no producer run.
LIVE_DRIFT_DAG = "drift_live_check_dag"
ASSETS = {"features_commit": "features"}
# The time limits of the one-job chain's tasks that start no job.
PREFLIGHT_TIMEOUT = timedelta(minutes=30)
CHECK_TIMEOUT = timedelta(minutes=15)
CHAIN_TASKS = ("preflight", "job", "evidence")
# The step of the Run 3 publisher: its DAG form names the run kind and the capture root, and the launch checks them.
PUBLISHER_TEMPLATE = "publisher_run"
RETRY_DAG = "ingestion_retry_dag"
RESEARCH_TASKS = ("ready", "research", "chain", "close")
# The module that launches a step, and the environment setting that names the pool of host jobs.
LAUNCH_MODULE = "orchestration.airflow_steps"
POOL_SETTING = "HAI_LAUNCH_POOL"
POOL_NAME = re.compile(r"[A-Za-z0-9_.-]{1,200}")
DEFAULT_POOL = "default_pool"
# The pool has one slot for each POOL_SLOT_CPU_UNITS of CPU the host leaves for jobs (the services stack computes both and renders them into every Airflow
# container). A job takes the slots of its share of the host: the larger of its CPU share and its memory share of the host job cap.
POOL_SLOTS_SETTING = "HAI_LAUNCH_POOL_SLOTS"
POOL_SLOT_CPU_SETTING = "HAI_LAUNCH_POOL_SLOT_CPU_UNITS"
JOB_CAP_SETTING = "HAI_LAUNCH_HOST_JOB_CAP_MIB"
# The host family that every model set is like (its row in the host table says ``like``).
MODEL_SET_PARENT = "features"
HOST_TABLE = Path(__file__).resolve().parents[1] / "config/orchestration/host_jobs.json"

TRIGGER_TIMEOUT_SECONDS = 10
# The poll of a wait on another DAG's run, the time a run that a DAG must have created may take to appear, and the clock and the wait that these read (the
# cases replace both, so that a wait of hours takes no time).
POLL_SECONDS = 60
CREATION_GRACE = timedelta(minutes=10)
# The failed reads of the Airflow API in a row, one poll apart, that a wait on another DAG's run outlives: longer than a restart of the API server.
READ_FAILURES = 10
# How long after the limit of the routes' wait its last reading may still start on a route. The rest of the margin of the task is for the calls of one route.
LAST_READING = timedelta(minutes=10)
CLOCK: Callable[[], float] = time.monotonic
SLEEP: Callable[[float], None] = time.sleep


class ChildRunFailed(RuntimeError):
    """A DAG run that a pipeline waits for failed, is paused, never appeared or did not end in time: the message names the DAG, the run and the cause."""


class ApiUnavailable(RuntimeError):
    """The Airflow API answered with a server error, which says nothing about what was asked: a later identical call can succeed."""


# A call with no answer, a cut one or a server error. Any other answer that cannot be used is a wrong answer, and no wait outlives it.
READ_FAILED = (OSError, http.client.HTTPException, ApiUnavailable)


# The command that activates every DAG of the pipeline and creates no run.
ACTIVATE = f".venv/bin/python -m scripts.orchestration.trigger_dag --dag {PIPELINE_DAG} --activate --wait-seconds 60"


def to_clear(*runs: tuple[str, str]) -> str:
    """The words of every repair for the DAG runs (DAG and run ID) that a person must clear: whole runs, never single tasks. A run that is cleared whole goes
    its normal way again and finds what exists, so the clears need no order."""
    *first, last = (f"{dag_id} run {run_id}" for dag_id, run_id in runs)
    return f"clear every task of {', of '.join(first)}{' and of ' if first else ''}{last}"


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def airflow_call(method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
    """One request to the Airflow 3 REST API on the loopback port: the status and the decoded answer (an empty object when the body is not JSON).

    The token is signed with the session's JWT secret as the host client does, and the call ends after ``TRIGGER_TIMEOUT_SECONDS``. A refused or lost
    connection raises ``OSError`` and a cut answer raises ``HTTPException``: neither is an answer.
    """
    secret = os.environ.get("AIRFLOW__API_AUTH__JWT_SECRET", "")
    if not secret:
        raise RuntimeError("the Airflow JWT secret is not in the task environment")
    now = int(time.time())
    header = _b64(json.dumps({"alg": "HS512", "typ": "JWT"}, separators=(",", ":")).encode())
    claims = _b64(
        json.dumps(
            {"sub": "admin", "role": "ADMIN", "teams": [], "aud": "apache-airflow", "iat": now, "nbf": now - 5, "exp": now + 120}, separators=(",", ":")
        ).encode()
    )
    signature = _b64(hmac.new(secret.encode(), f"{header}.{claims}".encode(), hashlib.sha512).digest())
    headers = {"Authorization": f"Bearer {header}.{claims}.{signature}"}
    connection = http.client.HTTPConnection("127.0.0.1", int(os.environ.get("AIRFLOW_API_PORT", "8080")), timeout=TRIGGER_TIMEOUT_SECONDS)
    try:
        if body is not None:
            headers["Content-Type"] = "application/json"
        connection.request(method, path, None if body is None else json.dumps(body), headers)
        response = connection.getresponse()
        status, raw = response.status, response.read()
    finally:
        connection.close()
    try:
        answer = json.loads(raw) if raw else {}
    except ValueError:
        answer = {}
    return status, answer


def unusable(status: int, asked: str) -> RuntimeError:
    """The error of an answer that does not hold what was ``asked``: ``ApiUnavailable`` for a server error, else a plain one."""
    return (ApiUnavailable if status >= 500 else RuntimeError)(f"the Airflow API answered {status} to {asked}")


def patient[Result](deadline: float, step: Callable[[], Result]) -> Result:
    """What ``step`` returns, one step of a wait that ends at ``deadline``. A step whose API call failed (``READ_FAILED``) runs again after one poll, so it must
    be safe to repeat. More than ``READ_FAILURES`` failures in a row, or one at the deadline, end the wait. A wrong answer ends it at once."""
    failures = 0
    while True:
        try:
            return step()
        except READ_FAILED as error:
            failures += 1
            cause = f"the Airflow API could not be read {failures} times in a row ({type(error).__name__}: {error})"
            if failures > READ_FAILURES or CLOCK() >= deadline:
                raise ChildRunFailed(cause) from None
        LOG.warning("%s: the wait goes on", cause)
        SLEEP(POLL_SECONDS)


class RunRecord(TypedDict):
    """What a reader takes from Airflow's answer about a DAG run: its state, when it was put in the queue last (Airflow sets this again at every clear, so it
    tells a run that was cleared and ended in the same state) and the settings it was started with (empty when it names none)."""

    state: str
    queued_at: str | None
    conf: dict[str, Any]


class TaskRow(TypedDict):
    """What a reader takes from Airflow's answer about one task instance. A plain task, and a mapped one that is not expanded, has the map index -1.
    ``rendered`` has the operator's fields as the instance ran with them, which only the reader of a trigger needs and checks (``triggered_requests``)."""

    task_id: str
    map_index: int
    state: str | None
    rendered: Any


def record_of[Record](status: int, asked: str, build: Callable[[], Record]) -> Record:
    """The record that ``build`` makes of the answer to ``asked`` by indexing it. A refusal and a server error raise (``unusable``).
    An answer that lacks a field of the record, or holds a state that Airflow does not have, ends in the one error below."""
    if status != 200:
        raise unusable(status, f"the {asked}")
    try:
        return build()
    except (AttributeError, LookupError, TypeError, ValueError) as error:
        raise RuntimeError(f"the Airflow API answered {status} to the {asked} in a form that this reader does not know ({type(error).__name__})") from None


def known_state(state: Any, states: Collection[Any]) -> Any:
    """``state`` when it is one of ``states``: Airflow's own list, or the outcomes of ``decide``."""
    if state not in states:
        raise ValueError("no known state")
    return state


def create_dag_run(dag_id: str, dag_run_id_value: str, conf: dict[str, str]) -> bool:
    """Create a manual DAG run through the Airflow 3 REST API. Return True when it was created and False when it already existed. Any other answer raises."""
    status, _ = airflow_call("POST", f"/api/v2/dags/{dag_id}/dagRuns", {"dag_run_id": dag_run_id_value, "conf": conf, "logical_date": None})
    if status == 409:
        return False
    if status not in (200, 201):
        raise unusable(status, f"the trigger of {dag_id}")
    return True


def dag_run(dag_id: str, run_id: str) -> RunRecord | None:
    """The record of a DAG run, or None when Airflow holds no such run. A record of another run raises."""
    status, answer = airflow_call("GET", f"/api/v2/dags/{dag_id}/dagRuns/{run_id}")
    if status == 404:
        return None
    asked = f"read of {dag_id} run {run_id}"

    def build() -> RunRecord:
        if (found := (answer.get("dag_id", dag_id), answer.get("dag_run_id", run_id))) != (dag_id, run_id):
            raise RuntimeError(f"the Airflow API answered with the run {found[0]} {found[1]} to the {asked}")
        state, queued_at, conf = (answer[name] for name in ("state", "queued_at", "conf"))
        return RunRecord(state=known_state(state, State.dag_states), queued_at=queued_at, conf=conf or {})

    return record_of(status, asked, build)


# When OpenLineage is active, a TriggerDagRunOperator can add this setting to the conf of the run it starts (apache-airflow-providers-standard 1.21.0,
# ``openlineage_inject_parent_info``, on by default): the parent run's lineage facets and nothing else. It is for lineage only and no DAG reads it as a setting.
LINEAGE_CONF_KEY = "openlineage"


def conf_problem(expected: Mapping[str, Any], found: Any, defaults: Mapping[str, Any] | None = None, free: Collection[str] = ()) -> str | None:
    """Every way the settings a run was started with (``found``, as Airflow stores them: only what was named) differ from the settings it would have been
    started with (``expected``), or None when they are the same. A parameter the form defaults takes its default when neither names it, so a run started by
    hand with the defaults left out is the same run. A parameter that is not in ``expected`` and not defaulted, and a parameter that ``expected`` names and the
    run lacks, are differences too. A difference names the parameter and no value, neither the found one nor the expected one, and never a name that only the
    run's settings hold.
    ``free`` parameters are not compared: their values come from data the caller does not read, and the form checks them.
    The provider's lineage setting (``LINEAGE_CONF_KEY``) is not compared either: runs that a trigger task started carry it. Every other one is compared, the
    HAI types as sorted lists, so the same types in another order are the same settings."""
    named = found if isinstance(found, dict) else {}
    wanted, seen = sorted_types({**(defaults or {}), **expected}), sorted_types({**(defaults or {}), **named})
    problems = []
    for name in sorted(set(wanted) | set(seen)):
        if name in free or name == LINEAGE_CONF_KEY:
            continue
        if name not in seen:
            problems.append(f"{name}: missing")
        elif name not in wanted:
            problems.append("a parameter that the pipeline does not set")
        elif seen[name] != wanted[name]:
            problems.append(f"{name}: another value")
    return "; ".join(problems) or None


def dag_is_paused(dag_id: str) -> bool:
    """Whether the DAG is paused. A DAG that Airflow does not hold (not parsed, or removed) raises: it is neither paused nor active."""
    status, answer = airflow_call("GET", f"/api/v2/dags/{dag_id}")
    if status == 404:
        raise RuntimeError(f"{dag_id} is not registered in Airflow (its file is not parsed or was removed)")
    return record_of(status, f"read of {dag_id}", lambda: bool(answer["is_paused"]))


def listed_tasks(dag_id: str, run_id: str) -> list[TaskRow]:
    """Every task instance of a DAG run. Airflow makes the instances of a run's tasks with the run, so an empty listing says that somebody deleted them. It
    raises, as an incomplete listing does."""
    status, answer = airflow_call("GET", f"/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances?limit=100")

    def build() -> tuple[int, list[TaskRow]]:
        states = State.finished | State.unfinished
        rows = [
            TaskRow(task_id=row["task_id"], map_index=row["map_index"], state=known_state(row["state"], states), rendered=row.get("rendered_fields"))
            for row in answer["task_instances"]
        ]
        return answer["total_entries"], rows

    total, rows = record_of(status, f"task list of {dag_id} run {run_id}", build)
    if total != len(rows):
        raise RuntimeError(f"the task list of {dag_id} run {run_id} is incomplete: {len(rows)} of {total}")
    if not rows:
        raise RuntimeError(f"the task list of {dag_id} run {run_id} is empty: it does not say what the run did")
    return rows


def task_instances(dag_id: str, run_id: str, task_id: str) -> list[TaskRow]:
    """The task instances of one task of a DAG run (a mapped task has one for each mapped request), and none when the run has no such task."""
    return [row for row in listed_tasks(dag_id, run_id) if row["task_id"] == task_id]


@dataclass(frozen=True)
class NoRun:
    """Airflow holds no such DAG run."""


@dataclass(frozen=True)
class OpenTask:
    """The DAG run exists and its task is in a state that Airflow counts as unfinished (None: it is not scheduled yet)."""

    state: str | None


@dataclass(frozen=True)
class EndedTask:
    """The task of the DAG run ended in this state."""

    state: str


def single_task(dag_id: str, run_id: str, task_id: str) -> OpenTask | EndedTask:
    """What a task of a DAG run that exists did. It is not mapped, so every such run has it once. A listing without exactly one row of the task raises: it is
    never an answer that the task has not finished."""
    states = [row["state"] for row in listed_tasks(dag_id, run_id) if row["task_id"] == task_id]
    if len(states) != 1:
        raise RuntimeError(f"the task list of {dag_id} run {run_id} holds {len(states)} rows of the task {task_id}, which a run has exactly once")
    state = states[0]
    return OpenTask(state) if state is None or state in State.unfinished else EndedTask(state)


# What ``decide`` of a drift run did, with the words for a person. It leaves this beside its return value, because an empty list of requests says neither that
# it waited nor that it decided for no training.
DECISION_KEY = "decision"
OUTCOMES = {
    "waited": "waited for a drift check that had not passed",
    "over": "was over, because a drift check that it needs ended without a pass or the run is a later attempt",
    "decided": "decided",
}


class Decision(TypedDict):
    """What the ``decide`` task of a drift run did about the training of its own model, how many trainings it asked for, and whether it found that no type
    trains on the base (``quiet``). The run of a Production model also asks for the trainings of other models, so it can have requests although it waited for a
    check that its own training needs. In the same way ``quiet`` holds for every model of the base, whatever the outcome for its own is."""

    outcome: Literal["waited", "over", "decided"]
    requests: int
    quiet: bool


def drift_decision(drift_run: str) -> Decision | None:
    """What the ``decide`` task of a drift run left about its decision. None when it left nothing: an earlier version of the task decided, or somebody set its
    state by hand."""
    status, answer = airflow_call("GET", f"/api/v2/dags/{DRIFT_DAG}/dagRuns/{drift_run}/taskInstances/decide/xcomEntries/{DECISION_KEY}")
    if status == 404:
        return None

    def build() -> Decision:
        left = json.loads(answer["value"]) if isinstance(answer["value"], str) else answer["value"]
        requests, quiet = left["requests"], left["quiet"]
        if type(requests) is not int or requests < 0 or type(quiet) is not bool:
            raise TypeError("no number of requests or no Boolean")
        return Decision(outcome=known_state(left["outcome"], OUTCOMES), requests=requests, quiet=quiet)

    return record_of(status, f"read of the decision of decide in {DRIFT_DAG} run {drift_run}", build)


def triggered_requests(drift_run: str) -> dict[str, list[str]]:
    """The HAI types of each training run that the ``trigger_training`` task of a drift run created, or found already there, by run ID. Each instance that
    succeeded, or was skipped with a map index of 0 or more (a duplicate), says it itself: Airflow keeps the run ID and the settings that the instance ran
    with. The requests of ``decide`` do not say it, because a ``decide`` that was cleared alone can return another list. An instance whose record is missing
    or holds no run or types raises, so no run is followed unchecked. Airflow keeps the records of the latest 30 runs of the drift DAG, five base runs
    (``num_dag_runs_to_retain_rendered_fields``)."""
    rows = [row for row in task_instances(DRIFT_DAG, drift_run, "trigger_training") if row["state"] in ("success", "skipped") and row["map_index"] >= 0]

    def build() -> dict[str, list[str]]:
        asked = {row["rendered"]["trigger_run_id"]: row["rendered"]["conf"]["hai_types"] for row in rows}
        if not all(isinstance(run, str) and isinstance(types, list) for run, types in asked.items()):
            raise TypeError("no run ID or no list of types")
        return asked

    return record_of(200, f"read of the runs that trigger_training started in {DRIFT_DAG} run {drift_run}", build)


def task_outcome(dag_id: str, run_id: str, task_id: str) -> str | None:
    """What a task of a DAG run did, from its task instances (a mapped task has one for each mapped request): ``failed`` when any failed, ``running`` while
    any is open, ``success`` when any succeeded and none failed. Otherwise every instance was skipped, and the map index says why: a mapped request that
    was skipped (map index 0 or more) is a trigger that found its child run already there (``skip_when_already_exists``), so ``duplicate``; the one
    instance of a task that mapped no request (map index -1) is ``skipped``. None when the run has no such task. A listing that ``listed_tasks``
    refuses, or a task that was removed from the DAG, raises."""
    mine = task_instances(dag_id, run_id, task_id)
    states = [row["state"] for row in mine]
    if not states:
        return None
    if any(state in ("failed", "upstream_failed") for state in states):
        return "failed"
    if any(state in State.unfinished for state in states):
        return "running"
    if "success" in states:
        return "success"
    if "skipped" not in states:
        raise RuntimeError(f"the task {task_id} of {dag_id} run {run_id} was removed from the DAG, so the run does not say what it did")
    return "duplicate" if any(row["state"] == "skipped" and row["map_index"] >= 0 for row in mine) else "skipped"


def require_active(dag_ids: Sequence[str], again: str) -> str:
    """Refuse unless every DAG is registered and not paused, and name each one that is not: a run created under a paused DAG waits for ever. ``again`` says
    which run to clear once they are active (``to_clear``). The command that activates them refuses a DAG that Airflow does not list yet."""
    problems = []
    for dag_id in dag_ids:
        try:
            if dag_is_paused(dag_id):
                problems.append(f"{dag_id} is paused")
        except RuntimeError as error:
            problems.append(str(error))
    if problems:
        raise ChildRunFailed(
            "the pipeline cannot run: "
            + "; ".join(problems)
            + f". Put back each file that is missing and wait until Airflow lists its DAG. Then activate the DAGs ({ACTIVATE}) and {again}"
        )
    return f"{len(dag_ids)} DAGs are registered and active"


def join_child(dag_id: str, run_id: str, conf: dict[str, str], limit: timedelta) -> str:
    """Start one child DAG run and wait for its own outcome, or join the run that already exists under the same ID: the one place a pipeline waits for a stage.

    A run that exists is joined only when it was started with the settings this pipeline would start it with (``conf``, the form's defaults filled in): another
    logical run, producer run, mode or other parameter fails here, naming the DAG, the run and the parameter and no value, before any wait. A run that
    exists is never created again, reset or cleared. A run that succeeded is adopted, a running one is waited for and a failed one fails here,
    so the pipeline never goes on past a failed stage. A paused DAG fails at once (its run would never start). The wait ends at ``limit``.
    """
    deadline = CLOCK() + limit.total_seconds()
    read = partial(patient, deadline, partial(dag_run, dag_id, run_id))
    paused = partial(patient, deadline, partial(dag_is_paused, dag_id))
    record = read()
    if record is None:
        if paused():
            raise ChildRunFailed(f"{dag_id} is paused, so its run {run_id} would never start")
        # A run that appeared in the meantime is the same run: the join below reads and checks it.
        patient(deadline, partial(create_dag_run, dag_id, run_id, conf))
        record = read()
    checked = False
    while True:
        state = None if record is None else str(record["state"])
        if record is not None and not checked:
            problem = conf_problem(conf, record["conf"], DAG_PARAM_DEFAULTS.get(dag_id))
            if problem is not None:
                raise ChildRunFailed(f"{dag_id} run {run_id} exists but was started with other settings than this pipeline's, so it is not reused: {problem}")
            checked = True
        if state == "success":
            return f"{dag_id} run {run_id} succeeded"
        if state == "failed":
            raise ChildRunFailed(f"{dag_id} run {run_id} failed")
        if state == "queued" and paused():
            raise ChildRunFailed(f"{dag_id} is paused, so its queued run {run_id} would never start")
        if CLOCK() >= deadline:
            raise ChildRunFailed(f"{dag_id} run {run_id} is still {state or 'not visible'} after {limit}")
        SLEEP(POLL_SECONDS)
        record = read()


# What a trigger task did when its run exists: it created the child run (``success``) or found it there already (``duplicate``). The route follows the child
# either way: it checks the settings of a run that exists and waits for its end, so a child that failed, is running or was started otherwise is not passed over.
STARTED = ("success", "duplicate")


class Absence(NamedTuple):
    """For how many seconds the polls found a run missing without a break, and when the last one did."""

    seconds: float
    last: float


def still_missing(before: Absence | None) -> Absence:
    """The absence of a run that was not found now. The time since the last read that missed it counts as it passed, but as two polls at most: an outage of the
    API between them says nothing about the run."""
    now = CLOCK()
    return Absence(0.0, now) if before is None else Absence(before.seconds + min(now - before.last, 2 * POLL_SECONDS), now)


class ModelRoute:
    """One model's route after the features base: its features run, the drift run it starts, the training run that a drift run may start and, for a model
    research waits for (``RESEARCH_MODELS``), the research run that training starts. Each run is created by the DAG before it, so a route only reads them.
    Those models are the drift training group and train together, so the route of one of them needs the drift checks of all four (``peers``); a model that
    trains alone needs its own. Drift decides once for all models of the base, by the checks of the Production models. So any of the six drift runs
    (``starters``) can ask for a route's training run, and a route follows it only when a trigger of one of them created it or found it there. It holds the
    run to the HAI types that ``decide`` asked for; the research run is held to the same types. A drift run that fails after its drift check passed can still
    have started training runs, by its own triggers that succeeded or by another drift run: the route then follows its own and ends failed. When every drift
    run ended and no trigger created or found it (a failed ``decide`` triggers nothing), the route fails, and a run that exists under its ID is not followed.
    A route ends well without a training run only when a drift run found that no type trains on the base (``Decision.quiet``), also when that run could not
    train its own model. What the drift runs decided is read only when none of their triggers created or found the route's training run, so a pipeline whose
    training runs exist is repeated without it. A route lives for one poll: it reads each of its runs anew, in order, and holds nothing that an earlier poll
    read, so a run that somebody cleared is waited for. What it says of a drift run comes from several reads, so it holds only while the record of the run is
    the one that it read before them (``reads``). A failure that a clear repairs names the drift runs to clear whole (``clear``)."""

    def __init__(self, model: str, base_run: str, missing: Mapping[str, Absence]) -> None:
        self.model = model
        self.step = "features"
        self.dag = next(dag for dag, name in FEATURE_DAGS.items() if name == model)
        self.run = model_features_run_id(base_run, model)
        self.outcome: str | None = None
        self.detail = ""
        self.missing = missing  # for how long the polls before this one found a run missing without a break, by run ID
        self.absent: Absence | None = None  # for how long the run that this route stands at is missing
        self.base = base_run
        self.peers: Sequence[ModelRoute] = (self,)  # the routes whose drift checks must pass before this route's model trains
        self.starters: Sequence[ModelRoute] = (self,)  # the routes whose drift runs can ask for this route's training run
        self.basis: Sequence[ModelRoute] = (self,)  # the routes whose drift runs, as this poll read them, what this route says after its own rests on
        self.passed = False  # this route's drift check passed, its drift run ended and every read of what that run did gave an answer
        self.drift_failure = ""  # why this route's drift run failed; from ``passed`` on, why it failed although its drift check passed
        self.cause = ""  # the models whose drift runs failed behind a training run that is still followed; the route then ends failed
        self.started: str | None = None  # what the trigger_training task of this route's drift run did
        self.drift_run_id = model_drift_run_id(self.run)
        self.reads: dict[tuple[str, str], RunRecord | None] = {}  # the record of each run as the route read it, by DAG and run ID (None: no such run)
        self.asked: dict[str, list[str]] = {}  # the training runs that the triggers of this route's drift run created or found, with the asked HAI types
        self.decide: str | None = None  # what the decide task of this route's drift run did
        self.clear: list[str] = []  # the drift runs to clear whole, after which this route goes on: its failure names their cause
        self.types: list[list[str]] = []  # the HAI types that the triggers asked this route's training run for: it and its research run must hold them

    def finish(self, outcome: str, detail: str) -> None:
        if self.cause:
            outcome, detail = "failed", f"{detail}; {self.cause}"
        self.outcome, self.detail = outcome, f"{self.model} {self.step}: {detail}"

    def move(self, step: str, dag: str, run: str) -> None:
        self.step, self.dag, self.run = step, dag, run
        self.advance()

    def advance(self) -> None:
        """Read the run this route stands at, check that it was started with the settings the DAG before it gives it, and go on to the next run and read
        it when it succeeded. A drift run that ended is only read here: ``after_drift`` goes on from what every route read in the same poll."""
        record = dag_run(self.dag, self.run)
        self.reads[(self.dag, self.run)] = record
        if record is None:
            self.absent = still_missing(self.missing.get(self.run))
            if self.absent.seconds >= CREATION_GRACE.total_seconds():
                self.finish("failed", f"run {self.run} of {self.dag} was never created")
            return
        problem = self.settings_problem(record["conf"])
        if problem is not None:
            self.finish("failed", f"run {self.run} of {self.dag} was started with other settings than its route's: {problem}")
            return
        state = str(record["state"])
        if state == "failed" and self.step == "drift":
            self.drift_failure = f"drift run {self.run} failed"  # kept before the reads that follow, whose answers can be wrong
            if task_outcome(self.dag, self.run, "drift_run") == "success":
                self.drift_failure += " after its drift check passed"
                self.end_of_drift()
            else:
                self.finish("failed", self.drift_failure)
        elif state == "failed":
            self.finish("failed", f"run {self.run} of {self.dag} failed")
        elif state == "success":
            self.after_success()

    def drift_read(self) -> dict[str, RunRecord | None]:
        """The record of this route's drift run as the route read it, by run ID. Empty before the route came to it."""
        return {run: read for (dag, run), read in self.reads.items() if dag == DRIFT_DAG}

    def gate_reads(self) -> dict[tuple[str, str], RunRecord | None]:
        """What the other routes rest on: the records of this route's features run and drift run as it read them."""
        return {key: read for key, read in self.reads.items() if key[0] == DRIFT_DAG or key[0] in FEATURE_DAGS}

    def settings_problem(self, found: Any) -> str | None:
        """How the settings of the run this route waits for differ from its route's. The HAI types of a training or research run come from the drift checks, so
        they are compared with the types that the triggers asked for."""
        fixed, free = route_run_conf(self.step, self.base, self.model)
        defaults = DAG_PARAM_DEFAULTS.get(self.dag)
        if "hai_types" not in free:
            return conf_problem(fixed, found, defaults, free)
        problems = [conf_problem({**fixed, "hai_types": types}, found, defaults) for types in self.types]
        return next((problem for problem in problems if problem is not None), None)

    def end_of_drift(self) -> None:
        self.started, self.decide = (task_outcome(self.dag, self.run, task_id) for task_id in ("trigger_training", "decide"))
        self.asked = triggered_requests(self.run)
        if self.drift_failure:
            failed = "trigger_training"
            if self.decide == "failed":
                failed = "decide"
                self.drift_failure += ": its decide task failed, so it triggered nothing"
            self.drift_failure += f" (trigger_training is {self.started}; the log of {failed} names the cause, which can ask for a new base run)"
        self.passed = True

    def after_success(self) -> None:
        if self.step == "features":
            self.move("drift", DRIFT_DAG, self.drift_run_id)
        elif self.step == "drift":
            self.end_of_drift()
        elif self.step == "training":
            started = task_outcome(self.dag, self.run, "trigger_research")
            if started in STARTED:
                self.move("research", RESEARCH_DAG, research_dag_run_id(self.run))
            elif started == "skipped" and self.model not in RESEARCH_MODELS:
                self.finish("done", "the model starts no research")
            elif started == "skipped":
                self.finish("failed", f"training run {self.run} started no research, and research waits for its model (trigger_research is skipped)")
            else:
                self.finish("failed", f"training run {self.run} did not say whether it started research (trigger_research is {started})")
        else:
            self.finish("done", "researched")

    def after_drift(self) -> None:
        """Once the drift runs of every route in ``peers`` ended with their checks passed: go on to this route's training run when a trigger of any drift run
        created or found it. A drift run of a peer whose check did not pass holds this route's training. Without a training run the route ends once the drift
        runs of all ``starters`` ended, because one of them can still ask for it, and the decisions say why there is none (``no_training``)."""
        held = ", ".join(peer.model for peer in self.peers)
        self.basis = self.peers
        for peer in self.peers:
            if not peer.passed:
                if peer.outcome == "failed":
                    self.finish(
                        "failed",
                        f"{peer.model} did not pass its drift check, so none of {held} trains; a later drift attempt starts no training, "
                        "so they need a new base run",
                    )
                return
        models = ", ".join(peer.model for peer in self.peers if peer.drift_failure)
        failures = f"a drift run that decides on it failed ({models})" if models else ""
        training = model_training_run_id(self.drift_run_id, self.model)
        if askers := [starter for starter in self.starters if training in starter.asked]:
            self.basis = [*self.peers, *(starter for starter in askers if starter not in self.peers)]
            self.clear = [peer.drift_run_id for peer in self.peers if peer.drift_failure]
            self.types, self.cause = [starter.asked[training] for starter in askers], failures
            self.move("training", "training_dag", training)
            return
        if any(not starter.passed and starter.outcome != "failed" for starter in self.starters):
            return
        self.basis = self.starters
        self.clear = [peer.drift_run_id for peer in self.peers if peer.drift_failure]
        unclear = [peer for peer in self.peers if peer.started not in (*STARTED, "skipped")]
        if failures:
            self.finish("failed", f"no training run {training} was created or found by a trigger of the drift runs, so none is followed; {failures}")
        elif unclear:
            self.finish("failed", f"drift run {unclear[0].drift_run_id} did not say whether it started training (trigger_training is {unclear[0].started})")
        else:
            self.finish(*self.no_training(held, training))

    def no_training(self, held: str, training: str) -> tuple[str, str]:
        """How this route ends when every drift run ended and no trigger started or found its training run: well only when one of them found that no type trains
        on the base, whatever it did about its own model. It fails when a drift run in ``peers`` started trainings and left this one out although
        it had not waited, or asked for trainings that no trigger started. It fails too when no drift run decided for this route's model: somebody cleared a
        check alone after its run had decided, or an earlier version of ``decide`` ran, or somebody set its state. When every check has passed, the first of
        ``peers``, cleared whole, decides for them all. When a check of another model did not pass, that model can be the judge of a type, and then only a new
        base run trains."""
        decisions = {starter.drift_run_id: drift_decision(starter.drift_run_id) if starter.decide == "success" else None for starter in self.starters}
        for peer in self.peers:
            decision = decisions[peer.drift_run_id]
            if peer.started in STARTED and (decision is None or decision["outcome"] == "decided"):
                self.clear = [peer.drift_run_id]
                return "failed", f"drift run {peer.drift_run_id} started training, but none of its triggers asked for the training run {training}"
        skipped = {peer.drift_run_id: decisions[peer.drift_run_id] for peer in self.peers if peer.started == "skipped"}
        if untriggered := {run: decision["requests"] for run, decision in skipped.items() if decision is not None and decision["requests"]}:
            self.clear = list(untriggered)
            return "failed", "; ".join(
                f"drift run {run} asked for {wanted} training run{'s' * (wanted > 1)}, but its trigger_training task started or found none of them"
                for run, wanted in untriggered.items()
            )
        if any(decision is not None and decision["quiet"] for decision in decisions.values()):
            return "done", "the drift checks trained no type, so no training run exists"
        if ended := " and ".join(f"{starter.model} did not pass its drift check" for starter in self.starters if not starter.passed):
            return "failed", (
                f"no drift run decided for {held}, and {ended}: when such a model is the Production model of a type, no model trains on this base and a new "
                "base run is needed"
            )
        self.clear = [self.peers[0].drift_run_id]
        said = ", ".join(f"{run} {OUTCOMES[decision['outcome']] if decision else 'left no decision'}" for run, decision in decisions.items())
        return "failed", f"every drift check of {held} passed, but no drift run decided that no type trains or started the training run {training} ({said})"


def model_routes(base_run: str, missing: Mapping[str, Absence]) -> list[ModelRoute]:
    """The routes of a base run before a poll reads them. ``missing`` is all that they get of the polls before."""
    routes = [ModelRoute(model, base_run, missing) for model in MODELS]
    together = [route for route in routes if route.model in RESEARCH_MODELS]
    for route in routes:
        route.starters = routes
        if route in together:
            route.peers = route.basis = together
    return routes


def pipeline_run_of(base_run: str) -> tuple[str, str]:
    """The pipeline run, as its DAG and run ID, that waits for the routes of ``base_run``."""
    parts = run_id_parts(base_run)
    return PIPELINE_DAG, compose_run_id(PIPELINE_RUN, parts.hex, parts.attempt)


def way_on(routes: Sequence[ModelRoute], base_run: str) -> str:
    """The last sentence of a failed wait whose failures a clear repairs: the drift runs to clear whole and the pipeline run of ``base_run``, each named
    once. A cleared pipeline run waits for a drift run that runs again, so the clears need no order. Only a pipeline run that ends before a drift run was
    cleared fails again with the same sentence, because a failed run cannot wait for a clear that has not happened."""
    drifts = {run for route in routes for run in (route.clear if route.outcome else [route.drift_run_id] * bool(route.drift_failure))}
    if not drifts:
        return ""
    runs = (*((DRIFT_DAG, run) for run in sorted(drifts)), pipeline_run_of(base_run))
    return (
        f". To go on when each cause that a log names is gone: {to_clear(*runs)}, in any order. If the pipeline run then fails again with this text, "
        "because it ended before a drift run was cleared, clear the pipeline run again"
    )


@dataclass
class RoutesReading:
    """What one poll read of every route: the routes, since how long a run is missing that a route needs (``missing``), the drift runs whose record changed
    while the routes were read, the first error of an answer that a route could not use and the routes that such an error left without an outcome (``cut``):
    each route whose own read it ended and, when that was the read of its drift run, each route that cannot go on without that drift run."""

    routes: list[ModelRoute]
    missing: dict[str, Absence]
    moved: list[str] = field(default_factory=list)
    problem: Exception | None = None
    cut: list[ModelRoute] = field(default_factory=list)


def read_routes(base_run: str, missing: Mapping[str, Absence], deadline: float) -> RoutesReading:
    """Read every route anew. A failed API call ends the reading (``READ_FAILED``), and a reading keeps nothing, so ``patient`` can repeat it. So does the time:
    a reading that is not through ``LAST_READING`` after the ``deadline`` of the wait ends there, or the task would end without the words of the wait. Any
    other error ends the read of its route, and of the routes that need the drift run of that route to go on, so the reading still tells what the others do.
    It is part of what the reading gives back, because it counts only when no drift run changed meanwhile."""
    routes = model_routes(base_run, missing)
    problems: list[Exception] = []
    cut: list[ModelRoute] = []
    again: dict[str, RunRecord | None] = {}

    def each(step: Callable[[ModelRoute], object]) -> None:
        for route in routes:
            if CLOCK() >= deadline + LAST_READING.total_seconds():
                raise TimeoutError(f"the last reading of the routes was not through {LAST_READING} after the limit of the wait")
            try:
                step(route)
            except READ_FAILED:
                raise
            except Exception as error:  # a wrong answer, or one of a form that no reader expects
                problems.append(error)
                cut.append(route)

    each(ModelRoute.advance)
    unread = list(cut)
    each(lambda route: route.after_drift() if route.passed and route not in unread else None)
    cut += [route for route in routes if unread and route.passed and route.outcome is None and route.step == "drift" and route not in cut]
    ended = list(cut)  # a refused second look at a drift run ends no route: it is told as the first look found it
    each(lambda route: again.update({run: dag_run(DRIFT_DAG, run) for run in route.drift_read()}))
    return RoutesReading(
        routes=routes,
        missing={route.run: route.absent for route in routes if route.absent is not None and again.get(route.run) is None},
        moved=[f"{DRIFT_DAG} run {run}" for route in routes for run, read in route.drift_read().items() if run in again and again[run] != read],
        problem=problems[0] if problems else None,
        cut=ended,
    )


def told(before: Sequence[ModelRoute], latest: RoutesReading) -> list[ModelRoute]:
    """The routes as the error of a wrong answer tells them: as the ``latest`` reading found them, and each route that it ``cut`` as the reading ``before`` it
    left it. What that one says of a route rests on the record of every run that the route read and, from ``passed`` on, on those of the runs of the routes in
    its ``basis`` up to the drift run (``after_drift``). So it no longer counts when the latest reading found another record of one of them, as after a clear,
    or found that the route's own drift run failed: then the route is told as far as the latest reading came."""

    found = {route.model: route for route in latest.routes}

    def held(old: ModelRoute, new: ModelRoute) -> bool:
        reads = [(old.reads, new.reads), *((was.gate_reads(), found[was.model].gate_reads()) for was in old.basis if old.passed)]
        return not new.drift_failure and all(was.get(run) == read for was, now in reads for run, read in now.items())

    return [old if new in latest.cut and held(old, new) else new for old, new in zip(before, latest.routes, strict=True)]


def said(error: Exception) -> str:
    """The words of an error inside the error of a wait: its own text when this module wrote it, and its type before a text from elsewhere."""
    return str(error) if type(error) in (ChildRunFailed, RuntimeError) else f"{type(error).__name__}: {error}"


def routes_failed(cause: str, reading: RoutesReading, base_run: str) -> ChildRunFailed:
    """The error of every end of the routes' wait but a success: the ``cause`` of the end and what the last ``reading`` says. That is the routes that are
    still open, with the run each waits for, the failures and the way on after them (``way_on``). The failures are the routes that had failed and every drift
    run failure that a route read and no failed route already names: such a route can be open, or have ended for the failure of another one. A reading during
    which a drift run changed says none of it, only which run changed."""
    if reading.moved:
        error = f". Its reads ended in the error: {said(reading.problem)}" if reading.problem is not None else ""
        return ChildRunFailed(
            f"{cause}, and the last reading of the model routes gives no outcome: {', '.join(reading.moved)} changed while it was taken, as a run does that "
            f"was cleared or went on{error}. When this pipeline run has ended, {to_clear(pipeline_run_of(base_run))}, which reads every route anew"
        )
    still = [f"{route.model} ({route.step} run {route.run} of {route.dag})" for route in reading.routes if route.outcome is None]
    ended = [route.detail for route in reading.routes if route.outcome == "failed"]
    carried = [route.drift_failure for route in reading.routes if route.drift_failure and not any(route.drift_failure in detail for detail in ended)]
    found = dict.fromkeys((*ended, *carried))
    running = f"; open routes: {', '.join(still)}" if still else ""
    return ChildRunFailed(f"{cause}{running}" + (f"; failures so far: {'; '.join(found)}" if found else "") + way_on(reading.routes, base_run))


def join_model_routes(base_run: str, limit: timedelta) -> str:
    """Wait for every model's route after the features base to end, in one task (so one executor slot), and fail when any route failed.

    The routes run side by side, so all of them are followed until each has ended: a failed route is reported with the others' outcomes, and no route is left
    running when the pipeline ends. A run that a route needs and that never appears, or a route that does not end by ``limit``, fails. When a drift run
    decided that no type trains there is no training run, and a model research does not wait for has no research run: those routes end there, and that is a
    success. A model that no drift run decided for, and a drift run whose requests no trigger started, fail their routes. A drift run that failed after its
    check passed fails the routes it touches once the training runs that any drift run's triggers created or found for them ended, and once every drift run
    ended when there are none. A failed API call does not end the wait (``patient``). The error of a wait that ends at ``limit``, because the API stayed away,
    because of a wrong answer or by an unexpected error names the open routes, the routes that failed and the drift runs that failed (``routes_failed``), and
    keeps the error behind it. A failure that a clear repairs ends with the runs to clear (``way_on``). The catalog run is not part of a route.

    Every poll reads the routes anew and keeps nothing of the poll before it but two clocks: ``limit``, and for how long the polls found a run missing that
    a route needs. A poll that starts at ``limit`` is the last one. It ends by itself (``LAST_READING``) in the time that the task has
    beyond ``limit`` (``WAIT_MARGIN`` of the pipeline DAG).
    The routes read a drift run in several calls, and somebody can clear it between two of them. So a poll reads the record of every drift run that a route
    read once more. When one changed, because the run was cleared or went on, nothing of that poll is used: no outcome, no failure, no way on and no error
    of a wrong answer. The wait goes on up to the same ``limit``, where the error names the drift run that changed and this pipeline run to
    clear. A clear after that second read of a drift run is not seen, as one after the end of the wait is not: the wait then ends with what it read of
    the run before the clear. Following the text of such a failure, which clears the run once more, leads on.
    """
    deadline = CLOCK() + limit.total_seconds()
    missing: dict[str, Absence] = {}
    reading = RoutesReading(model_routes(base_run, missing), missing)  # the last one that was read to its end
    while True:
        try:
            latest = patient(deadline, partial(read_routes, base_run, missing, deadline))
        except ChildRunFailed as error:  # the API stayed away
            raise routes_failed(str(error), reading, base_run) from error
        if latest.problem is not None and not latest.moved:
            routes = latest.routes if reading.moved else told(reading.routes, latest)
            raise routes_failed(said(latest.problem), replace(latest, routes=routes), base_run) from latest.problem
        reading, missing = latest, latest.missing
        if not reading.moved and all(route.outcome is not None for route in reading.routes):
            break
        if CLOCK() >= deadline:
            ending = f"the wait for the model routes reached its limit of {limit}" if reading.moved else f"the model routes are still running after {limit}"
            raise routes_failed(ending, reading, base_run) from reading.problem
        SLEEP(POLL_SECONDS)
    if any(route.outcome == "failed" for route in reading.routes):
        raise routes_failed("a model route failed", reading, base_run)
    return "; ".join(route.detail for route in reading.routes)


def launch_pool() -> str:
    """The pool that serializes host jobs where the deployment names one (``HAI_LAUNCH_POOL``), else Airflow's default pool."""
    name = os.environ.get(POOL_SETTING)
    if name is None:
        return DEFAULT_POOL
    if not POOL_NAME.fullmatch(name):
        raise ValueError(f"{POOL_SETTING} must be a pool name of letters, digits, dots, dashes and underscores")
    return name


def whole_setting(name: str) -> int:
    """The positive whole number in the setting ``name``, or a refusal that names the setting."""
    raw = os.environ.get(name, "")
    if not raw.isdecimal() or int(raw) < 1:
        raise ValueError(f"{name} must be a whole number above 0 while {POOL_SLOTS_SETTING} is set")
    return int(raw)


def host_row(family: str | None) -> dict[str, Any]:
    """The row of ``family`` in the host table (an empty row for ``None``, a step of a DAG with no family of its own)."""
    return json.loads(HOST_TABLE.read_text())["jobs"][family] if family is not None else {}


def pool_slots_of(family: str | None) -> int:
    """The pool slots of a job in ``family``: all of them for a family that reserves the whole job room (``None`` too, a job whose DAG names no family),
    so such a job runs alone; the larger of its CPU slots and its memory slots for a family that reserves its own size, so several run together
    (``config/orchestration/host_jobs.json``). A deployment that sets no slot count has the one-slot pool: one slot each."""
    if POOL_SLOTS_SETTING not in os.environ:
        return 1
    slots = whole_setting(POOL_SLOTS_SETTING)
    need = host_row(family)
    if not need.get("reserve"):
        return slots
    by_cpu = math.ceil(int(need["cpu_units"]) / whole_setting(POOL_SLOT_CPU_SETTING))
    by_memory = math.ceil(int(need["memory_mib"]) * slots / whole_setting(JOB_CAP_SETTING))
    return min(slots, max(by_cpu, by_memory))


def training_slots() -> dict[str, list[str]]:
    """The models of each training slot, from the host table."""
    return json.loads(HOST_TABLE.read_text())["training_slots"]


def launch_settings(slot: str) -> dict[str, Any]:
    """The task settings of a slot's launch task: the host pool, one running instance across runs (so two trainings of one family never meet and the queue slot
    runs its models one after another) and, where the deployment sets a slot count, the most slots a family of the slot takes, also as its priority weight, so
    that the scheduler starts m3 (Mixed effects), which takes every slot, before m4 (Gradient boosting) and m4 before the others."""
    settings: dict[str, Any] = {"pool": launch_pool(), "max_active_tis_per_dag": 1}
    if POOL_SLOTS_SETTING in os.environ:
        jobs = json.loads(HOST_TABLE.read_text())["jobs"]
        weight = max(pool_slots_of(training_family(jobs, model)) for model in training_slots()[slot])
        settings |= {"pool_slots": weight, "priority_weight": weight}
    return settings


def pool_settings(family: str | None = None) -> dict[str, Any]:
    """The task settings that put a launching task in the host pool: its name, and its slots where the deployment sets a slot count. A model set (a host
    family that is like the features job) also takes its slots as its priority weight, so the scheduler starts the large sets first and the small ones fill
    the room beside them."""
    settings: dict[str, Any] = {"pool": launch_pool()}
    if POOL_SLOTS_SETTING in os.environ:
        settings["pool_slots"] = pool_slots_of(family)
        if host_row(family).get("like") == MODEL_SET_PARENT:
            settings["priority_weight"] = settings["pool_slots"]
    return settings


def selections_of(dag_id: str) -> dict[str, str]:
    """The DAG parameter that names the producer run of each template's job in ``dag_id``."""
    if dag_id == SERVING_DAG:
        return SERVING_SELECTIONS
    if dag_id == DRIFT_DAG:
        return DRIFT_SELECTIONS
    return MODEL_SELECTIONS if dag_id in FEATURE_DAGS else SELECTIONS


def step_request(template: str, context: dict[str, Any]) -> SubmissionRequest:
    """The request of the current task's fixed template."""
    params = context["params"]
    instance = context["ti"]
    selections = selections_of(instance.dag_id)
    selected = params.get(selections[template], "latest") if template in selections else "latest"
    training = None
    mode = str(params["mode"])
    if instance.dag_id == RESEARCH_DAG:
        raw = {name: params[name] for name in ("base_run", "population", "hai_types", "mlflow")}
        if params.get("research_attempt", 1) != 1:  # attempt 1 is the default and is never sent, so the first research run keeps its parameters
            raw["research_attempt"] = params["research_attempt"]
        training = parameters_for(RESEARCH_DAG, raw, LAUNCH_LANES)  # the research step runs on AWS: mlflow=local is refused by name
    elif instance.dag_id == PROMOTION_DAG and template == SERVE_TEMPLATE:
        training = serving_parameters_for({"hai_type": params["hai_type"], "deploy_mode": "stable"})
        mode = "real"
    elif instance.dag_id == SERVING_DAG:
        training = serving_parameters_for({name: params[name] for name in ("hai_type", "deploy_mode")})  # a closed request: no version and no share
    elif instance.dag_id in DAGS:
        names = (
            ("features_run", "population", "hai_types", "trigger", "mlflow", "model")
            if instance.dag_id == "training_dag"
            else ("hai_type", "model_version", "mlflow")
        )
        raw = {name: params[name] for name in names}
        if instance.dag_id == PROMOTION_DAG:
            raw["promotion_mode"] = mode
            mode = "real"
        training = parameters_for(instance.dag_id, raw, LAUNCH_LANES)  # every step runs on AWS: mlflow=local is refused by name
    elif instance.dag_id == DRIFT_DAG:
        training = {"model": params["model"]}  # the model whose set the drift job checks; the preflight refuses a model outside the contract
        if params.get("drift_attempt", 1) != 1:  # attempt 1 is the default and is never sent, so the first drift run keeps its parameters
            training["drift_attempt"] = drift_attempt_of(params["drift_attempt"])
    elif instance.dag_id == LIVE_DRIFT_DAG:
        training = {"model": params["model"], "hai_type": params["hai_type"]}  # the preflight refuses a model or type outside the contract
    publisher = None
    if template == PUBLISHER_TEMPLATE and instance.dag_id == RETRY_DAG:
        original, day = resolve_retry(str(params["original_run"]), int(params["day"]), context)
        run_id = retry_run_id(original, day)
        publisher = {"kind": RETRY_KIND, "capture_root": params["capture_root"], "original_run": original, "day": day}
    elif template == PUBLISHER_TEMPLATE:
        run_id = resolve_run_id(str(params["run_id"]), context)
        publisher = {"kind": resolve_kind(str(params["run_kind"]), context), "capture_root": params["capture_root"]}
    else:
        run_id = str(params["run_id"])
    return SubmissionRequest(
        template,
        run_id,
        mode,
        int(instance.try_number),
        instance.dag_id,
        instance.task_id,
        instance.run_id,
        None if selected == "latest" else str(selected),
        training=training,
        publisher=publisher,
    )


def launch_module() -> Any:
    """The module that launches a step. It is imported by name when a step runs, so a container without it still parses the DAGs and the step names it."""
    try:
        airflow_steps = importlib.import_module(LAUNCH_MODULE)  # dynamic: the launch library's step, mounted where the DAGs launch jobs
    except ImportError as error:
        raise RuntimeError(f"{LAUNCH_MODULE} is not in this container's mounts, so the step cannot launch its job: {error}") from None
    return airflow_steps


def run_step(template: str) -> str:
    """Run the current task's fixed template through the direct ECS launch library and return its successful state."""
    context = get_current_context()
    return str(launch_module().launch_step(step_request(template, context), context, selections_of(context["ti"].dag_id)))


def collapsed_step(kind: str, template: str, built: Callable[[Any], None] | None = None) -> Any:
    """Run one task of the one-job chain whose job ``template`` names: its preflight, its launch or its evidence. The launch passes ``built`` the launch
    operator before it runs."""
    context = get_current_context()
    steps = launch_module()
    request = step_request(template, context)
    selections = selections_of(context["ti"].dag_id)
    if kind == "job":
        return steps.job_step(request, context, selections, built)
    return {"preflight": steps.preflight_step, "evidence": steps.evidence_step}[kind](request, context, selections)


class JobLineage:
    """The lineage hooks of a job task. The OpenLineage listener asks the operator it was given, here the task that runs the launch operator inside it, for
    ``get_openlineage_facets_on_complete`` and ``..._on_failure``, so the task forwards them to the launch operator once the launch has built it. A task
    that failed before it launched has no launch operator and gives the listener nothing."""

    def __init__(self) -> None:
        self.launch: Any = None

    def built(self, operator: Any) -> None:
        self.launch = operator

    def forward_from(self, operator: Any) -> None:
        """Give the task's operator these hooks."""
        operator.get_openlineage_facets_on_complete = self.get_openlineage_facets_on_complete
        operator.get_openlineage_facets_on_failure = self.get_openlineage_facets_on_failure

    def get_openlineage_facets_on_complete(self, task_instance: Any) -> Any:
        return None if self.launch is None else self.launch.get_openlineage_facets_on_complete(task_instance)

    def get_openlineage_facets_on_failure(self, task_instance: Any) -> Any:
        return None if self.launch is None else self.launch.get_openlineage_facets_on_failure(task_instance)


def build_stable_deploy() -> Any:
    """Create the task that launches the serve job for the version that the Production alias names now, alone, and return its operator. It checks the launch
    record of the job itself, so a deployment that failed fails the task."""
    lineage = JobLineage()

    @task(task_id=STABLE_DEPLOY_TASK, retries=0, execution_timeout=STEP_TIMEOUT, **pool_settings("serve"))
    def stable_deploy() -> Any:
        collapsed_step("job", SERVE_TEMPLATE, lineage.built)
        return collapsed_step("evidence", SERVE_TEMPLATE)

    operator = stable_deploy().operator
    lineage.forward_from(operator)
    return operator


def build_job_chain(template: str, asset: str | None = None, family: str | None = None, deploys: bool = False) -> Any:
    """Create preflight, job, evidence and gate for the job that ``template`` names and return the gate operator. The gate carries ``asset``. ``family`` is
    the host family the DAG launches in when it is not the job's own (a model set's); it sets the slots of the job task. With ``deploys`` the evidence is
    followed by the stable deployment (``build_stable_deploy``), which the gate then needs as well."""

    @task(task_id="preflight", retries=0, execution_timeout=PREFLIGHT_TIMEOUT)
    def preflight() -> str:
        return str(collapsed_step("preflight", template))

    lineage = JobLineage()

    @task(task_id="job", retries=0, execution_timeout=STEP_TIMEOUT, **pool_settings(family))
    def job() -> str:
        return str(collapsed_step("job", template, lineage.built))

    @task(task_id="evidence", retries=0, execution_timeout=CHECK_TIMEOUT)
    def evidence() -> Any:
        return collapsed_step("evidence", template)

    @task(task_id="gate", trigger_rule=TriggerRule.ALL_DONE, retries=0, execution_timeout=CHECK_TIMEOUT, outlets=[Asset(asset)] if asset else [])
    def gate() -> str:
        states = task_states((*CHAIN_TASKS, STABLE_DEPLOY_TASK) if deploys else CHAIN_TASKS)
        failures = [name for name, state in states.items() if state != "success"]
        if failures:
            raise RuntimeError(f"the job gate rejected the run: {', '.join(f'{name} {states[name]}' for name in failures)}")
        return "accepted"

    first, launched, found = preflight().operator, job().operator, evidence().operator
    lineage.forward_from(launched)
    first >> launched >> found
    before = build_stable_deploy() if deploys else found
    if deploys:
        found >> before
    last = gate().operator
    before >> last
    return last


def build_pipeline_start() -> Any:
    """Create ``start_pipeline`` behind the gate of ``ingestion_retry_dag`` and return its operator.

    The task starts the first DAG (``PIPELINE_DAG``) under the pipeline run ID of the ingestion run (``pipeline_<hex>``, also its Airflow run ID) from the
    bronze stage, because ingestion and its retry period are over. The last retry day of a scheduled period starts it whatever that day's own result was,
    because the files still missing then are carried over. A hand-started retry and a test capture root start none (a hand-started ingestion run starts
    none either: the first DAG runs ingestion itself). A start that fails (a paused or missing first DAG, a refused request) fails the task and so the DAG run,
    in plain sight: nothing else would start the later stages. The failure of a paused first DAG names this run to clear whole: its job tasks then join
    the launch on record and start nothing. A pipeline run that exists counts as started.

    The task is the last one of the DAG and runs after a failure too, and Airflow ends a DAG run by its last tasks, where a skipped one counts as
    success. So the task fails itself, after the handoff it owes, when the gate or a task before it did not succeed: a failed retry day never ends as a
    successful run.
    """

    @task(task_id="start_pipeline", trigger_rule=TriggerRule.ALL_DONE, retries=0, execution_timeout=CHECK_TIMEOUT)
    def start_pipeline() -> str:
        from airflow.sdk.exceptions import AirflowSkipException

        states = task_states((*CHAIN_TASKS, "gate"))
        failures = [f"{name} {state}" for name, state in states.items() if state != "success"]
        try:
            started = hand_over_to_pipeline()
        except AirflowSkipException:
            if not failures:
                raise
            started = "no pipeline run started"
        if failures:
            raise RuntimeError(f"the retry day failed ({', '.join(failures)}). Pipeline handoff: {started}")
        return started

    def hand_over_to_pipeline() -> str:
        from airflow.sdk.exceptions import AirflowSkipException

        context = get_current_context()
        params = context["params"]
        if params["capture_root"] != "raw/":
            raise AirflowSkipException("a test capture root is never read by bronze")
        original, day = resolve_retry(str(params["original_run"]), int(params["day"]), context)
        pipeline = pipeline_after_retry(original, day, context)
        if pipeline is None:
            raise AirflowSkipException("this run does not end an ingestion run's retry period, so it starts no pipeline run")
        if dag_is_paused(PIPELINE_DAG):
            again = to_clear((RETRY_DAG, context["ti"].run_id))
            raise RuntimeError(f"{PIPELINE_DAG} is paused, so the run {pipeline} would never start: activate it ({ACTIVATE}), then {again}")
        conf = {"run_id": pipeline, "mode": "real", "start_from": "bronze"}
        if create_dag_run(PIPELINE_DAG, pipeline, conf):
            return f"pipeline run {pipeline} started"
        record = dag_run(PIPELINE_DAG, pipeline)
        problem = conf_problem(conf, None if record is None else record["conf"], DAG_PARAM_DEFAULTS[PIPELINE_DAG])
        if problem is not None:
            raise RuntimeError(f"the pipeline run {pipeline} exists but was started with other settings than this retry day's, so it is not reused: {problem}")
        return f"pipeline run {pipeline} already exists"

    return start_pipeline().operator


def build_metadata_start() -> Any:
    """Create ``start_metadata`` and return its operator: the catalog start after a training run.

    The task creates ``metadata_ingest_dag`` under ``metadata_<hex>`` of the training run's base run, with the base run as the features run the catalog
    ingests, once the run's release passed. A hand-started run with no base run starts none. Six models and their types give one catalog run (the later starts
    find it, which counts as done). It creates the DAG run through the Airflow REST API with a bounded call. A trigger operator reports success by raising an
    exception, which this handler would swallow. An error of its own (a missing or paused catalog DAG, a refused request, no answer in time) is logged at
    error level and returned in the task result, never raised, so the training result does not depend on the catalog.
    """

    @task(task_id="start_metadata", retries=0, execution_timeout=CHECK_TIMEOUT)
    def start_metadata() -> str:
        from airflow.sdk.exceptions import AirflowSkipException

        params = get_current_context()["params"]
        base = str(params["base_run"])
        if not base:
            raise AirflowSkipException("a training run with no base run starts no catalog run")
        run = metadata_run_for_base(base)
        conf = {"run_id": run, "features_run": base, "mode": params["mode"]}
        try:
            created = create_dag_run("metadata_ingest_dag", run, conf)
            record = None if created else dag_run("metadata_ingest_dag", run)
            problem = None if created or record is None else conf_problem(conf, record["conf"], DAG_PARAM_DEFAULTS["metadata_ingest_dag"])
        except Exception as error:
            LOG.error("the catalog start for %s failed: %s: %s", run, type(error).__name__, error)
            return f"catalog start failed: {type(error).__name__}: {error}"
        if problem is not None:
            LOG.error("the catalog run %s exists but was started with other settings than this training run's: %s", run, problem)
            return f"catalog start refused: {run} exists but was started with other settings than this training run's: {problem}"
        return f"catalog start requested: {run} ({'created' if created else 'already exists'})"

    return start_metadata().operator


def research_request() -> SubmissionRequest:
    """The research DAG's request: its research run, with the form's closed parameters. A form that names the local lane is refused here, by name."""
    context = get_current_context()
    return step_request("research", context)


def build_research_tasks() -> Any:
    """Create ready, research, chain, close and gate for ``research_dag`` and return the gate operator.

    ``ready`` launches nothing: it ends skipped, not failed, until m1, m2, m4 and m6 each have a passed training launch on the base run in the launch store,
    and every task after it is then skipped too, so neither research nor promotion runs before m6 passed. Then it fails by name when the claim of any of the
    four launches records another scope than the request, or none (``research_scope_problem``), so no research run is bound to one model's types. Last it
    ends skipped, naming them, when the features run of any of the four sets on the base run records another base run, or none, as the base run it read
    (``publication_problems``, never the run ID). It reads nothing from Airflow run settings. ``research`` is the one-job step of the promote family (its
    preflight and launch run in the one task, joined by a retry). ``chain`` runs the forward steps of the promotion chain of each infection type that has
    a challenger, and ``close`` ends each chain by what is stored (``promotion_chain``): it runs after a failed or killed ``chain`` too, and is skipped
    unless ``research`` passed. It is the only task that Airflow retries, and only while a chain has not ended. Each of the two can launch the release,
    which is the features job and needs the whole job room, so each holds every pool slot. ``gate`` waits for the last attempt of ``close``, runs after a
    failure too and fails the DAG run unless the four passed, or every one was skipped.
    """

    @task(task_id="ready", retries=0, execution_timeout=CHECK_TIMEOUT)
    def ready() -> str:
        from airflow.sdk.exceptions import AirflowSkipException

        request = research_request()
        claims = launch_module().research_trained_claims(request)
        missing = [model for model, claim in claims.items() if claim is None]
        if missing:
            raise AirflowSkipException(f"research waits for a passed training run of {', '.join(missing)} on this base run")
        if problem := research_scope_problem(request.training or {}, claims):
            raise RuntimeError(problem)
        base = str((request.training or {})["base_run"])
        if unpublished := launch_module().publication_problems(base, RESEARCH_MODELS):
            raise AirflowSkipException(f"research does not start for base run {base}, which needs a new base run: {'; '.join(unpublished)}")
        return "ready"

    @task(task_id="research", retries=0, execution_timeout=STEP_TIMEOUT, **pool_settings("promote"))
    def research() -> str:
        request = research_request()
        context = get_current_context()
        steps = launch_module()
        steps.job_step(request, context, {})
        return str(steps.evidence_step(request, context, {})["run_id"])

    @task(task_id="chain", retries=0, execution_timeout=STEP_TIMEOUT, **pool_settings("features"))
    def chain() -> str:
        return str(launch_module().research_chain_step(research_request(), get_current_context()))

    @task(
        task_id="close",
        trigger_rule=TriggerRule.ALL_DONE,
        retries=CLOSE_RETRIES,
        retry_delay=CLOSE_RETRY_DELAY,
        execution_timeout=STEP_TIMEOUT,
        **pool_settings("features"),
    )
    def close() -> str:
        from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

        if task_states(("research",))["research"] != "success":
            raise AirflowSkipException("research did not pass, so there is no chain to close")
        steps = launch_module()
        try:
            return str(steps.research_close_step(research_request(), get_current_context()))
        except steps.ChainFailed as error:
            raise AirflowFailException(str(error)) from None

    @task(task_id="gate", trigger_rule=TriggerRule.ALL_DONE, retries=0, execution_timeout=CHECK_TIMEOUT)
    def gate() -> str:
        states = task_states(RESEARCH_TASKS)
        if all(state == "skipped" for state in states.values()):
            return "skipped"
        failures = [name for name, state in states.items() if state != "success"]
        if failures:
            raise RuntimeError(f"the research gate rejected the run: {', '.join(f'{name} {states[name]}' for name in failures)}")
        return "accepted"

    first, researched, chained, closed, last = ready().operator, research().operator, chain().operator, close().operator, gate().operator
    first >> researched >> chained >> closed >> last
    return last


def research_scope_problem(research: Mapping[str, Any], claims: Mapping[str, Mapping[str, Any] | None]) -> str | None:
    """Why research may not run for this request although the four models passed, read from the claims of their passed training launches on the base run
    (``promotion_chain.trained_claims``), the one authority for what trained: a model has no passed launch, or its claim does not record the scope this
    request needs of it (``claim_scope_problem`` against ``trained_scope``: the request's population, MLflow lane and sorted HAI types on the features run of
    the model's set on the request's base run). None when every claim records that scope. When the claims agree with each other and only the request
    differs, the message says to start a later attempt with the corrected request; otherwise the base needs a new base run. The message names run IDs,
    models and setting names, never setting values."""
    base = str(research["base_run"])
    problems = []
    for model, claim in claims.items():
        run = trained_run_id(base, model)
        if claim is None:
            problems.append(f"{model_label(model)}: the launch store holds no passed training launch of run {run}")
        elif problem := claim_scope_problem(model, run, claim, trained_scope(research, model)):
            problems.append(problem)
    if not problems:
        return None
    tail = (
        "The passed training launches agree with each other, so correct the research request to the scope their launch claims record. Do not clear this run, "
        "because it keeps its settings: stage the code of a later research attempt and start that attempt with the corrected request (--research-attempt)"
        if trained_scope_of(base, claims) is not None
        else "Research and promotion do not start for this base, which needs a new base run"
    )
    return (
        f"research_scope_differs: research compares {', '.join(model_label(model) for model in RESEARCH_MODELS)} on one scope, and the training launches on "
        f"{base} do not all record the scope of this request: {'; '.join(problems)}. {tail}"
    )


def trained_scope_of(base: str, claims: Mapping[str, Mapping[str, Any] | None]) -> dict[str, Any] | None:
    """The one scope that every claim records for its model on ``base`` (``trained_scope`` of one research request), or None when a model has no claim or the
    claims do not agree."""
    scopes = [None if claim is None else claim.get("scope") for claim in claims.values()]
    first = scopes[0] if scopes else None
    if first is None or set(first) != set(SCOPE_KEYS):
        return None
    research = sorted_types({"base_run": base, **{name: first[name] for name in ("population", "hai_types", "mlflow")}})
    agreed = all(not setting_differences(scope, trained_scope(research, model) or {}, SCOPE_KEYS) for model, scope in zip(claims, scopes, strict=True))
    return research if agreed else None


def claim_scope_problem(model: str, run: str, claim: Mapping[str, Any], wanted: Mapping[str, Any] | None) -> str | None:
    """Why the launch claim of ``model``'s training run ``run`` does not bind the scope ``wanted`` (``request_scope``), or None when it records that scope,
    compared as ``setting_differences`` compares one. A claim that records no scope, or one of other keys (written before claims named the base run and the
    features run), trained something unknown. The message names the model with its display name, the run and the names of the recorded settings that
    differ, never their values. Research readiness and the drift decision both judge a claim with this."""
    scope = claim.get("scope")
    if scope is None or set(scope) != set(SCOPE_KEYS):
        return f"{model_label(model)}: the launch of training run {run} records no scope, so what it trained is unknown"
    differs = list(SCOPE_KEYS) if wanted is None else setting_differences(scope, wanted, SCOPE_KEYS)
    if not differs:
        return None
    return f"{model_label(model)}: the launch of training run {run} records other settings ({', '.join(differs)})"


def task_states(task_ids: tuple[str, ...]) -> dict[str, str | None]:
    """Read this DAG run's named task states from Airflow's task-instance API."""
    ti = get_current_context()["ti"]
    found = ti.get_task_states(dag_id=ti.dag_id, task_ids=list(task_ids), run_ids=[ti.run_id])
    states = found.get(ti.run_id, {})
    return {name: states.get(name) for name in task_ids}


def features_run_coming(base_run: str, model: str) -> str | None:
    """Why the features run of ``model`` may still appear although Airflow holds none, or None when it will not: the features base run starts it with the
    ``model`` trigger task of its fan-out, so the run is coming while that task is open or done with its run not visible yet. A base with no such run or task
    selects no such model, and a trigger task that failed or was skipped starts nothing."""
    if dag_run(PIPELINE_STAGE_DAGS["features"], base_run) is None:
        return None
    name = features_trigger_task(model)
    trigger = task_outcome(PIPELINE_STAGE_DAGS["features"], base_run, name)
    if trigger == "running":
        return f"the {name} task of its base run {base_run} has not started it"
    return f"its features run is not visible yet after {name}" if trigger in STARTED else None


def open_drift_run(base_run: str) -> str | None:
    """The first drift run of a model on ``base_run`` that Airflow holds and that has not ended, or None when there is none."""
    for drift in (model_drift_run_id(model_features_run_id(base_run, model)) for model in MODELS):
        record = dag_run(DRIFT_DAG, drift)
        if record is not None and record["state"] not in ("success", "failed"):
            return drift
    return None


def alone_route_open(base_run: str, model: str) -> str | None:
    """Why ``model``, which trains alone, may still launch a training of ``base_run``, or None once it cannot: the base has no features run of the model and
    none is coming (it is not selected, or its trigger task failed or was skipped) or that run failed, its drift run was never started, or no training run came
    of the drift runs, or the launch task of its training run ended in any way (or the run ended without one). When the trigger of the model's own drift run
    ran for no request, the drift run of another model can still start its training, unless the decision says that no type trains or that it is over."""
    features = model_features_run_id(base_run, model)
    record = dag_run(next(dag for dag, name in FEATURE_DAGS.items() if name == model), features)
    if record is None:
        return features_run_coming(base_run, model)
    if record["state"] == "failed":
        return None
    if record["state"] != "success":
        return f"its features run {features} is {record['state']}"
    drift = model_drift_run_id(features)
    if dag_run(DRIFT_DAG, drift) is None:
        return None
    trigger = task_outcome(DRIFT_DAG, drift, "trigger_training")
    if trigger in (None, "running"):
        return f"its drift run {drift} has not decided on its training"
    training = model_training_run_id(drift, model)
    decision = drift_decision(drift) if trigger == "skipped" else None
    unsettled = decision is not None and decision["outcome"] != "over" and not decision["quiet"]
    asker = open_drift_run(base_run) if unsettled else None  # read before the training run, which its trigger can create between the two reads
    record = dag_run("training_dag", training)
    if record is None:
        coming = f"the drift run {asker} can still start its training" if asker else None
        return f"its training run {training} is not visible yet" if trigger in STARTED else coming
    slot = next(slot for slot, models in training_slots().items() if model in models)
    if task_outcome("training_dag", training, launch_task(slot)) in (None, "running") and record["state"] not in ("success", "failed"):
        return f"its training run {training} has not ended its launch"
    return None


def alone_models_launched() -> bool:
    """Whether this training run may choose its slot: yes for a hand-started run, a run with no base run and a run of a model that trains alone. A run that a
    drift run started waits while a model of the alone slot may still launch a training of the same base, so that model launches first."""
    params = get_current_context()["params"]
    base, model, alone = str(params["base_run"]), params["model"], training_slots()["alone"]
    if not base or not str(params["trigger"]).startswith("drift:") or model in alone:
        return True
    waiting = {first: why for first in alone if (why := alone_route_open(base, first)) is not None}
    for first, why in waiting.items():
        LOG.info("%s waits for %s to launch its training first: %s", model_label(model), model_label(first), why)
    return not waiting


def build_alone_wait() -> Any:
    """Create ``await_alone``, a reschedule-mode sensor outside the host pool that waits, up to ``ALONE_WAIT_LIMIT``, until ``alone_models_launched``."""
    from airflow.providers.standard.sensors.python import PythonSensor  # imported here: only the training DAG waits

    models = ", ".join(model_label(model) for model in training_slots()["alone"])
    return PythonSensor(
        task_id=AWAIT_ALONE_TASK,
        task_display_name=f"Wait for {models} to launch first",
        python_callable=alone_models_launched,
        mode="reschedule",
        poke_interval=ALONE_POLL.total_seconds(),
        timeout=ALONE_WAIT_LIMIT.total_seconds(),
        retries=0,
    )


def build_slot_launches(step: str) -> tuple[Any, list[Any]]:
    """Create ``choose_slot``, which picks the launch task of the run's model, and one launch task for each training slot, which runs the job's launch step in
    the host pool. Return the choice and the launch tasks."""
    from airflow.providers.standard.operators.python import BranchPythonOperator  # imported here: only the training DAG branches

    def choose_slot() -> str:
        model = get_current_context()["params"]["model"]
        return next(launch_task(slot) for slot, models in training_slots().items() if model in models)

    choice = BranchPythonOperator(task_id=CHOOSE_SLOT_TASK, python_callable=choose_slot, retries=0, execution_timeout=CHECK_TIMEOUT)

    def launch(slot: str) -> Any:
        shown = f"Launch slot {slot}: {', '.join(model_label(model) for model in training_slots()[slot])}"

        @task(task_id=launch_task(slot), task_display_name=shown, retries=0, execution_timeout=STEP_TIMEOUT, **launch_settings(slot))
        def run() -> str:
            return run_step(step)

        return run().operator

    launches = [launch(slot) for slot in TRAINING_SLOTS]
    for node in launches:
        choice >> node
    return choice, launches


def build_tasks(work_steps: tuple[str, ...], family: str) -> Any:
    """Create the training work chain, an always-run catalog release and a failure-preserving release leaf, and return the release operator. The job of the
    chain is launched by the launch task of the run's slot (``build_slot_launches``), which alone takes the host pool, once ``await_alone`` lets the run choose
    it; the job's first step and its later steps join that launch, so they launch nothing and hold no host slot."""

    def step(name: str, rule: TriggerRule = TriggerRule.ALL_SUCCESS) -> Any:
        outlets = [Asset(ASSETS[name])] if name in ASSETS else []

        @task(task_id=name, trigger_rule=rule, retries=0, execution_timeout=STEP_TIMEOUT, outlets=outlets)
        def run() -> str:
            return run_step(name)

        return run().operator

    work: list[Any] = []
    for name in work_steps:
        if name != LAUNCH_STEP:
            node = step(name)
            if work:
                work[-1] >> node
        else:
            wait = build_alone_wait()
            work[-1] >> wait
            choice, launches = build_slot_launches(name)
            wait >> choice
            node = step(name, TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
            for launched in launches:
                launched >> node
        work.append(node)
    catalog_release = step("catalog_release", TriggerRule.ALL_DONE)
    for operation in work:
        operation >> catalog_release
    predecessors = (*work_steps, "catalog_release")

    @task(task_id="final_gate", trigger_rule=TriggerRule.ALL_DONE, retries=0, execution_timeout=STEP_TIMEOUT)
    def final_gate() -> str:
        states = task_states(predecessors)
        failures = [name for name, state in states.items() if state != "success"]
        verdict = "rejected" if failures else "accepted"
        run_step(f"{family}_final_gate_{verdict}")
        if failures:
            LOG.warning("Pipeline gate rejected tasks: %s", ", ".join(failures))
        return verdict

    @task(task_id="release_run", trigger_rule=TriggerRule.ALL_DONE, retries=0, execution_timeout=STEP_TIMEOUT)
    def release_run() -> str:
        state = task_states(("final_gate",))["final_gate"]
        verdict = get_current_context()["ti"].xcom_pull(task_ids="final_gate") if state == "success" else None
        accepted = state == "success" and verdict == "accepted"
        run_step("release_accepted" if accepted else "release_rejected")
        if not accepted:
            raise RuntimeError("The pipeline failed its final gate; its lock and recovery inputs are retained")
        return "released"

    gate = final_gate().operator
    release = release_run().operator
    for operation in [*work, catalog_release]:
        operation >> gate
    gate >> release
    return release
