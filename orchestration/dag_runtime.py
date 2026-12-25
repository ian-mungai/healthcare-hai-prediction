"""Build manual pipeline tasks that launch their jobs through the direct ECS launch library and retain failed runs.

A DAG of one job is one chain of four tasks (``build_job_chain``): ``preflight`` (the gates, no launch), ``job`` (the one ECS task of the job, in the
launch pool), ``evidence`` (the durable launch record says the job and its acceptance checks passed) and ``gate`` (runs after a failure too, fails the DAG
run unless the three passed and carries the asset event). The training DAG still has one task per step (``build_tasks``): ``run_step`` runs
a task's fixed template through ``orchestration/airflow_steps.py``, where a job step launches or joins its job's one ECS task and a control step (acquire,
seal, release, the gates) launches nothing. The training job is launched by the launch task of the run's slot, which alone takes the host pool, so two
trainings run side by side (``build_slot_launches``).
There is no other path: the DAGs hold no broker client.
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
from datetime import timedelta
from functools import partial
from pathlib import Path
from typing import Any

from airflow.sdk import Asset, TriggerRule, get_current_context, task

from orchestration.ingestion_schedule import RETRY_KIND, pipeline_after_retry, resolve_kind, resolve_retry, resolve_run_id, retry_run_id
from orchestration.interface import SubmissionRequest
from orchestration.training_contract import (
    AWAIT_ALONE_TASK,
    CHOOSE_SLOT_TASK,
    DAG_PARAM_DEFAULTS,
    DAGS,
    FEATURE_DAGS,
    LAUNCH_LANES,
    LAUNCH_STEP,
    MODELS,
    PIPELINE_DAG,
    PIPELINE_STAGE_DAGS,
    RESEARCH_MODELS,
    SCOPE_KEYS,
    TRAINING_SLOTS,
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
SERVING_SELECTIONS = {"serve_deploy": "research_run"}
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
RESEARCH_TASKS = ("ready", "research", "chain")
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
CLOCK: Callable[[], float] = time.monotonic
SLEEP: Callable[[float], None] = time.sleep


class ChildRunFailed(RuntimeError):
    """A DAG run that a pipeline waits for failed, is paused, never appeared or did not end in time: the message names the DAG, the run and the cause."""


class LimitReached(Exception):
    """The limit of a wait passed before its next API call, so the call was not made."""


class ApiUnavailable(RuntimeError):
    """The Airflow API answered with a server error, which says nothing about what was asked: a later identical call can succeed."""


# A call with no answer, a cut one or a server error. Any other answer that cannot be used is a wrong answer, and no wait outlives it.
READ_FAILED = (OSError, http.client.HTTPException, ApiUnavailable)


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
    be safe to repeat. More than ``READ_FAILURES`` failures in a row, or one at the deadline, end the wait. A wrong answer ends it at once. A step that checks
    the deadline itself before a call raises ``LimitReached``, which names the failure before it when there was one."""
    failures, cause = 0, ""
    while True:
        try:
            return step()
        except READ_FAILED as error:
            failures += 1
            cause = f"the Airflow API could not be read {failures} times in a row ({type(error).__name__}: {error})"
            if failures > READ_FAILURES or CLOCK() >= deadline:
                raise ChildRunFailed(cause) from None
        except LimitReached:
            if cause:
                raise ChildRunFailed(cause) from None
            raise
        LOG.warning("%s: the wait goes on", cause)
        SLEEP(POLL_SECONDS)


def create_dag_run(dag_id: str, dag_run_id_value: str, conf: dict[str, str]) -> bool:
    """Create a manual DAG run through the Airflow 3 REST API. Return True when it was created and False when it already existed. Any other answer raises."""
    status, _ = airflow_call("POST", f"/api/v2/dags/{dag_id}/dagRuns", {"dag_run_id": dag_run_id_value, "conf": conf, "logical_date": None})
    if status == 409:
        return False
    if status not in (200, 201):
        raise unusable(status, f"the trigger of {dag_id}")
    return True


def dag_run(dag_id: str, run_id: str) -> dict[str, Any] | None:
    """The record of a DAG run (its state and the settings it was started with), or None when Airflow holds no such run. A record of another run raises."""
    status, answer = airflow_call("GET", f"/api/v2/dags/{dag_id}/dagRuns/{run_id}")
    if status == 404:
        return None
    if status != 200 or not isinstance(answer, dict) or not isinstance(answer.get("state"), str):
        raise unusable(status, f"the read of {dag_id} run {run_id}")
    if answer.get("dag_id", dag_id) != dag_id or answer.get("dag_run_id", run_id) != run_id:
        raise RuntimeError(f"the Airflow API answered with the run {answer.get('dag_id')} {answer.get('dag_run_id')} to the read of {dag_id} run {run_id}")
    return answer


def dag_run_state(dag_id: str, run_id: str) -> str | None:
    """The state of a DAG run (``queued``, ``running``, ``success`` or ``failed``), or None when Airflow holds no such run."""
    record = dag_run(dag_id, run_id)
    return None if record is None else str(record["state"])


# When OpenLineage is active, a TriggerDagRunOperator can add this setting to the conf of the run it starts (apache-airflow-providers-standard 1.21.0,
# ``openlineage_inject_parent_info``, on by default): the parent run's lineage facets and nothing else. It is for lineage only and no DAG reads it as a setting.
LINEAGE_CONF_KEY = "openlineage"


def conf_problem(expected: Mapping[str, Any], found: Any, defaults: Mapping[str, Any] | None = None, free: Collection[str] = ()) -> str | None:
    """Every way the settings a run was started with (``found``, as Airflow stores them: only what was named) differ from the settings it would have been
    started with (``expected``), or None when they are the same. A parameter the form defaults takes its default when neither names it, so a run started by
    hand with the defaults left out is the same run. A parameter that is not in ``expected`` and not defaulted, and a parameter that ``expected`` names and the
    run lacks, are differences too. ``free`` parameters are not compared: their values come from data the caller does not read, and the form checks them.
    The provider's lineage setting (``LINEAGE_CONF_KEY``) is not compared either: runs that a trigger task started carry it. Every other one is compared, the
    HAI types as sorted lists, so the same types in another order are the same settings."""
    named = found if isinstance(found, dict) else {}
    wanted, seen = sorted_types({**(defaults or {}), **expected}), sorted_types({**(defaults or {}), **named})
    problems = []
    for name in sorted(set(wanted) | set(seen)):
        if name in free or name == LINEAGE_CONF_KEY:
            continue
        if name not in seen:
            problems.append(f"{name}: expected {wanted[name]!r}, found none")
        elif name not in wanted:
            problems.append(f"{name}: expected none (the pipeline sets no such parameter), found {seen[name]!r}")
        elif seen[name] != wanted[name]:
            problems.append(f"{name}: expected {wanted[name]!r}, found {seen[name]!r}")
    return "; ".join(problems) or None


def dag_is_paused(dag_id: str) -> bool:
    """Whether the DAG is paused. A DAG that Airflow does not hold (not parsed, or removed) raises: it is neither paused nor active."""
    status, answer = airflow_call("GET", f"/api/v2/dags/{dag_id}")
    if status == 404:
        raise RuntimeError(f"{dag_id} is not registered in Airflow (its file is not parsed or was removed)")
    if status != 200 or not isinstance(answer, dict) or not isinstance(answer.get("is_paused"), bool):
        raise unusable(status, f"the read of {dag_id}")
    return bool(answer["is_paused"])


OPEN_TASK_STATES = frozenset({"queued", "running", "scheduled", "deferred", "up_for_retry", "up_for_reschedule", "restarting"})


def task_instances(dag_id: str, run_id: str, task_id: str) -> list[dict[str, Any]]:
    """The task instances of one task of a DAG run (a mapped task has one for each mapped request). An incomplete or refused listing raises."""
    status, answer = airflow_call("GET", f"/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances?limit=100")
    rows = answer.get("task_instances") if isinstance(answer, dict) else None
    total = answer.get("total_entries") if isinstance(answer, dict) else None
    usable = status == 200 and isinstance(total, int) and not isinstance(total, bool)
    if not usable or not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise unusable(status, f"the task list of {dag_id} run {run_id}")
    if total != len(rows):
        raise RuntimeError(f"the task list of {dag_id} run {run_id} is incomplete: {len(rows)} of {total}")
    return [row for row in rows if row.get("task_id") == task_id]


def skipped_indexes(rows: Sequence[Mapping[str, Any]], dag_id: str, run_id: str, task_id: str) -> list[int]:
    """The map indexes of the skipped instances in ``rows``. One that does not give its map index raises: a duplicate trigger could not be told from none."""
    indexes = [row.get("map_index") for row in rows if row.get("state") == "skipped"]
    if any(not isinstance(index, int) or isinstance(index, bool) for index in indexes):
        raise RuntimeError(
            f"the task list of {dag_id} run {run_id} does not give the map index of a skipped {task_id}: a duplicate trigger cannot be told from none"
        )
    return [index for index in indexes if isinstance(index, int)]


def triggered_requests(drift_run: str, check: Callable[[], None]) -> dict[str, dict[str, Any]]:
    """The settings of each training run that the ``trigger_training`` task of a drift run created, or found already there, by run ID. The task is mapped
    over the requests that ``decide`` returned, so an instance that succeeded, or was skipped with a map index of 0 or more (a duplicate), names the request at
    that index. A drift run whose ``decide`` failed, or that mapped no request, has none and its return value is not read. A return value that cannot be read
    or does not hold the request of an instance raises, so no run is followed unchecked. ``check`` runs before the second call and may end the read."""
    rows = task_instances(DRIFT_DAG, drift_run, "trigger_training")
    done = [int(row["map_index"]) for row in rows if row.get("state") == "success" and isinstance(row.get("map_index"), int)]
    indexes = sorted(index for index in (*done, *skipped_indexes(rows, DRIFT_DAG, drift_run, "trigger_training")) if index >= 0)
    if not indexes:
        return {}
    name = f"the return value of decide in {DRIFT_DAG} run {drift_run}"
    check()
    status, answer = airflow_call("GET", f"/api/v2/dags/{DRIFT_DAG}/dagRuns/{drift_run}/taskInstances/decide/xcomEntries/return_value")
    if status != 200 or not isinstance(answer, dict):
        raise unusable(status, f"the read of {name}")
    requests = answer.get("value")
    try:
        requests = json.loads(requests) if isinstance(requests, str) else requests
        if not isinstance(requests, list):
            raise TypeError("the value is not a list of requests")
        found = {str(requests[index]["trigger_run_id"]): dict(requests[index]["conf"]) for index in indexes}
        if not all(isinstance(conf.get("hai_types"), list) for conf in found.values()):
            raise ValueError("a request names no HAI types")
    except (ValueError, KeyError, IndexError, TypeError) as error:
        raise RuntimeError(f"{name} does not hold the training requests of its triggers ({type(error).__name__})") from None
    return found


def task_outcome(dag_id: str, run_id: str, task_id: str) -> str | None:
    """What a task of a DAG run did, from its task instances (a mapped task has one for each mapped request): ``failed`` when any failed, ``running`` while
    any is open, ``success`` when any succeeded and none failed. Otherwise every instance was skipped, and the map index says why: a mapped request that
    was skipped (map index 0 or more) is a trigger that found its child run already there (``skip_when_already_exists``), so ``duplicate``; the one
    instance of a task that mapped no request (map index -1) is ``skipped``. None when the run has no such task. An incomplete listing, or a skipped
    instance that does not give its map index, raises."""
    mine = task_instances(dag_id, run_id, task_id)
    states = [row.get("state") for row in mine]
    if not states:
        return None
    if any(state in ("failed", "upstream_failed") for state in states):
        return "failed"
    if any(state is None or state in OPEN_TASK_STATES for state in states):
        return "running"
    if "success" in states:
        return "success"
    return "duplicate" if any(index >= 0 for index in skipped_indexes(mine, dag_id, run_id, task_id)) else "skipped"


def require_active(dag_ids: Sequence[str]) -> str:
    """Refuse unless every DAG is registered and not paused, and name each one that is not: a run created under a paused DAG waits for ever."""
    problems = []
    for dag_id in dag_ids:
        try:
            if dag_is_paused(dag_id):
                problems.append(f"{dag_id} is paused")
        except RuntimeError as error:
            problems.append(str(error))
    if problems:
        raise ChildRunFailed("the pipeline cannot run: " + "; ".join(problems) + ". Activate them: trigger_dag --dag pipeline_dag unpauses the whole inventory")
    return f"{len(dag_ids)} DAGs are registered and active"


def join_child(dag_id: str, run_id: str, conf: dict[str, str], limit: timedelta) -> str:
    """Start one child DAG run and wait for its own outcome, or join the run that already exists under the same ID: the one place a pipeline waits for a stage.

    A run that exists is joined only when it was started with the settings this pipeline would start it with (``conf``, the form's defaults filled in): another
    logical run, producer run, mode or other parameter fails here, naming the DAG, the run, the parameter and both values, before any wait. A run that exists is
    never created again, reset or cleared. A run that succeeded is adopted, a running one is waited for and a failed one fails here, so the pipeline never goes
    on past a failed stage. A paused DAG fails at once (its run would never start). A failed API call does not end the wait (``patient``): a creation whose
    answer was lost finds its own run when it is asked for again. The wait ends at ``limit``.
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
            problem = conf_problem(conf, record.get("conf"), DAG_PARAM_DEFAULTS.get(dag_id))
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


class ModelRoute:
    """One model's route after the features base: its features run, the drift run it starts, the training run the drift gate may start and, for a model research
    waits for (``RESEARCH_MODELS``), the research run that training starts. Each run is created by the DAG before it, so a route only reads them. Those
    models are the drift training group and train together: the drift run that finds all four passed starts the four training runs, so a group route waits for
    the other group routes' drift runs (``peers``) before it says whether it has a training run. A route follows a training run only when a trigger of one of
    those drift runs created it or found it there, and holds it to the HAI types that ``decide`` asked for; the research run is held to the same types. A drift
    run that fails after its drift check passed can still have started training runs, by its own triggers that succeeded or by another group drift run: the
    route then follows its own and ends failed. When no trigger created or found it (a failed ``decide`` triggers nothing), the route fails at once, and a run
    that exists under its ID is not followed."""

    def __init__(self, model: str, base_run: str, deadline: float) -> None:
        self.model = model
        self.deadline = deadline
        self.step = "features"
        self.dag = next(dag for dag, name in FEATURE_DAGS.items() if name == model)
        self.run = model_features_run_id(base_run, model)
        self.outcome: str | None = None
        self.detail = ""
        self.missing = 0.0  # the seconds for which reads found no such run
        self.missed: float | None = None  # when the last read found no such run
        self.base = base_run
        self.checked: str | None = None
        self.peers: Sequence[ModelRoute] = (self,)  # the routes whose drift runs can start this route's training run
        self.passed = False  # this route's drift check passed and its drift run ended
        self.drift_failure = ""  # why this route's drift run failed; from ``passed`` on, why it failed although its drift check passed
        self.cause = ""  # the models whose drift runs failed behind a training run that is still followed; the route then ends failed
        self.started: str | None = None  # what the trigger_training task of this route's drift run did
        self.drift_run_id = ""
        self.asked: dict[str, dict[str, Any]] = {}  # the training runs that the triggers of this route's drift run created or found, with the asked settings
        self.types: list[list[str]] = []  # the HAI types that the triggers asked this route's training run for: it and its research run must hold them

    def finish(self, outcome: str, detail: str) -> None:
        if self.cause:
            outcome, detail = "failed", f"{detail}; {self.cause}"
        self.outcome, self.detail = outcome, f"{self.model} {self.step}: {detail}"

    def move(self, step: str, dag: str, run: str) -> None:
        self.step, self.dag, self.run, self.missing, self.missed = step, dag, run, 0.0, None

    def in_time(self) -> None:
        """Called before every API call of the route: no call starts once the wait's limit has passed."""
        if CLOCK() >= self.deadline:
            raise LimitReached

    def outcome_of(self, task_id: str) -> str | None:
        """``task_outcome`` of a task of the run this route waits for."""
        self.in_time()
        return task_outcome(self.dag, self.run, task_id)

    def never_created(self) -> bool:
        """Whether the run has been missing for ``CREATION_GRACE``, after a read that did not find it. The time between two such reads counts as it passed, but
        as two polls at most: an outage of the API between them says nothing about the run."""
        now = CLOCK()
        if self.missed is not None:
            self.missing += min(now - self.missed, 2 * POLL_SECONDS)
        self.missed = now
        return self.missing >= CREATION_GRACE.total_seconds()

    def advance(self) -> None:
        """Read the run this route waits for once, check once that it was started with the settings the DAG before it gives it, and go on to the next run
        when it succeeded. An API call that fails, or that the limit of the wait forbids, leaves the route as it was, or at a point from which the same call
        goes on, so the step can be repeated."""
        if self.step == "drift" and self.passed:
            self.after_drift()
            return
        self.in_time()
        record = dag_run(self.dag, self.run)
        if record is None:
            if self.never_created():
                self.finish("failed", f"run {self.run} of {self.dag} was never created")
            return
        if self.checked != self.run:
            problem = self.settings_problem(record.get("conf"))
            if problem is not None:
                self.finish("failed", f"run {self.run} of {self.dag} was started with other settings than its route's: {problem}")
                return
            self.checked = self.run
        state = str(record["state"])
        if self.step == "drift":  # kept before the reads that follow, which the limit of the wait can forbid
            self.drift_failure = f"drift run {self.run} failed" if state == "failed" else ""
        if state == "failed" and self.step == "drift" and self.outcome_of("drift_run") == "success":
            self.end_of_drift(f"drift run {self.run} failed after its drift check passed")
        elif state == "failed":
            self.finish("failed", self.drift_failure if self.step == "drift" else f"run {self.run} of {self.dag} failed")
        elif state == "success":
            self.after_success()

    def settings_problem(self, found: Any) -> str | None:
        """How the settings of the run this route waits for differ from its route's. The HAI types of a training or research run come from the drift gate, so
        they are compared with the types that the triggers asked for."""
        fixed, free = route_run_conf(self.step, self.base, self.model)
        defaults = DAG_PARAM_DEFAULTS.get(self.dag)
        if "hai_types" not in free:
            return conf_problem(fixed, found, defaults, free)
        problems = [conf_problem({**fixed, "hai_types": types}, found, defaults) for types in self.types]
        return next((problem for problem in problems if problem is not None), None)

    def end_of_drift(self, failure: str = "") -> None:
        """Take in what the ended drift run started; ``failure`` says why it failed although its drift check passed. Every read comes before the first change
        of the route."""
        started = self.outcome_of("trigger_training")
        self.in_time()
        asked = triggered_requests(self.run, self.in_time)
        if failure:
            if self.outcome_of("decide") == "failed":
                failure += ": its decide task failed, so it triggered nothing (the decide task log names the cause)"
            failure += f" (trigger_training is {started})"
        self.passed, self.drift_run_id, self.started, self.asked, self.drift_failure = True, self.run, started, asked, failure
        self.after_drift()

    def after_success(self) -> None:
        if self.step == "features":
            self.move("drift", DRIFT_DAG, model_drift_run_id(self.run))
        elif self.step == "drift":
            self.end_of_drift()
        elif self.step == "training":
            started = self.outcome_of("trigger_research")
            if started in STARTED:
                self.move("research", RESEARCH_DAG, research_dag_run_id(self.run))
            elif started == "skipped":
                self.finish("done", "the model starts no research")
            else:
                self.finish("failed", f"training run {self.run} did not say whether it started research (trigger_research is {started})")
        else:
            self.finish("done", "researched")

    def after_drift(self) -> None:
        """Once the drift runs of every route in ``peers`` ended with their checks passed: go on to this route's training run when any of them started training,
        else end. A drift run of a peer whose check did not pass holds this route's training. When one of the runs failed after its check passed, which runs
        exist is final once they all ended: follow this route's training run if it exists."""
        for peer in self.peers:
            if not peer.passed:
                if peer.outcome == "failed":
                    held = ", ".join(item.model for item in self.peers)
                    self.finish(
                        "failed",
                        f"{peer.model} did not pass its drift check, so none of {held} trains; a later drift attempt starts no training, "
                        "so they need a new base run",
                    )
                return
        models = ", ".join(peer.model for peer in self.peers if peer.drift_failure)
        failures = f"a drift run that decides on it failed ({models})" if models else ""
        training = model_training_run_id(self.drift_run_id, self.model)
        asked = [peer.asked[training]["hai_types"] for peer in self.peers if training in peer.asked]
        if asked:
            self.types, self.cause = asked, failures
            self.move("training", "training_dag", training)
            return
        unclear = [peer for peer in self.peers if peer.started not in (*STARTED, "skipped")]
        if failures:
            self.finish("failed", f"no training run {training} was created or found by a trigger of the drift runs, so none is followed; {failures}")
        elif unclear:
            self.finish("failed", f"drift run {unclear[0].drift_run_id} did not say whether it started training (trigger_training is {unclear[0].started})")
        elif any(peer.started in STARTED for peer in self.peers):
            self.finish("failed", f"a drift run started training, but none of its triggers asked for the training run {training}")
        else:
            self.finish("done", "the drift gate trained no type, so no training run exists")


def routes_failed(cause: str, routes: Sequence[ModelRoute]) -> ChildRunFailed:
    """The error of every end of the routes' wait but a success: the ``cause`` of the end, the routes that are still open, with the run each waits for, and the
    failures: the routes that had failed and every drift run failure that a route read and no failed route already names. Such a route can be open, or have
    ended for the failure of another one."""
    still = [f"{route.model} ({route.step} run {route.run} of {route.dag})" for route in routes if route.outcome is None]
    ended = [route.detail for route in routes if route.outcome == "failed"]
    carried = [route.drift_failure for route in routes if route.drift_failure and not any(route.drift_failure in detail for detail in ended)]
    found = dict.fromkeys((*ended, *carried))
    running = f"; open routes: {', '.join(still)}" if still else ""
    return ChildRunFailed(f"{cause}{running}" + (f"; failures so far: {'; '.join(found)}" if found else ""))


def join_model_routes(base_run: str, limit: timedelta) -> str:
    """Wait for every model's route after the features base to end, in one task (so one executor slot), and fail when any route failed.

    The routes run side by side, so all of them are followed until each has ended: a failed route is reported with the others' outcomes, and no route is left
    running when the pipeline ends. A run that a route needs and that never appears, or a route that does not end by ``limit``, fails. A model whose drift gate
    trained no type has no training run, and a model research does not wait for has no research run: those routes end there, and that is a success. A drift run
    that failed after its check passed fails the routes it touches once the training runs that its triggers or a peer's triggers created or found for them
    ended, and at once when there are none. A failed API call does not end the wait (``patient``). The error of a wait that ends at ``limit``, because the API
    stayed away, because of a wrong answer or by an unexpected error names the open routes, the routes that failed and the drift runs that failed
    (``routes_failed``), and keeps the error behind it. No API call starts after ``limit``, so the wait ends at most one poll and one call past it. The
    catalog run is not part of a route.
    """
    deadline = CLOCK() + limit.total_seconds()
    routes = [ModelRoute(model, base_run, deadline) for model in MODELS]
    together = [route for route in routes if route.model in RESEARCH_MODELS]
    for route in together:
        route.peers = together
    while True:
        for route in routes:
            if route.outcome is None:
                try:
                    patient(deadline, route.advance)
                except LimitReached:
                    continue
                except Exception as error:  # the API stayed away, gave a wrong answer or gave one of a form that no reader expects
                    cause = str(error) if type(error) in (ChildRunFailed, RuntimeError) else f"{type(error).__name__}: {error}"
                    raise routes_failed(cause, routes) from error
        if all(route.outcome is not None for route in routes):
            break
        if CLOCK() >= deadline:
            raise routes_failed(f"the model routes are still running after {limit}", routes)
        SLEEP(POLL_SECONDS)
    if any(route.outcome == "failed" for route in routes):
        raise routes_failed("a model route failed", routes)
    return "; ".join(route.detail for route in routes)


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
    elif instance.dag_id == SERVING_DAG:
        training = serving_parameters_for({name: params[name] for name in ("hai_type", "deploy_mode")})  # a closed request: no version and no share
    elif instance.dag_id in DAGS:
        names = (
            ("features_run", "population", "hai_types", "trigger", "mlflow", "model")
            if instance.dag_id == "training_dag"
            else ("hai_type", "model_version", "mlflow")
        )
        raw = {name: params[name] for name in names}
        if instance.dag_id == "model_promotion_dag":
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

    def get_openlineage_facets_on_complete(self, task_instance: Any) -> Any:
        return None if self.launch is None else self.launch.get_openlineage_facets_on_complete(task_instance)

    def get_openlineage_facets_on_failure(self, task_instance: Any) -> Any:
        return None if self.launch is None else self.launch.get_openlineage_facets_on_failure(task_instance)


def build_job_chain(template: str, asset: str | None = None, family: str | None = None) -> Any:
    """Create preflight, job, evidence and gate for the job that ``template`` names and return the gate operator. The gate carries ``asset``. ``family`` is
    the host family the DAG launches in when it is not the job's own (a model set's); it sets the slots of the job task."""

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
        states = task_states(CHAIN_TASKS)
        failures = [name for name, state in states.items() if state != "success"]
        if failures:
            raise RuntimeError(f"the job gate rejected the run: {', '.join(f'{name} {states[name]}' for name in failures)}")
        return "accepted"

    first, launched, found, last = preflight().operator, job().operator, evidence().operator, gate().operator
    launched.get_openlineage_facets_on_complete = lineage.get_openlineage_facets_on_complete
    launched.get_openlineage_facets_on_failure = lineage.get_openlineage_facets_on_failure
    first >> launched >> found >> last
    return last


def build_pipeline_start() -> Any:
    """Create ``start_pipeline`` behind the gate of ``ingestion_retry_dag`` and return its operator.

    The task starts the first DAG (``PIPELINE_DAG``) under the pipeline run ID of the ingestion run (``pipeline_<hex>``, also its Airflow run ID) from the
    bronze stage, because ingestion and its retry period are over. The last retry day of a scheduled period starts it whatever that day's own result was,
    because the files still missing then are carried over. A hand-started retry and a test capture root start none (a hand-started ingestion run starts
    none either: the first DAG runs ingestion itself). A start that fails (a paused or missing first DAG, a refused request) fails the task and so the DAG run,
    in plain sight: nothing else would start the later stages. A pipeline run that exists counts as started.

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
            raise RuntimeError(f"{PIPELINE_DAG} is paused, so the run {pipeline} would never start: activate it (trigger_dag --dag {PIPELINE_DAG} does)")
        conf = {"run_id": pipeline, "mode": "real", "start_from": "bronze"}
        if create_dag_run(PIPELINE_DAG, pipeline, conf):
            return f"pipeline run {pipeline} started"
        record = dag_run(PIPELINE_DAG, pipeline)
        problem = conf_problem(conf, None if record is None else record.get("conf"), DAG_PARAM_DEFAULTS[PIPELINE_DAG])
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
            problem = None if created or record is None else conf_problem(conf, record.get("conf"), DAG_PARAM_DEFAULTS["metadata_ingest_dag"])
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
    """Create ready, research, chain and gate for ``research_dag`` and return the gate operator.

    ``ready`` launches nothing: it ends skipped, not failed, until m1, m2, m4 and m6 each have a passed training launch on the base run in the launch store,
    and every task after it is then skipped too, so neither research nor promotion runs before m6 passed. Then it fails by name when the claim of any of the
    four launches records another scope than the request, or none (``research_scope_problem``), so no research run is bound to one model's types. Last it
    ends skipped, naming them, when the features run of any of the four sets on the base run records another base run, or none, as the base run it read
    (``publication_problems``, never the run ID). It reads nothing from Airflow run settings. ``research`` is the one-job step of the promote family (its
    preflight and launch run in the one task, joined by a retry). ``chain`` runs the promotion chain of each infection type that has a challenger
    (``promotion_chain``). Its release step launches the features job, which needs the whole job room, so the chain holds every pool slot. ``gate`` runs
    after a failure too and fails the DAG run unless the three passed, or every one was skipped.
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

    @task(task_id="gate", trigger_rule=TriggerRule.ALL_DONE, retries=0, execution_timeout=CHECK_TIMEOUT)
    def gate() -> str:
        states = task_states(RESEARCH_TASKS)
        if all(state == "skipped" for state in states.values()):
            return "skipped"
        failures = [name for name, state in states.items() if state != "success"]
        if failures:
            raise RuntimeError(f"the research gate rejected the run: {', '.join(f'{name} {states[name]}' for name in failures)}")
        return "accepted"

    first, researched, chained, last = ready().operator, research().operator, chain().operator, gate().operator
    first >> researched >> chained >> last
    return last


def research_scope_problem(research: Mapping[str, Any], claims: Mapping[str, Mapping[str, Any] | None]) -> str | None:
    """Why research may not run for this request although the four models passed, read from the claims of their passed training launches on the base run
    (``promotion_chain.trained_claims``), the one authority for what trained: a model has no passed launch, or its claim does not record the scope this
    request needs of it (``claim_scope_problem`` against ``trained_scope``: the request's population, MLflow lane and sorted HAI types on the features run of
    the model's set on the request's base run). None when every claim records that scope. When the claims agree with each other and only the request
    differs, the message says to correct the request; otherwise the base needs a new base run. The message names run IDs, models and setting names, never
    setting values."""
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
        "The passed training launches agree with each other, so correct the research request to the scope their launch claims record"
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
    if not isinstance(first, dict) or set(first) != set(SCOPE_KEYS):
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
    if not isinstance(scope, dict) or set(scope) != set(SCOPE_KEYS):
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


def alone_route_open(base_run: str, model: str) -> str | None:
    """Why ``model``, which trains alone, may still launch a training of ``base_run``, or None once it cannot: the base has no features run of the model and
    none is coming (it is not selected, or its trigger task failed or was skipped) or that run failed, its drift run was never started, trains nothing or ended
    with no training run, or the launch task of its training run ended in any way (or the run ended without one)."""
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
    if trigger == "skipped":
        return None
    if trigger in (None, "running"):
        return f"its drift run {drift} has not decided on its training"
    training = model_training_run_id(drift, model)
    record = dag_run("training_dag", training)
    if record is None:
        return f"its training run {training} is not visible yet" if trigger in STARTED else None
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
