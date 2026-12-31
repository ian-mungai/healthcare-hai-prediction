"""Check one model set's features against the Production models that came from that model and start ``training_dag`` when drift says so.

Each ``features_m<n>_dag`` starts this DAG once its set is published, with the model and the run of that set (``features_run``). One step launches the drift
task on AWS through the direct ECS launch library. The task covers the six HAI types of that model and publishes its records and the gate's decision to
``s3://<data bucket>/drift/<run>/``, with the marker ``_complete.json`` last. ``decide`` reads the marker and the records it names, refuses a missing marker,
a record of another run, a changed or inconsistent record, a marker without the gate's decision, a decision of another model, a marker whose monitored types
are not the types of its records, a marker that does not name the Production model of each type and a decision that differs in any field from the one the gate
rule (``decide_drift_gate``) gives for the marker's types and records.

**Which types train.** Drift decides, once for all six models of a base run. The judge of a type is its Production model: the drift record that this model's own
drift run made of the type on the base says whether the type trains. A type trains when its Production model drifted, when that model's features changed
(``feature_schema_changed``) or are gone (``no_features``), or when the type has no Production model. Every model then trains the type; otherwise none does. So
a new base run on unchanged data trains nothing. ``decide`` reads and checks the marker of each judge as it does its own. A judge whose marker does not name it
as the type's Production model means that the Production version changed between the two checks: ``decide`` fails by name and the base needs a new base run.

The first ``decide`` that knows the types of a base stores them once in the launch store, also when there is none, with the Production model of each type. A
Production version can change after that, before another model's check. A later ``decide`` that gets another list of types then fails by name before it reserves
or asks for a run, and the base needs a new base run: no two models of a base train different types.

Each type's record has one of three states:

- ``checked``: its features were compared. The type trains when the share of drifted features reached the trigger;
- ``skipped``: there is no new window, or the current window has too few rows. The type does not train;
- ``refused``: its baseline is absent or damaged, or its features cannot be compared. The type trains for no model and is logged as a warning with the reason,
  and the other types are judged as usual.

A type that does not train is logged with its reason and its judge, and a type whose check left features out of the comparison (no value in any reference row)
is logged with their names.

**Which run asks for which training.** m1 (OLS baseline), m2 (Elastic Net), m4 (Gradient boosting) and m6 (Fixed effects) are the drift training group and
start together, because research compares the first three on one base run and scores them on the hospitals that the fixed-effects model saw. m3 (Mixed effects)
and m5 (Spatial) each start alone. The training of a model needs the passed ``drift_run`` task of every judge of the base and of every model that starts with
it, read from the Airflow API. A run does not wait for another one: it logs the runs that are not there or not finished, and a run that ends later asks. Each
run asks for the training of its own model, with its group, and the run of a judge also asks for every other model that is ready, because those runs could have
ended before it. So whichever check passes last, its run finds the others passed and no training is left out. A request that was made before asks for a run
that exists and starts nothing new.

Beside its requests, each ``decide`` leaves what it did about the training of its own model: it waited, it was over (a check that it needs ended without a pass,
or a later attempt) or it decided, with the number of requests. Apart from that it leaves whether it found that no type trains (``quiet``), which holds for
every model of the base, also when its own model cannot train. The pipeline ends without a training on nothing else. So when somebody clears one task alone and
every run has waited for another, the pipeline fails and names the run to clear whole: a run that is cleared whole decides again after its check. A ``decide``
that is cleared alone changes no training that started: the pipeline reads which run each trigger started from the record of that trigger.

A check that ended without a pass stops trainings, and ``decide`` warns that they need a new base run:

- the check of a judge stops every model, for the types of the other judges too: nothing says whether its types drifted;
- the check of a group model that judges no type stops the four;
- the check of a model that starts alone, when it judges no type, stops that model alone.

Only the first drift runs on a base (the base run's attempt) take part:

- a later drift attempt starts no training of any model and logs that the base needs a new base run, so after a failed feature build or drift check of a model
  its next training needs a new base run. A run is a later attempt when its ID is not the first drift run's or when its settings name a drift attempt above 1
  (attempt 2 of a base's second attempt has the first run's ID);
- a drift run that is started by hand trains nothing until the checks that it needs passed on that base;
- a drift run whose settings are not those of the first check of its model's features run on this base (attempt 2 of another base can hold its ID) fails
  ``decide`` by name when this decision needs it. The run of a model that the decision could only ask for beside its own is left out with a warning;
- so is a drift run that Airflow no longer holds although its marker is in the bucket: it was deleted after its check passed and asks for no training, and the
  base needs a new base run. A run that was deleted before it left a marker, or whose marker S3 denies, reads as one that has not started;
- a training launch that the launch store holds under one of the group's four IDs, bound to other settings (other HAI types, another population, lane, base run
  or features run), or a reservation there for other settings, fails ``decide`` by name before any of the four is triggered. A launch or a reservation with the
  same settings is the same run.

Before the trigger, ``decide`` writes one reservation for each of the group's four training runs to the launch store (create-only): the request's settings and
this drift run. The launch preflight of a training run of the group trains it only with the settings of its reservation and refuses a run of the group that has
none, so a manual start that takes one of the four run IDs before the trigger creates it trains nothing, and research readiness then holds research and
promotion for the base. ``decide`` reads no training run settings from Airflow.

A training request names the types, the primary population, the model's run as ``features_run``, the base run of that set as ``base_run`` (the run that starts
the catalog once for the base and, for a group model, the research) and ``trigger=drift:<the model's drift run>``. The training run id and the trigger run id
come from the model's first drift run and the model, so a retry never starts a second training run. The trigger is mapped over the requests, so a run that
starts nothing maps none.

A read of the bucket or of the Airflow API that gets no answer, a cut one or a server error is tried up to ``READ_ATTEMPTS`` times and then fails ``decide``.
Any other answer that cannot be used, a refusal or the answer for another run, fails it at once. No read starts after ``READS_LIMIT``, which ends before the
task's own time limit.

When ``drift_run`` fails there is no marker of a complete run. When every type was refused, the task keeps the records, leaves a marker that names only the
refusals and fails as ``every_type_refused``. When the job passes its deadline, which is shorter than the limits of its phases added up, the task is stopped and
its launch is recorded with the outcome ``timeout`` and the reason ``deadline``. A baseline that cannot be read also fails the task: that says nothing about
the model.

Promotion of a retrained model is automatic through the promotion rule and the canary. A run whose check failed does not start again: its launch is terminal,
so ``trigger_dag --drift-attempt`` starts the same model run's check as a run of its own that runs the code staged for it."""

from __future__ import annotations

import hashlib
import http.client
import json
import logging
import os
import re
from collections.abc import Callable, Iterable
from datetime import timedelta
from typing import Any, Literal

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Param, get_current_context, task

from orchestration import dag_runtime
from orchestration.training_contract import (
    DAG_PARAM_DEFAULTS,
    HAI_TYPES,
    LAUNCH_LANES,
    MODELS,
    RESEARCH_MODELS,
    SET_RUN,
    GateRefused,
    TypeVerdict,
    base_run_of,
    decide_drift_gate,
    model_choices,
    model_drift_run_id,
    model_features_run_id,
    model_label,
    model_param_schema,
    model_text,
    model_training_run_id,
    parameters_for,
    request_scope,
    reservation_scope,
    run_id_pattern,
    type_verdicts,
)

LOG = logging.getLogger(__name__)
MARKER = "_complete.json"
# How many times ``decide`` tries one read, and the wait before the next try.
READ_ATTEMPTS = 3
READ_WAIT_SECONDS = 5
# The time for all reads of ``decide``: at most 27 answers. They are the run and the task states of up to five other drift runs, and this run's marker and the
# judges' with their records: one record for each type, or one in every marker for a type whose baseline was refused before its judge was known. One lost try
# of each costs a 10 second timeout and the wait, 405 seconds in all. The 5 minutes up to the task's limit are for the call that is running when the time ends
# and for the writes: the verdict and the four reservations. Both times start with the task, after its wait for a pool slot.
READS_LIMIT = timedelta(minutes=10)
DECIDE_TIMEOUT = dag_runtime.CHECK_TIMEOUT
# A call with no answer or a cut one, and the message of ``dag_runtime`` for a server error of the Airflow API.
NO_ANSWER = (OSError, http.client.HTTPException)
# The same from the SDK, by the names of its error classes: a DAG file imports no SDK.
NO_ANSWER_FROM_S3 = {"ConnectionError", "HTTPClientError", "IncompleteReadError"}
SERVER_ERROR = re.compile(r"the Airflow API answered 5\d\d ")
GROUP = ", ".join(model_label(model) for model in RESEARCH_MODELS)
# The models whose trainings start together: the drift training group, and each model that trains alone.
TRAINING_SETS = (RESEARCH_MODELS, *((model,) for model in MODELS if model not in RESEARCH_MODELS))


def s3_client() -> Any:
    """The S3 client of Airflow's own Amazon hook, made on first use. It signs with the credentials of the service's task role. A call makes one try with
    short timeouts, because ``read_again`` repeats it and holds the time limit."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(config={"connect_timeout": 5, "read_timeout": 10, "retries": {"total_max_attempts": 1, "mode": "standard"}}).get_conn()


class ReadFailed(RuntimeError):
    """A read got no answer, a cut one or a server error. That says nothing about what was asked, so the same read can succeed later."""


class ReadDenied(RuntimeError):
    """S3 denied a read. The scheduler's role may read the prefix and not list it, so this is also its answer for an object that does not exist."""


class SiblingRefused(RuntimeError):
    """The drift run under another model's first drift run ID cannot take part: it is not that model's first check on the base, or it was deleted."""


def in_time(deadline: float, failure: str = "") -> None:
    """Refuse a read once the time for the reads of ``decide`` has passed. ``failure`` is the failed try before it."""
    if dag_runtime.CLOCK() >= deadline:
        raise RuntimeError(f"the reads of decide passed their limit of {READS_LIMIT}" + (f"; the last one failed: {failure}" if failure else ""))


def read_again[Answer](read: Callable[[], Answer], deadline: float) -> Answer:
    """The answer of ``read``. A failed read (``ReadFailed``) is tried up to ``READ_ATTEMPTS`` times and never starts after ``deadline``. Any other error ends
    it at once."""
    attempt, failure = 1, ""
    while True:
        in_time(deadline, failure)
        try:
            return read()
        except ReadFailed as error:
            if attempt >= READ_ATTEMPTS:
                raise
            failure = str(error)
        LOG.warning("read %d of %d failed, trying again in %d seconds: %s", attempt, READ_ATTEMPTS, READ_WAIT_SECONDS, failure)
        dag_runtime.SLEEP(READ_WAIT_SECONDS)
        attempt += 1


def ask_airflow[Answer](read: Callable[[], Answer], deadline: float) -> Answer:
    """The answer of ``read``, a read of the Airflow API through ``dag_runtime``, which is tried again when it failed."""

    def one_try() -> Answer:
        try:
            return read()
        except NO_ANSWER as error:
            raise ReadFailed(f"the Airflow API gave no answer: {type(error).__name__}: {error}") from None
        except RuntimeError as error:
            if SERVER_ERROR.match(str(error)):
                raise ReadFailed(str(error)) from None
            raise

    return read_again(one_try, deadline)


def fetch(s3: Any, bucket: str, key: str, deadline: float) -> bytes | None:
    """Return the object's bytes, or None when S3 says that it does not exist. Any other error names the object with the HTTP status and the type of the
    error, never a text of the reply, and only a failed read is tried again. The scheduler's role may read this prefix and not list it, so S3 answers
    AccessDenied for an absent object too."""

    def read() -> bytes | None:
        try:
            body: bytes = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        except Exception as error:
            response = getattr(error, "response", None)
            answer: dict[str, Any] = response if isinstance(response, dict) else {}
            code = str(answer.get("Error", {}).get("Code", ""))
            if code in ("NoSuchKey", "404"):
                return None
            kinds = {base.__name__ for base in type(error).__mro__ if base.__module__ == "botocore.exceptions"}
            unanswered = not answer and (isinstance(error, NO_ANSWER) or bool(kinds & NO_ANSWER_FROM_S3))
            status = answer.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
            denied = code == "AccessDenied"
            reason = f"HTTP status {status}, {type(error).__name__}" if answer else type(error).__name__
            reason = "AccessDenied (denied, or absent: this role may not list the prefix)" if denied else reason
            kind = ReadDenied if denied else ReadFailed if unanswered or status >= 500 else RuntimeError
            raise kind(f"s3://{bucket}/{key} cannot be read: {reason}") from None
        return body

    return read_again(read, deadline)


def holds_marker(s3: Any, bucket: str, drift_run: str, deadline: float) -> bool:
    """Whether the bucket holds the marker of ``drift_run``, which its drift task writes last. A denied read counts as no marker, because S3 gives that answer
    for an absent object. It can also deny the read of a marker that exists: the run then reads as not started, ``decide`` waits for it, and the pipeline
    fails by name when no drift run decided for a model."""
    try:
        return fetch(s3, bucket, f"drift/{drift_run}/{MARKER}", deadline) is not None
    except ReadDenied:
        return False


def read_marker(s3: Any, bucket: str, drift_run: str, deadline: float) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Read this run's marker and the drift records it names. Refuse a stale, changed, unreadable or inconsistent one, so that it never triggers training."""
    prefix = f"drift/{drift_run}/"
    raw = fetch(s3, bucket, prefix + MARKER, deadline)
    try:
        marker = json.loads(raw) if raw is not None else None
    except ValueError:
        marker = None
    if not isinstance(marker, dict) or not isinstance(marker.get("files"), dict):
        raise RuntimeError(f"the drift run {drift_run} is not complete: there is no readable marker at s3://{bucket}/{prefix}{MARKER}")
    if marker.get("run_id") != drift_run:
        raise RuntimeError(f"the marker at {prefix}{MARKER} belongs to another run, {marker.get('run_id')}")
    records = []
    for name, digest in sorted(marker["files"].items()):
        body = fetch(s3, bucket, prefix + name, deadline)
        if body is None or hashlib.sha256(body).hexdigest() != digest:
            raise RuntimeError(f"the drift record {name} is missing or changed after it was published")
        try:
            record = json.loads(body)
        except ValueError:
            raise RuntimeError(f"the drift record {name} is unreadable") from None
        if record.get("kind") != "drift_record" or name != f"drift_{record.get('hai_type')}.json" or record.get("hai_type") not in HAI_TYPES:
            raise RuntimeError(f"the drift record {name} is not a drift record of its HAI type")
        if not isinstance(record.get("triggered"), bool):
            raise RuntimeError(f"the drift record {name} has no triggered flag")
        if record.get("run_id") != drift_run:
            raise RuntimeError(f"the drift record {name} belongs to another run, {record.get('run_id')}")
        if record["triggered"] and (record.get("status") != "checked" or record.get("population") != "primary"):
            raise RuntimeError(f"the drift record {name} is inconsistent: only a checked record of the primary population may trigger")
        excluded_names(record)
        records.append(record)
    return marker, sorted(records, key=lambda item: HAI_TYPES.index(item["hai_type"]))


def excluded_names(record: dict[str, Any]) -> list[str]:
    """The names of the features the drift check left out of its comparison, from a record of schema version 3 (the writer's), 2 or 1 (both stored earlier).

    Versions 2 and 3 must hold the list. A record of version 1, or of none, is read as it always was: the field may be absent (no
    exclusion), but a field that is there must be well formed. Another version, or a list that is not made of a name and the reason
    ``all_missing_in_reference``, is refused."""
    name = f"drift_{record['hai_type']}.json"
    version = record.get("schema_version", 1)
    if version not in (1, 2, 3) or isinstance(version, bool):
        raise RuntimeError(f"the drift record {name} has the schema version {version!r}, which this reader does not know (1 to 3)")
    if version == 1 and "excluded_features" not in record:
        return []
    excluded = record.get("excluded_features")
    if not isinstance(excluded, list) or any(
        not isinstance(item, dict) or set(item) != {"name", "reason"} or not isinstance(item["name"], str) or item["reason"] != "all_missing_in_reference"
        for item in excluded
    ):
        raise RuntimeError(f"the drift record {name} has no well-formed list of excluded features (a name and the reason all_missing_in_reference each)")
    return [item["name"] for item in excluded]


def checked_gate(marker: dict[str, Any], model: str, records: list[dict[str, Any]]) -> dict[str, Any]:
    """Return the marker with its gate decision checked: it is the decision of ``model`` that its records give. The reader recomputes it with the rule
    of the drift task (``decide_drift_gate``) from the marker's monitored types, the reasons of its unmonitored types, the Production models that it names and
    the records, and refuses a marker whose monitored types are not the types of its records, whose inputs the rule refuses (an unknown or unsupported
    reason, a type named twice, a missing record, a missing or contradictory Production model) or whose decision differs from the recomputed one in any
    field."""
    gate = marker.get("gate")
    if not isinstance(gate, dict) or gate.get("kind") != "drift_gate":
        raise RuntimeError(f"the marker holds no gate decision of {model_text(model)}: the drift task of this run did not gate a model")
    if marker.get("model") != model or gate.get("model") != model:
        raise RuntimeError(f"the gate decision belongs to another model, {model_text(marker.get('model'))}, not {model_text(model)}")
    monitored, unmonitored = marker.get("monitored"), marker.get("unmonitored")
    if (
        not isinstance(monitored, list)
        or not isinstance(unmonitored, dict)
        or not all(isinstance(item, str) for item in (*monitored, *unmonitored, *unmonitored.values()))
    ):
        raise RuntimeError("the marker names its monitored types as a list and its unmonitored types as a dictionary of reasons")
    held = {record["hai_type"]: record for record in records}
    if sorted(monitored) != sorted(held):
        raise RuntimeError(f"the marker monitors {sorted(monitored)} and its drift records are of {sorted(held)}: it must hold one record per monitored type")
    try:
        expected = decide_drift_gate(model, {"monitored": monitored, "unmonitored": unmonitored, "production": marker.get("production")}, held)
    except GateRefused as error:
        raise RuntimeError(f"the marker does not support a gate decision: {error}") from None
    if gate != expected:
        raise RuntimeError(f"the gate decision is inconsistent with the drift records: it holds {gate}, the records give {expected}")
    return marker


def log_records(model: str, records: list[dict[str, Any]]) -> None:
    """Log what the drift check of ``model`` did not judge: each refused type as a warning, and the features that a comparison left out."""
    for record in records:
        if record.get("status") == "refused":
            LOG.warning("drift check of %s refused %s: %s", model_label(model), record["hai_type"], record.get("skip_reason"))
        if names := excluded_names(record):
            LOG.info(
                "drift check of %s for %s did not compare %d features (all_missing_in_reference): %s", model, record["hai_type"], len(names), ", ".join(names)
            )


def verdict_line(base: str, hai_type: str, verdict: TypeVerdict) -> str:
    """The log line of what a base run does with a type: whether it trains, why, and the judge with the name beside its key."""
    said = f"{'training' if verdict.train else 'no training'} on {base} for {hai_type}: {verdict.reason}"
    return said if verdict.judge is None else f"{said} (the drift check of its Production model, {model_label(verdict.judge)})"


type SiblingCheck = dag_runtime.NoRun | dag_runtime.OpenTask | dag_runtime.EndedTask


def sibling_drift_check(s3: Any, bucket: str, drift_run: str, features_run: str, base: str, deadline: float) -> SiblingCheck:
    """What the ``drift_run`` task of a sibling's first drift run did: one of the three results, and any answer that gives none of them raises. A run that
    Airflow does not hold has not started yet, unless the bucket holds its marker and Airflow, asked again, still holds no run: then somebody deleted the run
    after its check passed, no run would ask for its training and that is refused by name (``SiblingRefused``). So is a run under that ID that is not the
    first check of ``features_run``: attempt 2 of the check of ``features_<model>_<hex>`` has the ID of the first check of ``features_<model>_<hex>_2``,
    and an explicit attempt 2 of ``features_<model>_<hex>_2`` has it too. The marker names neither the features run nor the attempt, so the settings that
    Airflow holds for the run, which the drift job read, name them. The refusal names the settings that differ and no value, not even the expected one."""

    def held() -> dag_runtime.RunRecord | None:
        return ask_airflow(lambda: dag_runtime.dag_run(dag_runtime.DRIFT_DAG, drift_run), deadline)

    record = held()
    if record is None and holds_marker(s3, bucket, drift_run, deadline):
        record = held()  # Airflow can have made the run and ended its check between the two reads
        if record is None:
            raise SiblingRefused(
                f"Airflow holds no drift run {drift_run}, but its marker is in the bucket: the run was deleted after its check passed, so no run would ask for "
                f"the trainings that need it on {base}: they need a new base run"
            )
    if record is None:
        return dag_runtime.NoRun()
    conf = record["conf"]
    differs = ["features_run"] * (conf.get("features_run") != features_run) + ["drift_attempt"] * (drift_attempt_named(conf) != 1)
    if differs:
        raise SiblingRefused(
            f"the settings of the drift run {drift_run} are not those of the first drift check of its model's features run on this base "
            f"({', '.join(differs)}), so the trainings that need it on {base} do not start: they need a new base run"
        )
    return ask_airflow(lambda: dag_runtime.single_task(dag_runtime.DRIFT_DAG, drift_run, "drift_run"), deadline)


def standing(check: SiblingCheck) -> tuple[Literal["passed", "open", "over"], str]:
    """What a sibling's drift check means for the trainings that need it, with the words for the log: it ``passed``, it is ``open`` (its own run asks once it
    passed) or it is ``over`` without a pass."""
    match check:
        case dag_runtime.NoRun():
            return "open", "no such run yet"
        case dag_runtime.OpenTask(state):
            return "open", state or "not scheduled yet"
        case dag_runtime.EndedTask("success"):
            return "passed", "success"
        case dag_runtime.EndedTask(state):
            return "over", state


def drift_attempt_named(settings: Any) -> Any:
    """The drift attempt that a drift run's settings name: the form's default, 1 (a first check), when they leave it out."""
    return settings.get("drift_attempt", DAG_PARAM_DEFAULTS["drift_monitoring_dag"]["drift_attempt"])


def reserve_training_runs(requests: list[dict[str, Any]], base: str, drift_run: str, deadline: float) -> None:
    """Reserve the four training runs in the launch store for the request settings before any of them is triggered, or refuse all four, so the four train
    the same types on one base or none starts. A request is refused when the features run it trains on records another base run than ``base``, or none
    (``publication_problems``, read from the launch store, never from the run ID), since its training launch would be refused; when the launch store holds a
    launch under its training run ID bound to another scope (``dag_runtime.claim_scope_problem``, as research readiness judges it); and when it holds a
    reservation under that ID for other settings (``promotion_chain.reservation_problem``). Otherwise each run is reserved for its request's settings
    (``reservation_scope``) and for ``drift_run``, create-only: a reservation with the same settings is reused, as when another group drift run decided a
    moment before. The launch preflight then trains each run only with its reserved settings, so a start that takes a run ID before the trigger creates it
    trains nothing, and the trigger may keep whatever run Airflow holds: nothing is read from Airflow run settings. Messages name run IDs, models and setting
    names, never setting values. No step starts after ``deadline``."""
    if not requests:
        return
    steps = dag_runtime.launch_module()
    runs = {request["conf"]["model"]: request["trigger_run_id"] for request in requests}
    in_time(deadline)
    problems = steps.publication_problems(base, list(runs))
    in_time(deadline)
    claims = steps.bound_training_claims(runs)
    for request in requests:
        model, run = request["conf"]["model"], request["trigger_run_id"]
        claim = claims[model]
        if claim is not None and (problem := dag_runtime.claim_scope_problem(model, run, claim, request_scope(request["conf"], base))):
            problems.append(f"training run {run} is bound in the launch store to other settings: {problem}")
    if not problems:
        in_time(deadline)
        problems = steps.reserve_training_runs(runs, {request["conf"]["model"]: reservation_scope(request["conf"], base) for request in requests}, drift_run)
    if problems:
        raise RuntimeError(f"none of {GROUP} is triggered on {base}, and the base needs a new base run. {'. '.join(problems)}")


class Siblings:
    """The drift checks of the other models on a base, each read from Airflow at most once, when the decision first asks for it."""

    def __init__(self, s3: Any, bucket: str, base: str, deadline: float) -> None:
        self.s3, self.bucket, self.base, self.deadline = s3, bucket, base, deadline
        self.features = {model: model_features_run_id(base, model) for model in MODELS}
        self.drifts = {model: model_drift_run_id(run) for model, run in self.features.items()}
        self.read: dict[str, tuple[Literal["passed", "open", "over"], str]] = {}

    def check(self, model: str) -> Literal["passed", "open", "over"]:
        if model not in self.read:
            found = sibling_drift_check(self.s3, self.bucket, self.drifts[model], self.features[model], self.base, self.deadline)
            self.read[model] = standing(found)
        return self.read[model][0]

    def named(self, models: Iterable[str], state: str) -> str:
        """Those of ``models`` whose check is in ``state``, each with its drift run and what Airflow said of it."""
        return " and ".join(f"{model_label(model)} (drift run {self.drifts[model]}: {self.read[model][1]})" for model in models if self.check(model) == state)

    def ready(self, models: tuple[str, ...]) -> bool:
        """Whether every check of another training set passed. One that did not, or a run that cannot take part, leaves the set to its own runs."""
        try:
            return all(self.check(model) == "passed" for model in models)
        except SiblingRefused as error:
            LOG.warning("no request for the training of %s: %s", model_choices(models), error)
            return False


def later_attempt(params: dict[str, Any]) -> bool:
    """Whether this run is not the first drift check of its features run, which starts no training. The log says so."""
    first, attempt = model_drift_run_id(params["features_run"]), drift_attempt_named(params)
    if params["run_id"] == first and attempt == 1:
        return False
    LOG.warning(
        "%s: %s is a later drift attempt (it names drift attempt %s; the first drift run of %s is %s and names attempt 1), so it starts no training of any "
        "model: only the first drift runs on a base do, and the base needs a new base run",
        model_label(params["model"]),
        params["run_id"],
        attempt,
        params["features_run"],
        first,
    )
    return True


def base_requests(s3: Any, bucket: str, params: dict[str, Any], marker: dict[str, Any], deadline: float) -> tuple[dag_runtime.Decision, list[dict[str, Any]]]:
    """What this drift run did about the training of its own model, with whether no type trains on the base (``quiet``), and its requests. The outcome is
    ``over`` for a later drift attempt and when a check that the training needs ended without a pass, ``waited`` when one has not finished, and otherwise
    ``decided``. The training needs the checks of the judges
    (the Production models that ``marker`` names) and of the models that start with this one. Once every judge passed there is one request for each model of
    a ready training set (``TRAINING_SETS``), from that model's own first drift run and for the types that ``type_verdicts`` gives. The sets are this run's own
    and, when this run is a judge, which another set can have waited for, every other set whose checks passed."""
    own, base = params["model"], base_run_of(params["features_run"])
    over = dag_runtime.Decision(outcome="over", requests=0, quiet=False)
    if later_attempt(params):
        return over, []
    judged: dict[str, list[str]] = {}
    for hai_type, judge in sorted(marker["production"].items()):
        judged.setdefault(judge, []).append(hai_type)
    judges = [model for model in MODELS if model in judged and model != own]
    (together,) = (models for models in TRAINING_SETS if own in models)
    needed = [model for model in MODELS if model != own and (model in judges or model in together)]
    siblings = Siblings(s3, bucket, base, deadline)
    if lost := siblings.named(judges, "over"):
        unjudged = ", ".join(hai_type for judge in judges if siblings.check(judge) == "over" for hai_type in judged[judge])
        LOG.warning(
            "no model trains any type on %s: the drift check of %s ended without a pass, so nothing says whether %s drifted; a later drift attempt starts no "
            "training, so the base needs a new base run",
            base,
            lost,
            unjudged,
        )
        return over, []
    ended, waits = siblings.named(needed, "over"), siblings.named(needed, "open")
    if ended:
        LOG.warning(
            "%s trains nothing on %s: the drift check of %s ended without a pass, so none of %s trains; a later drift attempt starts no training, so they need "
            "a new base run",
            model_label(own),
            base,
            ended,
            GROUP,
        )
    elif waits:
        LOG.info("the training of %s on %s is waiting for the drift check of %s", model_label(own), base, waits)
    outcome: Literal["waited", "over", "decided"] = "over" if ended else "waited" if waits else "decided"
    if siblings.named(judges, "open"):
        return dag_runtime.Decision(outcome=outcome, requests=0, quiet=False), []
    types = types_to_train(siblings, own, judges, marker)
    ready = [models for models in TRAINING_SETS if (outcome == "decided" if models is together else types and own in judged and siblings.ready(models))]
    drifts, features = siblings.drifts, siblings.features
    requests = {
        models: [item for model in models for item in training_requests(drifts[model], params["mlflow"], model, features[model], types)] for models in ready
    }
    reserve_training_runs(requests.get(RESEARCH_MODELS, []), base, params["run_id"], deadline)
    asked = [request for each in requests.values() for request in each]
    return dag_runtime.Decision(outcome=outcome, requests=len(asked), quiet=not types), asked


def types_to_train(siblings: Siblings, own: str, judges: list[str], marker: dict[str, Any]) -> list[str]:
    """The types that every model of the base trains, from ``marker`` of the model ``own`` and the marker of each judge, which is read and checked as its own.
    The first decision that knows them stores them for the base (``airflow_steps.bind_verdict``), and one that gets another list is refused by name. The log
    names each type with the reason and the judge."""
    markers = {own: marker}
    for judge in judges:
        found, records = read_marker(siblings.s3, siblings.bucket, siblings.drifts[judge], siblings.deadline)
        markers[judge] = checked_gate(found, judge, records)
        log_records(judge, records)
    try:
        verdicts = type_verdicts(own, markers)
    except GateRefused as error:
        raise RuntimeError(f"no model trains on {siblings.base}, which needs a new base run: {error}") from None
    types = [hai_type for hai_type, verdict in verdicts.items() if verdict.train]
    in_time(siblings.deadline)
    judged_by = {hai_type: verdict.judge for hai_type, verdict in verdicts.items()}
    if problem := dag_runtime.launch_module().bind_verdict(siblings.base, judged_by, types, siblings.drifts[own]):
        raise RuntimeError(f"{model_label(own)} asks for no training on {siblings.base}, which needs a new base run: {problem}")
    for hai_type, verdict in verdicts.items():
        LOG.info("%s", verdict_line(siblings.base, hai_type, verdict))
    return types


def training_requests(drift_run: str, mlflow: str, model: str, features_run: str, types: list[str]) -> list[dict[str, Any]]:
    """Return one request for ``training_dag`` that trains ``model`` on its own set for the given types, or none when no type trains."""
    if not types:
        return []
    training = {"features_run": features_run, "population": "primary", "hai_types": types, "trigger": f"drift:{drift_run}", "mlflow": mlflow, "model": model}
    return [
        {
            "trigger_run_id": model_training_run_id(drift_run, model),
            "conf": {
                "run_id": model_training_run_id(drift_run, model),
                "mode": "real",
                **parameters_for("training_dag", training, LAUNCH_LANES),
                "base_run": base_run_of(features_run),
            },
        }
    ]


with DAG(
    dag_id="drift_monitoring_dag",
    doc_md=f"{__doc__}\n\nModels: {model_choices()}.",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["monitoring"],
    params={
        "run_id": Param(type="string", pattern=f"^{run_id_pattern('drift', qualified=True)}$"),
        "mode": Param("real", type="string", enum=["real"]),
        "mlflow": Param("aws", type="string", enum=["local", "aws"]),
        # The model whose set this run checks (orchestration.training_contract.MODELS).
        "model": Param(type="string", **model_param_schema()),
        # The run of the model's published set: the drift job reads that set (its features job must have passed) and the training run it starts fits on it.
        "features_run": Param(type="string", pattern=f"^{SET_RUN}$"),
        # The attempt of this model run's drift check: 1 is the run every model run has. The launch of a run is terminal once it ended, so a check that
        # failed starts again as attempt 2 or later, with the run ID that the attempt derives (training_contract.model_drift_run_id). It starts no training.
        "drift_attempt": Param(1, type="integer", minimum=1, maximum=99),
    },
    default_args={"retries": 0},
) as dag:

    @task(task_id="drift_run", retries=0, execution_timeout=dag_runtime.STEP_TIMEOUT, **dag_runtime.pool_settings("drift"))
    def drift_run() -> str:
        return dag_runtime.run_step("drift_run")

    @task(task_id="decide", retries=0, execution_timeout=DECIDE_TIMEOUT)
    def decide() -> list[dict[str, Any]]:
        deadline = dag_runtime.CLOCK() + READS_LIMIT.total_seconds()
        context = get_current_context()
        params = context["params"]
        bucket = os.environ.get("HAI_LAUNCH_BUCKET", "")
        if not bucket:
            raise RuntimeError("HAI_LAUNCH_BUCKET (the data bucket of the launched jobs) is not set in the Airflow service environment")
        s3 = s3_client()
        marker, records = read_marker(s3, bucket, params["run_id"], deadline)
        checked_gate(marker, params["model"], records)
        log_records(params["model"], records)
        decision, requests = base_requests(s3, bucket, params, marker, deadline)
        context["ti"].xcom_push(key=dag_runtime.DECISION_KEY, value=decision)
        return requests

    ran = drift_run()
    requests = decide()
    ran.operator >> requests.operator
    TriggerDagRunOperator.partial(
        task_id="trigger_training",
        trigger_dag_id="training_dag",
        wait_for_completion=False,
        reset_dag_run=False,
        skip_when_already_exists=True,
        fail_when_dag_is_paused=True,
        execution_timeout=dag_runtime.CHECK_TIMEOUT,
    ).expand_kwargs(requests)
