"""Check one model set's features against the model's Production baseline and start ``training_dag`` when the drift gate says so.

Each ``features_m<n>_dag`` starts this DAG once its set is published, with the model and the run of that set (``features_run``). One step launches the drift
task on AWS through the direct ECS launch library. The task covers the six HAI types of that model and publishes its records and the gate's decision to
``s3://<data bucket>/drift/<run>/``, with the marker ``_complete.json`` last. ``decide`` reads the marker and the records it names, refuses a missing marker,
a record of another run, a changed or inconsistent record, a marker without the gate's decision, a decision of another model, a marker whose monitored types
are not the types of its records and a decision that differs in any field from the one the gate rule (``decide_drift_gate``) gives for the marker's types and
records. A model's training request names the types the gate trains (the model drifted, its feature schema changed or it has no Production model for the
type), the primary population, the model's run as ``features_run``, the base run of that set as ``base_run`` (the run that starts the catalog once for the
base and, for a group model, the research) and ``trigger=drift:<the model's drift run>``. A type no gate trains is logged with its reason, and a type whose
check left features out of the comparison (no value in any reference row) is logged with their names. A read of the bucket or of the Airflow API that gets no
answer, a cut one or a server error is tried up to ``READ_ATTEMPTS`` times and then fails ``decide``. Any other answer that cannot be used, a refusal or the
answer for another run, fails it at once. No read starts after ``READS_LIMIT``, which ends before the task's own time limit. The trigger is mapped over the
requests, so a run that starts nothing maps none. The training run id and the trigger run id come from the drift run id and the model, so a retry never starts
a second training run. A model outside the drift training group, m3 (Mixed effects) or m5 (Spatial), starts only its own training run, for the types of its
own gate.

Each type's record has one of three states:

- ``checked``: its features were compared. The type trains when the share of drifted features reached the trigger;
- ``skipped``: there is no new window, or the current window has too few rows. The type does not train;
- ``refused``: its baseline is absent or damaged, or its features cannot be compared. The type is logged as a warning with the reason and does not train by its
  own gate, and the other types are judged as usual.

Training can also start without drift. A type with no Production model of this model, or whose feature schema changed (``feature_schema_changed``), is not
compared and trains. By the group rule below, a type of one model of the group can train because of another.

When ``drift_run`` fails there is no marker of a complete run, so nothing trains and a new drift attempt is needed. When every type was refused, the task
keeps the records, leaves a marker that names only the refusals and fails as ``every_type_refused``. When the job passes its deadline, which is shorter than
the limits of its phases added up, the task is stopped and its launch is recorded with the outcome ``timeout`` and the reason ``deadline``. A baseline that
cannot be read also fails the task: that says nothing about the model.

The drift training group, m1 (OLS baseline), m2 (Elastic Net), m4 (Gradient boosting) and m6 (Fixed effects), retrains together, because research compares the
first three on one base run and scores them on the hospitals that the fixed-effects model saw. When any of the four gates trains a type on a base, all four
train it: each trains the union of the four gates' types, so the research request of each carries that union. So the three promotion models retrain when only
the fixed-effects model drifted, and it retrains when only one of them drifted. Their drift runs start nothing until the ``drift_run`` task of all four
succeeded on the base (read from the Airflow API). Until then ``decide`` logs the runs that are not there or not finished. Each of them runs its own ``decide``
after its check, so the run whose check passes last always finds the other three passed and none is left out. Beside its requests, each ``decide`` leaves
what it did: it waited, it was over (a check ended without a pass, or a later attempt) or it decided, with the number of requests. The pipeline ends without
a training only when one of the four decided. So when somebody clears one task alone and every run has waited for another, the pipeline fails and names the
run to clear whole: a run that is cleared whole decides again after its check. A check that ended without a pass holds the training of
all four, the promotion models too when it is the fixed-effects model's: ``decide`` then warns that the group needs a new base run. The run that finds all
four passed reads and rechecks the others' markers as its own and starts the four training runs, each with the settings of that model's own drift run, so a
repeat of any of the four asks for runs that exist and starts nothing new. Only the first drift runs on a base (the base run's attempt) take part:

- a later drift attempt of one of the four starts no training of any of them and logs that the group needs a new base run, so after a failed feature build
  or drift check of one of the four the next training needs a new base run. A run is a later attempt when its ID is not the first drift run's or when its
  settings name a drift attempt above 1 (attempt 2 of a base's second attempt has the first run's ID);
- a drift run of one group model started by hand trains nothing until the other three passed on that base;
- a sibling drift run whose settings are not those of the first check of its model's features run on this base (attempt 2 of another base can hold its ID)
  fails ``decide`` by name;
- a sibling drift run that Airflow no longer holds although its marker is in the bucket was deleted after its check passed and asks for no training, so it
  fails ``decide`` by name, and the group needs a new base run. A run that was deleted before it left a marker, or whose marker S3 denies, reads as one
  that has not started;
- a training launch that the launch store holds under one of the four IDs, bound to other settings (other HAI types, another population, lane, base run or
  features run), or a reservation there for other settings, fails ``decide`` by name before any of the four is triggered. A launch or a reservation with the
  same settings is the same run.

Before the trigger, ``decide`` writes one reservation for each of the four training runs to the launch store (create-only): the request's settings and this
drift run. The launch preflight of a training run of the group trains it only with the settings of its reservation and refuses a run of the group that has
none, so a manual start that takes one of the four run IDs before the trigger creates it trains nothing, and research readiness then holds research and
promotion for the base. ``decide`` reads no training run settings from Airflow.

Promotion of a retrained model is automatic through the promotion rule and the canary. A run whose check failed does not start again: its launch is terminal,
so ``trigger_dag --drift-attempt`` starts the same model run's check as a run of its own that runs the code staged for it."""

from __future__ import annotations

import hashlib
import http.client
import json
import logging
import os
import re
from collections.abc import Callable
from datetime import timedelta
from typing import Any, Literal

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Param, get_current_context, task

from orchestration import dag_runtime
from orchestration.training_contract import (
    DAG_PARAM_DEFAULTS,
    HAI_TYPES,
    LAUNCH_LANES,
    RESEARCH_MODELS,
    SET_RUN,
    GateRefused,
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
)

LOG = logging.getLogger(__name__)
MARKER = "_complete.json"
# How many times ``decide`` tries one read, and the wait before the next try.
READ_ATTEMPTS = 3
READ_WAIT_SECONDS = 5
# The time for all reads of ``decide``. The last drift run of the group reads 34 answers: the marker and six records of each of the four models, and the run
# and the task states of the three others. One lost try of each costs a 10 second timeout and the wait, 510 seconds in all. The 5 minutes up to the task's
# limit are for the call that is running when the time ends and for the four reservations. Both times start with the task, after its wait for a pool slot.
READS_LIMIT = timedelta(minutes=10)
DECIDE_TIMEOUT = dag_runtime.CHECK_TIMEOUT
# A call with no answer or a cut one, and the message of ``dag_runtime`` for a server error of the Airflow API.
NO_ANSWER = (OSError, http.client.HTTPException)
# The same from the SDK, by the names of its error classes: a DAG file imports no SDK.
NO_ANSWER_FROM_S3 = {"ConnectionError", "HTTPClientError", "IncompleteReadError"}
SERVER_ERROR = re.compile(r"the Airflow API answered 5\d\d ")
GROUP = ", ".join(model_label(model) for model in RESEARCH_MODELS)


def s3_client() -> Any:
    """The S3 client of Airflow's own Amazon hook, made on first use. It signs with the credentials of the service's task role. A call makes one try with
    short timeouts, because ``read_again`` repeats it and holds the time limit."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(config={"connect_timeout": 5, "read_timeout": 10, "retries": {"total_max_attempts": 1, "mode": "standard"}}).get_conn()


class ReadFailed(RuntimeError):
    """A read got no answer, a cut one or a server error. That says nothing about what was asked, so the same read can succeed later."""


class ReadDenied(RuntimeError):
    """S3 denied a read. The scheduler's role may read the prefix and not list it, so this is also its answer for an object that does not exist."""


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
    fails by name when no drift run decided for the group."""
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


def gate_types(marker: dict[str, Any], model: str, records: list[dict[str, Any]]) -> tuple[list[str], dict[str, str]]:
    """Return the types the marker's gate decision trains for ``model`` and the reason of each type it skips. The reader recomputes the decision with the rule
    of the drift task (``decide_drift_gate``) from the marker's monitored types, the reasons of its unmonitored types and the records, and refuses a marker
    whose monitored types are not the types of its records, whose inputs the rule refuses (an unknown or unsupported reason, a type named twice, a missing
    record) or whose decision differs from the recomputed one in any field."""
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
        expected = decide_drift_gate(model, {"monitored": monitored, "unmonitored": unmonitored}, held)
    except GateRefused as error:
        raise RuntimeError(f"the marker's monitored and unmonitored types do not support a gate decision: {error}") from None
    if gate != expected:
        raise RuntimeError(f"the gate decision is inconsistent with the drift records: it holds {gate}, the records give {expected}")
    decisions: dict[str, dict[str, Any]] = expected["decisions"]
    return expected["train_types"], {hai_type: str(item["reason"]) for hai_type, item in sorted(decisions.items()) if not item["train"]}


def skip_line(model: str, hai_type: str, reason: str) -> str:
    """The log line of a type that the gate does not train, with the model's name beside its key."""
    return f"no training of {model_label(model)} for {hai_type}: {reason}"


type SiblingCheck = dag_runtime.NoRun | dag_runtime.OpenTask | dag_runtime.EndedTask


def sibling_drift_check(s3: Any, bucket: str, drift_run: str, features_run: str, base: str, deadline: float) -> SiblingCheck:
    """What the ``drift_run`` task of a sibling's first drift run did: one of the three results, and any answer that gives none of them raises. A run that
    Airflow does not hold has not started yet, unless the bucket holds its marker and Airflow, asked again, still holds no run: then somebody deleted the run
    after its check passed, no run would ask for the training and that is refused by name. A run under that ID that is not the first check of
    ``features_run`` is refused by name: attempt 2 of the check of ``features_<model>_<hex>`` has the ID of the first check of ``features_<model>_<hex>_2``,
    and an explicit attempt 2 of ``features_<model>_<hex>_2`` has it too. The marker names neither the features run nor the attempt, so the settings that
    Airflow holds for the run, which the drift job read, name them. The refusal names the settings that differ and no value, not even the expected one."""

    def held() -> dag_runtime.RunRecord | None:
        return ask_airflow(lambda: dag_runtime.dag_run(dag_runtime.DRIFT_DAG, drift_run), deadline)

    record = held()
    if record is None and holds_marker(s3, bucket, drift_run, deadline):
        record = held()  # Airflow can have made the run and ended its check between the two reads
        if record is None:
            raise RuntimeError(
                f"Airflow holds no drift run {drift_run}, but its marker is in the bucket: the run was deleted after its check passed, so no run would ask for "
                f"the training of {GROUP} on {base}: they need a new base run"
            )
    if record is None:
        return dag_runtime.NoRun()
    conf = record["conf"]
    differs = ["features_run"] * (conf.get("features_run") != features_run) + ["drift_attempt"] * (drift_attempt_named(conf) != 1)
    if differs:
        raise RuntimeError(
            f"the settings of the drift run {drift_run} are not those of the first drift check of its model's features run on this base "
            f"({', '.join(differs)}), so none of {GROUP} trains on {base}: they need a new base run"
        )
    return ask_airflow(lambda: dag_runtime.single_task(dag_runtime.DRIFT_DAG, drift_run, "drift_run"), deadline)


def standing(check: SiblingCheck) -> tuple[Literal["passed", "open", "over"], str]:
    """What a sibling's drift check means for the group, with the words for the log: it ``passed``, it is ``open`` (its own run decides once it passed) or it
    is ``over`` without a pass."""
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
    one union on one base or none starts. A request is refused when the features run it trains on records another base run than ``base``, or none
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


def group_requests(
    s3: Any, bucket: str, params: dict[str, Any], types: list[str], skipped: dict[str, str], deadline: float
) -> tuple[Literal["waited", "over", "decided"], list[dict[str, Any]]]:
    """What a group model's drift run did, and its requests: none for a later drift attempt or when the drift check of another group model ended without a pass
    on the base (``over``), and none while one has not finished, because that run then asks for all four itself (``waited``); otherwise (``decided``) one for
    each group model, from its own first drift run (this run for its own model), all for the union of the types the four gates train."""
    own, base = params["model"], base_run_of(params["features_run"])
    first, attempt = model_drift_run_id(params["features_run"]), drift_attempt_named(params)
    if params["run_id"] != first or attempt != 1:
        LOG.warning(
            "%s: %s is a later drift attempt (it names drift attempt %s; the first drift run of %s is %s and names attempt 1), so it starts no training of "
            "%s: they train together from the first drift runs on a base only, and the group needs a new base run",
            model_label(own),
            params["run_id"],
            attempt,
            params["features_run"],
            first,
            GROUP,
        )
        return "over", []
    features = {model: model_features_run_id(base, model) for model in RESEARCH_MODELS if model != own}
    drifts = {model: model_drift_run_id(run) for model, run in features.items()}
    checks: dict[str, list[str]] = {"passed": [], "open": [], "over": []}
    for model, run in drifts.items():
        found, words = standing(sibling_drift_check(s3, bucket, run, features[model], base, deadline))
        checks[found].append(f"{model_label(model)} (drift run {run}: {words})")
    if checks["over"]:
        LOG.warning(
            "%s trains nothing on %s: the drift check of %s ended without a pass, so none of %s trains; a later drift attempt starts no training, so they need "
            "a new base run",
            model_label(own),
            base,
            " and ".join(checks["over"]),
            GROUP,
        )
        return "over", []
    if checks["open"]:
        LOG.info(
            "%s trains with the other models of the drift training group on %s: waiting for the drift check of %s",
            model_label(own),
            base,
            " and ".join(checks["open"]),
        )
        return "waited", []
    gates = {own: (params["run_id"], params["features_run"], types, skipped)}
    for model, drift in drifts.items():
        marker, records = read_marker(s3, bucket, drift, deadline)
        gates[model] = (drift, features[model], *gate_types(marker, model, records))
    union = [hai_type for hai_type in HAI_TYPES if any(hai_type in gate[2] for gate in gates.values())]
    LOG.info(
        "the drift training group trains the union of its four gates on %s: %s (%s)",
        base,
        ", ".join(union) or "no type",
        "; ".join(f"{model_label(model)}: {', '.join(gates[model][2]) or 'none'}" for model in RESEARCH_MODELS),
    )
    for model in RESEARCH_MODELS:
        for hai_type, reason in gates[model][3].items():
            if hai_type not in union:
                LOG.info("%s", skip_line(model, hai_type, reason))
    requests = [request for model in RESEARCH_MODELS for request in training_requests(gates[model][0], params["mlflow"], model, gates[model][1], union)]
    reserve_training_runs(requests, base, params["run_id"], deadline)
    return "decided", requests


def training_requests(drift_run: str, mlflow: str, model: str, features_run: str, types: list[str]) -> list[dict[str, Any]]:
    """Return one request for ``training_dag`` that trains ``model`` on its own set for the given types, or none when the gate trains no type."""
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
        # The model whose drift this run checks and whose training it starts (orchestration.training_contract.MODELS).
        "model": Param(type="string", **model_param_schema()),
        # The run of the model's published set: the drift job reads that set (its features job must have passed) and the training run it starts fits on it.
        "features_run": Param(type="string", pattern=f"^{SET_RUN}$"),
        # The attempt of this model run's drift check: 1 is the run every model run has. The launch of a run is terminal once it ended, so a check that
        # failed starts again as attempt 2 or later, with the run ID that the attempt derives (training_contract.model_drift_run_id) and its own training run.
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
        types, skipped = gate_types(marker, params["model"], records)
        for record in records:
            if record.get("status") == "refused":
                LOG.warning("drift check of %s refused %s: %s", model_label(params["model"]), record["hai_type"], record.get("skip_reason"))
            if names := excluded_names(record):
                LOG.info(
                    "drift check of %s for %s did not compare %d features (all_missing_in_reference): %s",
                    params["model"],
                    record["hai_type"],
                    len(names),
                    ", ".join(names),
                )
        if params["model"] in RESEARCH_MODELS:
            outcome, requests = group_requests(s3, bucket, params, types, skipped, deadline)
        else:
            for hai_type, reason in skipped.items():
                LOG.info("%s", skip_line(params["model"], hai_type, reason))
            outcome, requests = "decided", training_requests(params["run_id"], params["mlflow"], params["model"], params["features_run"], types)
        context["ti"].xcom_push(key=dag_runtime.DECISION_KEY, value=dag_runtime.Decision(outcome=outcome, requests=len(requests)))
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
