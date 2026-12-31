"""E2E cases for ``dags/drift_monitoring_dag.py`` on synthetic drift records, with a declared stand-in for the Airflow SDK.

The real DAG file runs against stand-ins for ``airflow.sdk``, the standard provider's ``TriggerDagRunOperator`` and ``AirflowSkipException``, as the other
DAG cases do. The stand-ins record the graph the file declares and keep each task's function, so the cases run the real task bodies with a chosen DAG run
context. The launch library is stood in by a captured ``launch_step``. The task states that ``decide`` reads of the other models' drift runs come from the
in-memory Airflow API of ``scripts/orchestration/airflow_api_fake.py`` through the real runtime readers. The training launches that ``decide`` reads come
from the real launch store of the Airflow mode cases' rig (``scripts/orchestration/airflow_mode_cases.py``), written by its real preflight and launcher. The
generic cases use m3, which trains alone, as the Production model of every type. What this proves: the declared graph, the trigger arguments, the decision
from records, the training configuration against the real validators, that every model of a base trains the types that their Production models' drift records
name and that the four models of the drift training group (m1, m2, m4 and m6) start together. What it does not prove: that Airflow accepts the graph, maps
the trigger over the list, or starts ``training_dag``. That needs ``airflow dags test`` in the orchestration image.
"""

from __future__ import annotations

import hashlib
import http.client
import importlib
import importlib.util
import itertools
import json
import logging
import os
import re
import sys
from collections.abc import Callable
from contextlib import contextmanager
from enum import StrEnum
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, ClassVar
from unittest import mock

from botocore.exceptions import EndpointConnectionError, ReadTimeoutError, ResponseStreamingError

from monitoring import drift_gate
from monitoring.aws_cases import STAND_IN_DATA_KEY, MemoryS3
from orchestration.ecs_launch import FIELDS, LaunchError
from orchestration.training_contract import (
    DAG_PARAM_DEFAULTS,
    HAI_TYPES,
    LAUNCH_LANES,
    MODELS,
    RUN_ID,
    SET_RUN,
    base_run_of,
    model_drift_run_id,
    model_features_run_id,
    model_training_run_id,
    parameters_for,
    research_requests,
    route_run_conf,
    run_id_pattern,
    trained_run_id,
    training_family,
)
from scripts import data_key
from scripts.orchestration.airflow_api_fake import STATE_MODULES, Cluster, State
from scripts.orchestration.ecs_launch_fake import damaged_records

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "dags/drift_monitoring_dag.py"
DRIFT_RUN = "drift_mixed_effects_feed5eed"
FEATURES_RUN = "features_mixed_effects_feed5eed"
DRIFT_DAG = "drift_monitoring_dag"
BUCKET = "bucket-for-tests"
TRAINING_GROUP = ("m1", "m2", "m4", "m6")
Problems = list[str]
CONTEXT: dict[str, Any] = {}


class Rule(StrEnum):
    ALL_SUCCESS = "all_success"
    ALL_DONE = "all_done"
    NONE_FAILED_MIN_ONE_SUCCESS = "none_failed_min_one_success"


class SkipSignal(Exception):
    """The stand-in for AirflowSkipException."""


class Node:
    """A declared task: its settings, its function and its upstream task ids."""

    def __init__(self, task_id: str, settings: dict[str, Any], function: Callable[..., Any] | None = None) -> None:
        self.task_id, self.settings, self.function = task_id, settings, function
        self.upstream_task_ids: set[str] = set()

    def __rshift__(self, after: Node) -> Node:
        after.upstream_task_ids.add(self.task_id)
        return after


class Dag:
    current: ClassVar[Dag | None] = None

    def __init__(self, **settings: Any) -> None:
        self.settings = settings
        self.task_dict: dict[str, Node] = {}

    def __enter__(self) -> Dag:
        Dag.current = self
        return self

    def __exit__(self, *arguments: Any) -> None:
        Dag.current = None


class Param:
    def __init__(self, *arguments: Any, **settings: Any) -> None:
        self.default = arguments[0] if arguments else None
        self.settings = settings


def task(**settings: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    def decorate(function: Callable[..., Any]) -> Callable[..., Any]:
        def call(*arguments: Any, **keywords: Any) -> Any:
            if Dag.current is None:
                raise ValueError("a task was created outside its DAG")
            node = Node(settings["task_id"], settings, function)
            Dag.current.task_dict[node.task_id] = node
            return SimpleNamespace(operator=node)

        return call

    return decorate


class Operator(Node):
    """The stand-in for ``BranchPythonOperator`` and ``PythonSensor``: a task of the DAG that is built with its settings. Its callable is not run."""

    def __init__(self, **settings: Any) -> None:
        if Dag.current is None:
            raise ValueError("an operator was created outside its DAG")
        super().__init__(settings["task_id"], settings)
        Dag.current.task_dict[self.task_id] = self


class TriggerDagRunOperator(Operator):
    """Record a trigger that is built with its settings, or ``partial(...).expand_kwargs(source)`` as one mapped task fed by the source task."""

    @staticmethod
    def partial(**settings: Any) -> SimpleNamespace:
        def expand_kwargs(source: Any) -> Node:
            node = TriggerDagRunOperator(**settings)
            node.upstream_task_ids.add(source.operator.task_id)
            return node

        return SimpleNamespace(expand_kwargs=expand_kwargs)


def modules() -> dict[str, ModuleType]:
    sdk = ModuleType("airflow.sdk")
    for name, value in (
        ("DAG", Dag),
        ("Param", Param),
        ("TriggerRule", Rule),
        ("Asset", str),
        ("task", task),
        ("get_current_context", lambda: CONTEXT["context"]),
    ):
        setattr(sdk, name, value)
    exceptions, trigger = ModuleType("airflow.sdk.exceptions"), ModuleType("airflow.providers.standard.operators.trigger_dagrun")
    branch, sensor = ModuleType("airflow.providers.standard.operators.python"), ModuleType("airflow.providers.standard.sensors.python")
    for module, name, value in (
        (exceptions, "AirflowSkipException", SkipSignal),
        (trigger, "TriggerDagRunOperator", TriggerDagRunOperator),
        (branch, "BranchPythonOperator", Operator),
        (sensor, "PythonSensor", Operator),
    ):
        setattr(module, name, value)
    names = ("airflow", "airflow.providers", "airflow.providers.standard", "airflow.providers.standard.operators", "airflow.providers.standard.sensors")
    return {
        **{name: ModuleType(name) for name in names},
        "airflow.sdk": sdk,
        "airflow.sdk.exceptions": exceptions,
        **STATE_MODULES,
        "airflow.providers.standard.operators.trigger_dagrun": trigger,
        "airflow.providers.standard.operators.python": branch,
        "airflow.providers.standard.sensors.python": sensor,
    }


@contextmanager
def loaded_dag(file: Path = DAG_FILE) -> Any:
    """Load a real DAG file (the drift DAG by default) against the stand-ins and give back its module. The real ``orchestration.dag_runtime`` is restored
    afterwards."""
    previous = sys.modules.pop("orchestration.dag_runtime", None)
    try:
        with mock.patch.dict(sys.modules, modules()):
            specification = importlib.util.spec_from_file_location("dag_under_test", file)
            if specification is None or specification.loader is None:
                raise ValueError("the DAG file has no import specification")
            module = importlib.util.module_from_spec(specification)
            specification.loader.exec_module(module)
            yield module
    finally:
        sys.modules.pop("orchestration.dag_runtime", None)
        if previous is not None:
            sys.modules["orchestration.dag_runtime"] = previous


def record(
    hai_type: str,
    *,
    run: str = DRIFT_RUN,
    status: str = "checked",
    triggered: bool = False,
    population: str = "primary",
    excluded: tuple[str, ...] = (),
    legacy: bool = False,
) -> dict[str, Any]:
    """A drift record in the shape the drift task writes now (schema version 3); ``legacy`` is the version 1 shape of a run
    stored before the field existed."""
    found = {
        "schema_version": 1 if legacy else 3,
        "kind": "drift_record",
        "run_id": run,
        "hai_type": hai_type,
        "population": population,
        "status": status,
        "skip_reason": {"skipped": "no_new_window", "refused": "feature_all_missing"}.get(status),
        "triggered": triggered,
    }
    return found if legacy else found | {"excluded_features": [{"name": name, "reason": "all_missing_in_reference"} for name in excluded]}


def bucket_with(
    records: list[dict[str, Any]],
    *,
    marker: bool = True,
    marker_run: str = DRIFT_RUN,
    raw: dict[str, bytes] | None = None,
    unmonitored: dict[str, str] | None = None,
    model: str = "m3",
    gated: bool = True,
    whole: bool = True,
) -> MemoryS3:
    """An in-memory bucket as the task's publish phase leaves it: the records, then the marker that names them and, for a run of one model, the gate's
    decision of that model (``monitoring.drift_gate``). The task judges the six types: a type that the case leaves out has no new window, unless the case
    wants the gap (``whole``)."""
    s3 = MemoryS3()
    named = {*(item["hai_type"] for item in records), *(unmonitored or {})}
    quiet = [record(hai_type, status="skipped") for hai_type in HAI_TYPES if whole and hai_type not in named]
    publish(s3, [*records, *quiet], marker=marker, marker_run=marker_run, raw=raw, unmonitored=unmonitored, model=model, gated=gated)
    return s3


def publish(
    s3: MemoryS3,
    records: list[dict[str, Any]],
    *,
    drift_run: str = DRIFT_RUN,
    marker: bool = True,
    marker_run: str | None = None,
    raw: dict[str, bytes] | None = None,
    unmonitored: dict[str, str] | None = None,
    model: str = "m3",
    gated: bool = True,
    production: dict[str, str] | None = None,
) -> None:
    """Add one drift run's records and marker to the bucket, as the task's publish phase does. ``production`` has the model of each type's Production version;
    without it that is the run's own model for each type that has one."""
    bodies = {f"drift_{item['hai_type']}.json": (json.dumps(item) + "\n").encode() for item in records}
    sums = {name: hashlib.sha256(body).hexdigest() for name, body in bodies.items()}
    bodies.update(raw or {})
    for name, body in bodies.items():
        s3.put_object(Bucket=BUCKET, Key=f"drift/{drift_run}/{name}", Body=body)
        sums.setdefault(name, hashlib.sha256(body).hexdigest())
    if marker:
        document: dict[str, Any] = {
            "run_id": marker_run or drift_run,
            "monitored": [item["hai_type"] for item in records],
            "unmonitored": dict(unmonitored or {}),
            "files": sums,
        }
        if gated:
            judged = [*document["monitored"], *(name for name, reason in document["unmonitored"].items() if reason != "no_production_model")]
            document["production"] = dict.fromkeys(judged, model) if production is None else production
            document |= {"model": model, "gate": drift_gate.decide(model, document, {item["hai_type"]: item for item in records})}
        s3.put_object(Bucket=BUCKET, Key=f"drift/{drift_run}/_complete.json", Body=json.dumps(document).encode())


class Pushes:
    """The task instance of a running ``decide``: the values that it leaves beside its return value, by key."""

    def __init__(self) -> None:
        self.left: dict[str, Any] = {}

    def xcom_push(self, key: str, value: Any) -> None:
        self.left[key] = value


def decide(module: Any, s3: MemoryS3, *, mlflow: str = "aws", model: str = "m3") -> list[dict[str, Any]]:
    """Run the real ``decide`` task body for the DRIFT_RUN of one model run's set against the in-memory bucket. Airflow holds no other drift run of the
    base, and no verdict of it is stored."""
    params = {"run_id": DRIFT_RUN, "mode": "real", "mlflow": mlflow, "model": model, "features_run": FEATURES_RUN}
    CONTEXT["context"] = {"params": params, "ti": Pushes()}
    with (
        mock.patch.dict(os.environ, {"HAI_LAUNCH_BUCKET": BUCKET}),
        mock.patch.object(module, "s3_client", return_value=s3),
        mock.patch.object(module.dag_runtime, "airflow_call", Cluster()),
        mock.patch.object(module.dag_runtime, "launch_module", return_value=SimpleNamespace(bind_verdict=lambda *_: None)),
    ):
        os.environ.pop("DATA_BUCKET_NAME", None)
        result: list[dict[str, Any]] = module.dag.task_dict["decide"].function()
    return result


def decide_reads_the_launch_bucket(folder: Path) -> Problems:
    """The services environment names the data bucket in HAI_LAUNCH_BUCKET (infra/services/airflow.tf) and sets no DATA_BUCKET_NAME, so decide reads it."""
    with loaded_dag() as module:
        CONTEXT["context"] = {"params": {"run_id": DRIFT_RUN, "mode": "real", "mlflow": "aws", "model": "m3", "features_run": FEATURES_RUN}}
        s3 = bucket_with([record("HAI_1")])
        with mock.patch.dict(os.environ, {"DATA_BUCKET_NAME": BUCKET}), mock.patch.object(module, "s3_client", return_value=s3):
            os.environ.pop("HAI_LAUNCH_BUCKET", None)
            try:
                module.dag.task_dict["decide"].function()
            except RuntimeError as error:
                if "HAI_LAUNCH_BUCKET" not in str(error):
                    return [f"the refusal does not name HAI_LAUNCH_BUCKET: {error}"]
            else:
                return ["decide read a bucket without HAI_LAUNCH_BUCKET"]
    text = (ROOT / "infra/services/airflow.tf").read_text()
    if "HAI_LAUNCH_BUCKET" not in text:
        return ["the services environment no longer sets HAI_LAUNCH_BUCKET"]
    return []


def graph_is_declared(folder: Path) -> Problems:
    with loaded_dag() as module:
        dag = module.dag
        nodes = dag.task_dict
        expected = {"drift_run": set(), "decide": {"drift_run"}, "trigger_training": {"decide"}}
        problems = []
        if {name: node.upstream_task_ids for name, node in nodes.items()} != expected:
            problems.append(f"the graph is { ({name: sorted(node.upstream_task_ids) for name, node in nodes.items()}) }")
        wanted = {"schedule": None, "catchup": False, "max_active_runs": 1, "default_args": {"retries": 0}, "dag_id": "drift_monitoring_dag"}
        problems += [f"DAG setting {key} is {dag.settings.get(key)!r}, expected {value!r}" for key, value in wanted.items() if dag.settings.get(key) != value]
        trigger = nodes["trigger_training"].settings
        wanted_trigger = {"trigger_dag_id": "training_dag", "wait_for_completion": False, "reset_dag_run": False, "skip_when_already_exists": True}
        problems += [f"trigger setting {key} is {trigger.get(key)!r}, expected {value!r}" for key, value in wanted_trigger.items() if trigger.get(key) != value]
        timeout, limit = nodes["decide"].settings.get("execution_timeout"), getattr(module, "READS_LIMIT", None)
        if timeout is None or limit is None or not limit < timeout:
            problems.append(f"decide has the execution timeout {timeout} and the read limit {limit}: the reads must end before the task is stopped")
        if trigger.get("fail_when_dag_is_paused") is not True:
            problems.append("a trigger of a paused training_dag would pass silently")
        params = dag.settings["params"]
        if params["run_id"].settings.get("pattern") != f"^{run_id_pattern('drift', qualified=True)}$" or params["mode"].settings.get("enum") != ["real"]:
            problems.append("the run_id pattern differs from the training DAG's or the mode is not real only")
        if params["features_run"].default is not None or params["features_run"].settings.get("pattern") != f"^{SET_RUN}$":
            problems.append("the features_run is not a required run ID: the drift check reads one published set, never the latest")
        return problems


def the_docstring_names_the_outcomes(folder: Path) -> Problems:
    """An operator reads the DAG's text in Airflow. It names the three states of a type, what can train besides drift, and both ways a run ends without a
    marker: every type was refused, or the job passed its deadline."""
    with loaded_dag() as module:
        text = " ".join(str(module.__doc__).split())
    wanted = (
        "``checked``",
        "``skipped``",
        "``refused``",
        "``feature_schema_changed``",
        "Production model",
        "``every_type_refused``",
        "``timeout``",
        "``deadline``",
    )
    return [f"the DAG's text does not name {word}" for word in wanted if word not in text]


def one_drifted_type_starts_one_training_run(folder: Path) -> Problems:
    with loaded_dag() as module:
        requests = decide(module, bucket_with([record("HAI_1", triggered=True), record("HAI_2"), record("HAI_3", status="skipped")]))
        if len(requests) != 1:
            return [f"expected one trigger request, got {len(requests)}"]
        request = requests[0]
        training = {
            "features_run": FEATURES_RUN,
            "population": "primary",
            "hai_types": ["HAI_1"],
            "trigger": f"drift:{DRIFT_RUN}",
            "mlflow": "aws",
            "model": "m3",
            "base_run": base_run_of(FEATURES_RUN),
        }
        problems = []
        if request["trigger_run_id"] != request["conf"]["run_id"]:
            problems.append(f"the trigger run id is {request['trigger_run_id']}")
        if request["conf"] != {"run_id": request["conf"]["run_id"], "mode": "real", **training}:
            problems.append(f"the training conf is not the run, the real mode and the training parameters: {request['conf']}")
        if not re.fullmatch(RUN_ID, request["conf"]["run_id"]) or request["conf"]["run_id"] == DRIFT_RUN:
            problems.append("the training run id is malformed or equals the drift run id")
        if request["conf"]["run_id"] != model_training_run_id(DRIFT_RUN, "m3"):
            problems.append("the training run id is not the model's own, derived from the drift run and the model (the chain gate binds that run)")
        return problems


def aws_decision_reaches_a_training_request(folder: Path) -> Problems:
    """With the aws lane (the only one a launched DAG step accepts), a drifted type becomes a training request whose parameters the
    training DAG's launch step accepts, instead of an error before the request is built."""
    with loaded_dag() as module:
        try:
            requests = decide(module, bucket_with([record("HAI_2", triggered=True)]), mlflow="aws")
        except Exception as error:
            return [f"decide raised before the training request with mlflow=aws: {type(error).__name__}: {error}"]
        if len(requests) != 1 or requests[0]["conf"].get("mlflow") != "aws":
            return [f"expected one training request on the aws lane, got {requests}"]
        conf = requests[0]["conf"]
        try:
            parameters_for(
                "training_dag", {name: conf[name] for name in ("features_run", "population", "hai_types", "trigger", "mlflow", "model")}, LAUNCH_LANES
            )
        except ValueError as error:
            return [f"the training DAG's launch step would refuse the request: {error}"]
        return []


def local_lane_is_refused_by_name(folder: Path) -> Problems:
    """A drift run that names mlflow=local is refused by name: a launched training step would refuse it anyway, so no request carries it."""
    with loaded_dag() as module:
        try:
            requests = decide(module, bucket_with([record("HAI_1", triggered=True)]), mlflow="local")
        except ValueError as error:
            return [] if "mlflow=aws" in str(error) else [f"the refusal does not name the aws lane: {error}"]
        return [f"a drift run on the local lane built training requests: {requests}"]


def several_drifted_types_share_one_run(folder: Path) -> Problems:
    with loaded_dag() as module:
        requests = decide(module, bucket_with([record("HAI_4", triggered=True), record("HAI_1", triggered=True), record("HAI_2")]))
        types = requests[0]["conf"]["hai_types"] if requests else None
        return [] if len(requests) == 1 and types == ["HAI_1", "HAI_4"] else [f"expected one run for HAI_1 and HAI_4, got {types} in {len(requests)} requests"]


def quiet_records_start_nothing(folder: Path) -> Problems:
    with loaded_dag() as module:
        requests = decide(module, bucket_with([record("HAI_1"), record("HAI_2", status="skipped"), record("HAI_3")]))
        return [] if requests == [] else [f"quiet records started {requests}"]


def a_model_without_a_production_model_trains_every_type(folder: Path) -> Problems:
    """Q11: a model with no Production model yet trains. Nothing is monitored (the marker names no record) and the gate's decision starts the training."""
    with loaded_dag() as module:
        requests = decide(module, bucket_with([], unmonitored=dict.fromkeys(HAI_TYPES, "no_production_model")))
        types = requests[0]["conf"]["hai_types"] if requests else None
        return [] if len(requests) == 1 and types == list(HAI_TYPES) else [f"expected one run for every type, got {types} in {len(requests)} requests"]


def a_changed_schema_trains_beside_a_drifted_type(folder: Path) -> Problems:
    """Q11: a type whose feature schema changed trains though its model is not monitored, and shares the run with a drifted type; a quiet type does not."""
    with loaded_dag() as module:
        records = [record("HAI_1", triggered=True), record("HAI_3")]
        requests = decide(module, bucket_with(records, unmonitored={"HAI_2": "feature_schema_changed"}))
        types = requests[0]["conf"]["hai_types"] if requests else None
        return [] if len(requests) == 1 and types == ["HAI_1", "HAI_2"] else [f"expected one run for HAI_1 and HAI_2, got {types} in {len(requests)} requests"]


def a_skip_names_its_reason(folder: Path) -> Problems:
    """A model that does not train starts nothing and says why for each type, in the task log."""
    lines: list[str] = []

    class Capture(logging.Handler):
        def emit(self, entry: logging.LogRecord) -> None:
            lines.append(entry.getMessage())

    with loaded_dag() as module:
        logger = logging.getLogger(module.__name__)
        handler = Capture(level=logging.INFO)
        previous = logger.level
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        try:
            requests = decide(module, bucket_with([record("HAI_1"), record("HAI_2", status="skipped")]))
        finally:
            logger.removeHandler(handler)
            logger.setLevel(previous)
    text = " ".join(lines)
    problems = [] if requests == [] else [f"quiet records started {requests}"]
    return problems + [f"the log does not name the skip reasons not_drifted and no_new_window: {lines}"] * (
        not ("not_drifted" in text and "no_new_window" in text)
    )


def a_notice_names_the_excluded_features(folder: Path) -> Problems:
    """A record with excluded features starts no extra run and is told in the task log, by type, feature name and reason."""
    lines: list[str] = []

    class Capture(logging.Handler):
        def emit(self, entry: logging.LogRecord) -> None:
            lines.append(entry.getMessage())

    with loaded_dag() as module:
        logger = logging.getLogger(module.__name__)
        handler = Capture(level=logging.INFO)
        previous = logger.level
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        try:
            requests = decide(module, bucket_with([record("HAI_1", excluded=("c142__value__number", "c145__value__number")), record("HAI_2")]))
        finally:
            logger.removeHandler(handler)
            logger.setLevel(previous)
    named = [
        line for line in lines if "HAI_1" in line and "c142__value__number" in line and "c145__value__number" in line and "all_missing_in_reference" in line
    ]
    problems = [] if requests == [] else [f"quiet records started {requests}"]
    problems += [] if named else [f"the log does not name the type, the excluded features and the reason: {lines}"]
    return problems + (
        [f"the log names excluded features of a type that has none: {lines}"] if any("HAI_2" in line and "excluded" in line for line in lines) else []
    )


def a_refused_type_is_named_and_the_others_train(folder: Path) -> Problems:
    """A refused record trains nothing for its type and holds no other type back. The task log names the type and the reason as a warning."""
    lines: list[str] = []

    class Capture(logging.Handler):
        def emit(self, entry: logging.LogRecord) -> None:
            lines.append(f"{entry.levelname} {entry.getMessage()}")

    with loaded_dag() as module:
        logger = logging.getLogger(module.__name__)
        handler = Capture(level=logging.WARNING)
        logger.addHandler(handler)
        try:
            requests = decide(module, bucket_with([record("HAI_1", status="refused"), record("HAI_2", triggered=True)]))
        finally:
            logger.removeHandler(handler)
    types = [request["conf"]["hai_types"] for request in requests]
    problems = [] if types == [["HAI_2"]] else [f"the training requests cover {types}, expected HAI_2 only"]
    named = [line for line in lines if "HAI_1" in line and "feature_all_missing" in line and "HAI_2" not in line]
    return problems + ([] if named else [f"no warning names the refused type and its reason: {lines}"])


class FailedRead(Exception):
    """What boto3 raises for a read that S3 answers with an error code. The text of such an answer can name an account."""

    def __init__(self, code: str) -> None:
        super().__init__("synthetic answer with an account detail 7f3a")
        self.response = {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": {"SlowDown": 503, "AccessDenied": 403}.get(code, 400)}}


class FailingReads(MemoryS3):
    """A bucket whose first ``failures`` reads raise ``error``."""

    def __init__(self, held: MemoryS3, failures: int, error: Exception) -> None:
        super().__init__()
        self.objects, self.failures, self.error = held.objects, failures, error
        self.reads = 0

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        self.reads += 1
        if self.reads <= self.failures:
            raise self.error
        return super().get_object(**arguments)


def a_failed_read_is_tried_again(folder: Path) -> Problems:
    """The first read of the marker is throttled, or gets no answer or a cut one, and the second succeeds: the decision is the one of a run with no fault."""
    lost = (EndpointConnectionError(endpoint_url="synthetic"), ReadTimeoutError(endpoint_url="synthetic"), ResponseStreamingError(error="synthetic"))
    problems = []
    with loaded_dag() as module, mock.patch.object(module.dag_runtime, "SLEEP", lambda seconds: None):
        held = bucket_with([record("HAI_1", triggered=True)])
        for fault in (FailedRead("SlowDown"), ConnectionResetError("synthetic"), *lost):
            try:
                requests = decide(module, FailingReads(held, 1, fault))
            except RuntimeError as error:
                problems.append(f"one failed read ({type(fault).__name__}) ended the decision: {error}")
                continue
            if requests != decide(module, held) or len(requests) != 1:
                problems.append(f"the decision after a failed read ({type(fault).__name__}) is {requests}")
    return problems


def a_lasting_read_error_names_itself(folder: Path) -> Problems:
    """A read that keeps failing ends after a bounded number of tries. A refusal of S3, or an error that is not a failed read, ends after the first. The error
    names the object, with the HTTP status and the type of the error or the denial of the read, and never a text of the answer, its code among them."""
    problems = []
    with loaded_dag() as module, mock.patch.object(module.dag_runtime, "SLEEP", lambda seconds: None):
        for fault, name, reads in (
            (FailedRead("SlowDown"), "HTTP status 503, FailedRead", 3),
            (FailedRead("AccessDenied"), "AccessDenied", 1),
            (FailedRead("synthetic_code_7f3a"), "HTTP status 400, FailedRead", 1),
            (KeyError("7f3a"), "KeyError", 1),
        ):
            s3 = FailingReads(bucket_with([record("HAI_1", triggered=True)]), 100, fault)
            try:
                requests = decide(module, s3)
            except RuntimeError as error:
                text = str(error)
                problems += [] if name in text and "_complete.json" in text else [f"the error does not name the object and {name}: {text}"]
                problems += [f"the error repeats the answer's text: {text}"] if "7f3a" in text else []
            else:
                problems.append(f"a bucket that cannot be read started {requests}")
            problems += [] if s3.reads == reads else [f"the marker was read {s3.reads} times after {name}, expected {reads}"]
    return problems


class Answers(Cluster):
    """The Airflow API of ``held``, whose first calls end with ``first``: each is an error that the call raises or an answer that it gives."""

    def __init__(self, held: Cluster, *first: Exception | tuple[int, Any]) -> None:
        super().__init__()
        vars(self).update(vars(held))
        self.first = list(first)
        self.asked: list[str] = []

    def __call__(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
        self.asked.append(path)
        if self.first:
            answer = self.first.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer
        return super().__call__(method, path, body)


def last_of_the_group(types: Judged | None = None) -> PromotionBase:
    """A base on which the other three drift runs of the group decided and the last one passed its drift check."""
    world = PromotionBase(types)
    for model in TRAINING_GROUP[:-1]:
        world.run(model)
    world.drift_task(TRAINING_GROUP[-1], "success")
    return world


def a_failed_airflow_read_is_tried_again(folder: Path) -> Problems:
    """One read of the Airflow API gets no answer, a cut one or a server error while the last drift run of the group reads the others: all four trainings still
    start."""
    problems = []
    world = last_of_the_group()
    held = world.airflow
    faults: tuple[Exception | tuple[int, Any], ...] = (ConnectionResetError("synthetic lost connection"), http.client.IncompleteRead(b""), (503, {}))
    for fault in faults:
        world.airflow = api = Answers(held, fault)
        try:
            problems += request_problems(world, world.decide(TRAINING_GROUP[-1]))
        except RuntimeError as error:
            problems.append(f"one failed read ({fault}) ended the decision: {error}")
        problems += ["no read of the Airflow API failed: the case proves nothing"] if api.first else []
    return problems


def a_wrong_airflow_answer_ends_the_decision(folder: Path) -> Problems:
    """The Airflow API answers the read of a sibling's drift run with a refusal, or with a record that has no state, no settings or a state that a DAG run
    cannot have. The next answer would be that Airflow holds no such run. The decision ends at the first answer and does not take the sibling as absent or
    passed. Every record that cannot be read ends in the one error of the reader."""
    problems = []
    world = last_of_the_group()
    held = world.airflow
    sibling = drift_run_of_model(TRAINING_GROUP[0])
    _, right = held("GET", f"/api/v2/dags/{DRIFT_DAG}/dagRuns/{sibling}")
    for what, answer, reason in (
        ("no state", (200, {name: value for name, value in right.items() if name != "state"}), "answered 200"),
        ("no settings", (200, {name: value for name, value in right.items() if name != "conf"}), "answered 200"),
        ("the state of a task", (200, {**right, "state": "skipped"}), "answered 200"),
        ("a refusal", (403, {}), "answered 403"),
    ):
        world.airflow = api = Answers(held, answer, (404, {}))
        try:
            problems.append(f"{what}: the answer was passed over and the decision asked for {len(world.decide(TRAINING_GROUP[-1]))} runs")
        except RuntimeError as error:
            named = reason in str(error) and sibling in str(error) and ("in a form that this reader does not know" in str(error)) == (answer[0] == 200)
            problems += [] if named else [f"{what}: the error does not name the run and {reason}: {error}"]
        problems += [] if len(api.asked) == 1 else [f"{what}: the API was asked {len(api.asked)} times, expected once"]
    return problems


class DeniedReads(MemoryS3):
    """The bucket of ``held`` for a role that may read the prefix and not list it: S3 answers AccessDenied for an object that does not exist."""

    def __init__(self, held: MemoryS3) -> None:
        super().__init__()
        vars(self).update(vars(held))

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        if (arguments["Bucket"], arguments["Key"]) not in self.objects:
            raise FailedRead("AccessDenied")
        return super().get_object(**arguments)


def a_deleted_sibling_run_is_not_waited_for(folder: Path) -> Problems:
    """Somebody deleted the drift run of a sibling whose check had passed: Airflow holds no such run and the bucket holds its marker. No run would ask for the
    training, so the last decision ends by name with the way on. A sibling that has no marker has not started yet: the decision waits for it, also when S3
    answers AccessDenied for an absent object, and so it does for a run that Airflow creates while the decision reads the bucket."""
    problems = []
    for denied in (False, True):
        for gone in TRAINING_GROUP[:-1]:
            world = last_of_the_group()
            world.s3 = DeniedReads(world.s3) if denied else world.s3
            sibling = drift_run_of_model(gone)
            del world.airflow.runs[(DRIFT_DAG, sibling)]
            try:
                asked = len(world.decide(TRAINING_GROUP[-1]))
                problems.append(f"{gone}: the decision asked for {asked} runs and no run asks for the training: {world.lines[-1:]}")
            except RuntimeError as error:
                problems += [] if sibling in str(error) and "new base run" in str(error) else [f"{gone}: the error names too little: {error}"]
        world = PromotionBase()
        world.s3 = DeniedReads(world.s3) if denied else world.s3
        for model in TRAINING_GROUP[:-1]:
            if requests := world.run(model):
                problems.append(f"{model} asked for {len(requests)} runs before the others ran")
        if not all("no such run yet" in line for line in world.lines if "waiting" in line) or sum("waiting" in line for line in world.lines) != 3:
            problems.append(f"the decisions do not say that they wait for a run that is not there: {world.lines}")
        problems += request_problems(world, world.run(TRAINING_GROUP[-1]))
    world = last_of_the_group()
    world.airflow = Answers(world.airflow, (404, {}))
    problems += request_problems(world, world.decide(TRAINING_GROUP[-1]))
    return problems


class ChangedLists(Cluster):
    """The Airflow API of ``held``, whose task lists hold the rows that ``change`` makes of the real ones, with a total that fits them."""

    def __init__(self, held: Cluster, change: Callable[[list[Any]], list[Any]]) -> None:
        super().__init__()
        vars(self).update(vars(held))
        self.change = change

    def __call__(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
        status, answer = super().__call__(method, path, body)
        if "task_instances" not in answer:
            return status, answer
        rows = self.change(answer["task_instances"])
        return status, {"task_instances": rows, "total_entries": len(rows)}


def a_task_list_that_does_not_give_the_siblings_check_ends_the_decision(folder: Path) -> Problems:
    """Somebody deleted task instances of a sibling's drift run: all of them or its check. The decision ends with an error that names the list. It starts no
    run and never takes the sibling as not finished."""
    problems = []
    world = last_of_the_group()
    held = world.airflow
    changes: tuple[tuple[str, Callable[[list[Any]], list[Any]]], ...] = (
        ("no row", lambda rows: []),
        ("only decide rows", lambda rows: [row for row in rows if row["task_id"] == "decide"]),
    )
    for what, change in changes:
        world.airflow = ChangedLists(held, change)
        try:
            problems.append(f"a task list with {what} was read and the decision asked for {len(world.decide(TRAINING_GROUP[-1]))} runs")
        except RuntimeError as error:
            problems += [] if "the task list of" in str(error) else [f"a task list with {what}: the error does not name the list: {error}"]
    world.airflow = ChangedLists(held, list)
    return problems + request_problems(world, world.decide(TRAINING_GROUP[-1]))


def state_text(state: str | None) -> str:
    return state or "null"


def a_sibling_that_is_not_finished_asks_for_the_training_itself(folder: Path) -> Problems:
    """The drift check of one group model is in each state that Airflow counts as unfinished, null (a run that was just created) among them, when the other
    three decide. Each of the three starts nothing and names the run it waits for. That run then passes its check, and its own ``decide``, which had not run,
    asks for all four trainings: no training is left out."""
    problems = []
    for state in sorted(State.unfinished, key=state_text):
        world = PromotionBase()
        waited = world.drift_task("m2", "running")
        world.airflow.task_states[(DRIFT_DAG, waited, "drift_run")] = [state]
        for model in ("m1", "m4", "m6"):
            if requests := world.run(model):
                problems.append(f"{state_text(state)}: {model} asked for {len(requests)} runs before the check of m2 ended")
        if sum("waiting" in line and waited in line for line in world.lines) != 3:
            problems.append(f"{state_text(state)}: the three do not name the run they wait for: {world.lines}")
        problems += [f"{state_text(state)}: {problem}" for problem in request_problems(world, world.run("m2"))]
    return problems


def a_sibling_whose_check_ended_without_a_pass_is_not_waited_for(folder: Path) -> Problems:
    """The drift check of one group model ended in each final state that is no pass. The last decision starts nothing, and its log warns that the check ended,
    with its state, and that the group needs a new base run. It does not say that it waits: no run will ask for the training."""
    problems = []
    for state in sorted(State.finished - {"success"}):
        world = PromotionBase()
        failed = world.run_failed("m6", state)
        requests = [*world.run("m1"), *world.run("m2")]
        world.lines.clear()
        requests += world.run("m4")
        if requests or world.trainings:
            problems.append(f"{state}: the group trained: {sorted(world.trainings)}")
        if any("waiting" in line for line in world.lines) or not any(all(part in line for part in (failed, state, "new base run")) for line in world.lines):
            problems.append(f"{state}: the last decision says {world.lines}")
    return problems


def a_decision_says_what_it_did(folder: Path) -> Problems:
    """Beside its requests each ``decide`` leaves what it did about the training of its own model: it waited for a check, it was over (a check that it needs
    ended without a pass, or this run is a later attempt) or it decided, with the number of its requests. An empty list of requests alone does not tell these
    apart. Apart from the outcome it says whether every judge's check passed and no type trains (``quiet``)."""
    problems = []

    def left(world: PromotionBase, model: str, outcome: str, requests: int, attempt: int | None = None, quiet: bool = False) -> None:
        world.run(model, attempt=attempt)
        found = world.airflow.decisions[(DRIFT_DAG, drift_run_of_model(model, attempt))]
        if found != {"outcome": outcome, "requests": requests, "quiet": quiet}:
            problems.append(f"{model} left {found}, expected {outcome} with {requests} requests and quiet {quiet}")

    for types, asked in ((DRIFTED_TYPES, 4), (QUIET_TYPES, 0)):
        world = PromotionBase(types)
        for model in TRAINING_GROUP[:-1]:
            left(world, model, "waited", 0, quiet=not asked and model == "m4")  # the last judge
        left(world, TRAINING_GROUP[-1], "decided", asked, quiet=not asked)
        left(world, "m2", "over", 0, attempt=2)
    world = PromotionBase()
    world.run_failed("m6", "failed")
    left(world, "m1", "over", 0)
    for judge, outcome, quiet in (("m1", "over", True), ("m2", "over", False)):
        world = PromotionBase(judged(**{hai_type: (judge, "no_new_window") for hai_type in HAI_TYPES}))
        for model in ("m2", "m6"):
            world.run_failed(model, "failed")
        left(world, "m1", outcome, 0, quiet=quiet)
    with loaded_dag() as module:
        for triggered in (True, False):
            requests = decide(module, bucket_with([record("HAI_1", triggered=triggered)]))
            found = CONTEXT["context"]["ti"].left
            if found != {"decision": {"outcome": "decided", "requests": int(triggered), "quiet": not triggered}} or len(requests) != int(triggered):
                problems.append(f"m3 left {found} beside {len(requests)} requests")
    return problems


class Clock:
    """The clock and the wait of ``dag_runtime``, without waiting."""

    def __init__(self) -> None:
        self.now = 0.0

    def read(self) -> float:
        return self.now

    def pass_time(self, seconds: float) -> None:
        self.now += seconds


class SlowS3(MemoryS3):
    """The bucket of ``held``. Each read takes ``seconds`` and, with ``fails_first``, the first read of every object gets no answer."""

    def __init__(self, held: MemoryS3, clock: Clock, seconds: float, *, fails_first: bool) -> None:
        super().__init__()
        self.objects, self.clock, self.seconds, self.fails_first = held.objects, clock, seconds, fails_first
        self.started: list[tuple[float, str]] = []

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        first = arguments["Key"] not in [key for _, key in self.started]
        self.started.append((self.clock.now, arguments["Key"]))
        if self.fails_first and not first:
            return super().get_object(**arguments)
        self.clock.pass_time(self.seconds)
        if self.fails_first:
            raise ConnectionResetError("synthetic")
        return super().get_object(**arguments)


class SlowAirflow(Answers):
    """The Airflow API of ``held``, whose first call of every path takes ``seconds`` and gets no answer."""

    def __init__(self, held: Cluster, clock: Clock, seconds: float) -> None:
        super().__init__(held)
        self.time, self.seconds = clock, seconds

    def __call__(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
        if path not in self.asked:
            self.asked.append(path)
            self.time.pass_time(self.seconds)
            raise ConnectionResetError("synthetic")
        return super().__call__(method, path, body)


def the_reads_of_a_decision_end_before_its_task(folder: Path) -> Problems:
    """The last drift run of the group reads its own marker, those of three judges and the records of each, and three siblings. A type whose baseline was
    refused before its manifest was read has a record in every marker, so four markers hold 15 records. When every one of these reads loses its first try,
    the decision still ends within its read limit. When each read takes a minute, no read starts after the limit and the decision fails by name before the
    task's timeout."""
    with loaded_dag() as module:
        limit, timeout = module.READS_LIMIT.total_seconds(), module.dag.task_dict["decide"].settings["execution_timeout"].total_seconds()
    problems = []
    unread: Judged = dict.fromkeys(HAI_TYPES[3:], (None, "refused"))
    world = last_of_the_group({"HAI_1": ("m1", "drifted"), "HAI_2": ("m2", "drifted"), "HAI_3": ("m4", "drifted"), **unread})
    held = world.s3
    for fails_first, seconds in ((False, 60.0), (True, 10.0)):
        world.clock = clock = Clock()
        world.s3 = s3 = SlowS3(held, clock, seconds, fails_first=fails_first)
        if fails_first:
            world.airflow = SlowAirflow(world.airflow, clock, seconds)
        failure = ""
        try:
            requests = world.decide(TRAINING_GROUP[-1])
        except RuntimeError as error:
            failure = str(error)
        objects = {key for _, key in s3.started}
        if fails_first and (failure or request_problems(world, requests) or len(objects) != 19 or not 25 * 15 <= clock.now < limit):
            problems.append(f"with one lost try for each read the decision took {clock.now} s for {len(objects)} objects and ended with {failure!r}")
        if not fails_first and ("limit" not in failure or max(start for start, _ in s3.started) >= limit or clock.now >= timeout):
            problems.append(f"slow reads ended at {clock.now} s with {failure!r}; the limit is {limit} s and the task's timeout {timeout} s")
    return problems


def the_bucket_client_makes_one_bounded_try(folder: Path) -> Problems:
    """The S3 client of ``decide`` gives one try at most 15 seconds and never repeats it: ``decide`` counts the tries and holds the deadline."""
    held: dict[str, Any] = {}

    class S3Hook:
        def __init__(self, **settings: Any) -> None:
            held.update(settings)

        def get_conn(self) -> None:
            return None

    with loaded_dag() as module, mock.patch.dict(sys.modules, {"airflow.providers.amazon.aws.hooks.s3": SimpleNamespace(S3Hook=S3Hook)}):
        module.s3_client()
    config = held.get("config")
    if config is None:
        return ["the client takes the SDK's own timeouts and repeats"]
    found = (config.get("connect_timeout"), config.get("read_timeout"), config.get("retries", {}).get("total_max_attempts"))
    return [] if found == (5, 10, 1) else [f"the client connects, reads and tries {found}"]


def replays_a_legacy_record(folder: Path) -> Problems:
    """A run stored by the drift task before the hospital rule (schema version 2) or before ``excluded_features`` existed (version 1) is read again by
    ``decide`` as it always was: the decision is the gate's, and no notice names an exclusion."""
    lines: list[str] = []

    class Capture(logging.Handler):
        def emit(self, entry: logging.LogRecord) -> None:
            lines.append(entry.getMessage())

    with loaded_dag() as module:
        logger = logging.getLogger(module.__name__)
        handler = Capture(level=logging.INFO)
        previous = logger.level
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        try:
            quiet = decide(module, bucket_with([record("HAI_1", legacy=True), record("HAI_2", triggered=True) | {"schema_version": 2}]))
        finally:
            logger.removeHandler(handler)
            logger.setLevel(previous)
    types = quiet[0]["conf"]["hai_types"] if quiet else None
    problems = [] if types == ["HAI_2"] else [f"the legacy records gave the types {types}, expected HAI_2 to train"]
    return problems + ([f"a legacy record was reported with exclusions: {lines}"] if any("did not compare" in line for line in lines) else [])


def native_decision(objects: dict[str, bytes]) -> Problems:
    """Read the native-DAG scenario's staged drift objects through the real reader: a quiet run must train nothing and name HAI_1 as not drifted."""
    s3 = MemoryS3()
    for key, body in objects.items():
        s3.put_object(Bucket=BUCKET, Key=key, Body=body)
    with loaded_dag() as module:
        try:
            requests = decide(module, s3)
        except RuntimeError as error:
            return [f"the reader refused the staged objects: {error}"]
    return [] if requests == [] else [f"a quiet staged run started {requests}"]


def reads_the_native_fixture_records(folder: Path) -> Problems:
    from scripts.orchestration import real_image_dags

    return native_decision(real_image_dags.drift_objects(DRIFT_RUN, "m3", dict.fromkeys(HAI_TYPES, "m3")))


def replays_the_native_fixture_in_its_legacy_shape(folder: Path) -> Problems:
    from scripts.orchestration import real_image_dags

    return native_decision(real_image_dags.drift_objects(DRIFT_RUN, "m3", dict.fromkeys(HAI_TYPES, "m3"), legacy=True))


def with_gate(s3: MemoryS3, **changes: Any) -> MemoryS3:
    """The bucket with the marker's gate decision changed, as a marker that was edited or written by another version would hold."""
    key = (BUCKET, f"drift/{DRIFT_RUN}/_complete.json")
    document = json.loads(s3.objects[key])
    document["gate"] = {**document["gate"], **changes}
    s3.objects[key] = json.dumps(document).encode()
    return s3


def with_marker(s3: MemoryS3, **changes: Any) -> MemoryS3:
    """The bucket with top-level fields of the marker changed, as a marker written by another version would hold."""
    key = (BUCKET, f"drift/{DRIFT_RUN}/_complete.json")
    s3.objects[key] = json.dumps({**json.loads(s3.objects[key]), **changes}).encode()
    return s3


def a_marker_without_its_production_models() -> MemoryS3:
    """The marker of a drift task that ran before drift decided training: it does not say whose Production model each type has."""
    s3 = bucket_with([record("HAI_1", triggered=True)])
    key = (BUCKET, f"drift/{DRIFT_RUN}/_complete.json")
    s3.objects[key] = json.dumps({name: value for name, value in json.loads(s3.objects[key]).items() if name != "production"}).encode()
    return s3


def no_production_model_changed_to_an_unsupported_reason() -> MemoryS3:
    """A valid no-Production marker whose reason, decision and gate all say ``artifact_missing``, a reason the gate never accepts."""
    s3 = bucket_with([], unmonitored={"HAI_1": "no_production_model"})
    with_marker(s3, unmonitored={"HAI_1": "artifact_missing"})
    return with_gate(s3, decisions={"HAI_1": {"train": False, "reason": "artifact_missing"}}, train=False)


def valid_marker() -> MemoryS3:
    """A model with no Production model for HAI_1 and a quiet record for HAI_2."""
    return bucket_with([record("HAI_2")], unmonitored={"HAI_1": "no_production_model"})


def decision_repeats(folder: Path) -> Problems:
    with loaded_dag() as module:
        s3 = bucket_with([record("HAI_1", triggered=True)])
        return [] if decide(module, s3) == decide(module, s3) else ["two decisions on the same records differ, so a retry could start a second run"]


def refuses(detail: str, build: Callable[[], MemoryS3]) -> Callable[[Path], Problems]:
    def case(folder: Path) -> Problems:
        with loaded_dag() as module:
            try:
                requests = decide(module, build())
            except RuntimeError as error:
                return [] if detail in str(error) else [f"the error does not say {detail!r}: {error}"]
            return [f"records that must be refused started {requests}"]

    return case


def a_changed_record() -> MemoryS3:
    s3 = bucket_with([record("HAI_1", triggered=True)])
    s3.objects[(BUCKET, f"drift/{DRIFT_RUN}/drift_HAI_1.json")] = (
        json.dumps(record("HAI_1", triggered=True, population="primary") | {"triggered": True, "extra": 1}) + "\n"
    ).encode()
    return s3


def launch_step(folder: Path) -> Problems:
    """The one step reaches the launch library as the template drift_run for this DAG, in real mode, naming the model whose set it checks."""
    sent: list[Any] = []

    def launched(request: Any, context: Any, selections: Any) -> str:
        sent.append(request)
        return "succeeded"

    with loaded_dag() as module:
        instance = SimpleNamespace(try_number=1, dag_id="drift_monitoring_dag", task_id="drift_run", run_id="manual")
        CONTEXT["context"] = {"params": {"run_id": DRIFT_RUN, "mode": "real", "mlflow": "aws", "model": "m3", "features_run": FEATURES_RUN}, "ti": instance}
        with mock.patch.object(module.dag_runtime, "launch_module", return_value=SimpleNamespace(launch_step=launched)):
            module.dag.task_dict["drift_run"].function()
    shape = [(request.template, request.dag_id, request.mode, request.training) for request in sent]
    return [] if shape == [("drift_run", "drift_monitoring_dag", "real", {"model": "m3"})] else [f"the launch library received {shape}"]


type Judged = dict[str, tuple[str | None, str]]
# The types that a base trains, by what the drift task of their Production model says, or because they have none.
TRAINING_WORDS = ("drifted", "feature_schema_changed", "no_features", "no_production_model")
OTHER_MODEL = "production_model_of_another_model"
LIVE_BASE = "features_c693ea4b"


def judged(**changes: tuple[str | None, str]) -> Judged:
    """The Production model of each type (None: it has none) and what that model's own drift task says of the type. Without ``changes`` every type is quiet,
    and m1 (OLS baseline), m2 (Elastic Net) and m4 (Gradient boosting) are the Production models."""
    owners = ("m1", "m2", "m2", "m4", "m4", "m4")
    return {hai_type: (owner, "no_new_window") for hai_type, owner in zip(HAI_TYPES, owners, strict=True)} | changes


QUIET_TYPES = judged()
# Three judges, each with one type that drifted: the base trains HAI_1, HAI_2 and HAI_4.
DRIFTED_TYPES = judged(HAI_1=("m1", "drifted"), HAI_2=("m2", "drifted"), HAI_4=("m4", "drifted"), HAI_6=("m4", "not_drifted"))


def drift_run_of_model(model: str, attempt: int | None = None, base: str = LIVE_BASE) -> str:
    return model_drift_run_id(model_features_run_id(base, model), attempt)


class PromotionBase:
    """The drift runs of the models on one base: the bucket they publish to, the Airflow API that holds their task states and the training runs that their
    triggers create. ``types`` has the one Production model of each type and what its drift task says. A repeated training run ID is dropped, as the trigger
    operator's ``skip_when_already_exists`` drops it."""

    def __init__(self, types: Judged | None = None, base: str = LIVE_BASE) -> None:
        self.types, self.base = types or DRIFTED_TYPES, base
        self.s3, self.airflow = MemoryS3(), Cluster()
        self.trainings: dict[str, dict[str, Any]] = {}
        self.lines: list[str] = []
        self.clock = Clock()
        self.held: Any = None

    @property
    def launches(self) -> Any:
        """The launch services whose launch store ``decide`` reads: the real preflight, launcher and S3 launch store over the stand-in cloud of the Airflow
        mode cases, built at first use, with the passed features run of each group model's set on the base, which the drift runs checked."""
        if self.held is None:
            from scripts.orchestration import research_chain_cases
            from scripts.orchestration.airflow_mode_cases import Rig

            self.held = Rig()
            with mock.patch.dict(os.environ, {data_key.VARIABLE: STAND_IN_DATA_KEY}):
                for model in TRAINING_GROUP:
                    research_chain_cases.published(self.held, model, self.base)
        return self.held

    def bind_training(self, model: str, **changes: Any) -> str:
        """Launch the training run of ``model`` that the last drift run of the group asks for, with the ``changes`` to its settings, through the real launch
        preflight and launcher, and pass it. Return the run ID."""
        from scripts.orchestration import research_chain_cases

        conf = {**training_conf_of(self, model), **changes}
        settings = {name: conf[name] for name in ("features_run", "population", "hai_types", "trigger")}
        with mock.patch.dict(os.environ, {data_key.VARIABLE: STAND_IN_DATA_KEY}):
            research_chain_cases.trained(self.launches, model, self.base, **settings)
        return str(conf["run_id"])

    def publish_marker(self, model: str, drift: str) -> None:
        """What the drift task of ``model`` publishes: a record of each type whose Production model it is, and why it did not monitor the others."""
        records: list[dict[str, Any]] = []
        unmonitored: dict[str, str] = {}
        for hai_type, (owner, word) in self.types.items():
            if owner not in (None, model):
                unmonitored[hai_type] = OTHER_MODEL
            elif word in ("no_production_model", "feature_schema_changed", "no_features"):
                unmonitored[hai_type] = word
            else:
                status = {"no_new_window": "skipped", "refused": "refused"}.get(word, "checked")
                records.append(record(hai_type, run=drift, status=status, triggered=word == "drifted"))
        production = {hai_type: owner for hai_type, (owner, _) in self.types.items() if owner is not None}
        publish(self.s3, records, drift_run=drift, model=model, unmonitored=unmonitored, production=production)

    def drift_task(self, model: str, state: str, attempt: int | None = None) -> str:
        """The drift run of ``model`` as Airflow holds it once its ``drift_run`` task ended in ``state``. A success published its records and marker first."""
        drift = drift_run_of_model(model, attempt, self.base)
        conf, _ = route_run_conf("drift", self.base, model)
        later = {} if attempt is None else {"drift_attempt": attempt}
        self.airflow.create(DRIFT_DAG, drift, "dag", {**conf, "run_id": drift, **later})
        self.airflow.task_states[(DRIFT_DAG, drift, "drift_run")] = [state]
        if state == "success":
            self.publish_marker(model, drift)
        return drift

    def run_failed(self, model: str, state: str) -> str:
        """The drift run of ``model`` whose check ended in ``state``, which is no pass, so its ``decide`` could not run. Return its run ID."""
        drift = self.drift_task(model, state)
        self.airflow.task_states[(DRIFT_DAG, drift, "decide")] = ["upstream_failed"]
        return drift

    def ask(self, model: str, attempt: int | None = None) -> list[dict[str, Any]]:
        """The real ``decide`` of the drift run of ``model``, against the bucket and the Airflow API, with its log lines kept. Its trigger does not run."""
        drift = drift_run_of_model(model, attempt, self.base)
        features = model_features_run_id(self.base, model)
        lines = self.lines

        class Capture(logging.Handler):
            def emit(self, entry: logging.LogRecord) -> None:
                lines.append(entry.getMessage())

        with loaded_dag() as module:
            logger = logging.getLogger(module.__name__)
            handler, previous = Capture(level=logging.INFO), logger.level
            logger.addHandler(handler)
            logger.setLevel(logging.INFO)
            held = self.airflow.runs.get((DRIFT_DAG, drift), {}).get("conf") or {"run_id": drift, "mode": "real", "model": model, "features_run": features}
            instance = Pushes()
            CONTEXT["context"] = {"params": {**DAG_PARAM_DEFAULTS[DRIFT_DAG], **held}, "ti": instance}
            try:
                with (
                    mock.patch.dict(os.environ, {"HAI_LAUNCH_BUCKET": BUCKET, data_key.VARIABLE: STAND_IN_DATA_KEY}),
                    mock.patch.object(module, "s3_client", return_value=self.s3),
                    mock.patch.multiple(module.dag_runtime, airflow_call=self.airflow, CLOCK=self.clock.read, SLEEP=self.clock.pass_time),
                    mock.patch.object(importlib.import_module("orchestration.airflow_steps"), "services", lambda: self.launches.services),
                ):
                    requests: list[dict[str, Any]] = module.dag.task_dict["decide"].function()
            finally:
                logger.removeHandler(handler)
                logger.setLevel(previous)
        self.airflow.decided(DRIFT_DAG, drift, requests, instance.left.get("decision"))
        return requests

    def decide(self, model: str, attempt: int | None = None) -> list[dict[str, Any]]:
        """The real ``decide`` of the drift run of ``model`` and its trigger, which creates the training runs that it asked for."""
        requests = self.ask(model, attempt)
        for request in requests:
            self.airflow.create("training_dag", request["trigger_run_id"], "dag", dict(request["conf"]))
            self.trainings.setdefault(request["trigger_run_id"], request["conf"])
        return requests

    def run(self, model: str, attempt: int | None = None, state: str = "success") -> list[dict[str, Any]]:
        """One whole drift run: its ``drift_run`` task and, when it succeeded, ``decide``."""
        self.drift_task(model, state, attempt)
        return self.decide(model, attempt) if state == "success" else []


def trained_types(world: PromotionBase) -> list[str]:
    return [hai_type for hai_type in HAI_TYPES if world.types[hai_type][1] in TRAINING_WORDS]


def request_problems(world: PromotionBase, requests: list[dict[str, Any]], models: tuple[str, ...] = TRAINING_GROUP) -> Problems:
    """The requests of a drift run: one for each of ``models``, from that model's own drift run, all on the types of the base and the one base."""
    if [request["conf"]["model"] for request in requests] != list(models):
        return [f"the drift run asked for {[request['conf']['model'] for request in requests]}, not {list(models)}"]
    problems = []
    for request in requests:
        model = request["conf"]["model"]
        features = model_features_run_id(world.base, model)
        drift = drift_run_of_model(model, base=world.base)
        run = model_training_run_id(drift, model)
        wanted = {
            "run_id": run,
            "mode": "real",
            "features_run": features,
            "population": "primary",
            "hai_types": trained_types(world),
            "trigger": f"drift:{drift}",
            "mlflow": "aws",
            "model": model,
            "base_run": world.base,
        }
        if request != {"trigger_run_id": run, "conf": wanted}:
            problems.append(f"{model}: expected the request {wanted}, got {request}")
    return problems


def research_parent_problems(world: PromotionBase) -> Problems:
    """The real research parent search for every type that any training run trains: it needs a run of m1, m2 and m4 on the base."""
    from scripts.training import research, run_tracking
    from scripts.training.job_failure import JobFailure

    trained = [hai_type for hai_type in HAI_TYPES if any(hai_type in conf["hai_types"] for conf in world.trainings.values())]
    runs = [
        SimpleNamespace(
            info=SimpleNamespace(start_time=0),
            data=SimpleNamespace(tags={"model": conf["model"], "population": "primary", "run_id": run, run_tracking.COMPLETE_TAG: "1"}),
        )
        for run, conf in world.trainings.items()
    ]
    problems = [] if trained == trained_types(world) else [f"the training runs cover {trained}, not the types of the base"]
    for hai_type in trained:
        held = [item for item in runs if hai_type in world.trainings[item.data.tags["run_id"]]["hai_types"]]
        store = SimpleNamespace(search_runs=lambda *arguments, found=held, **settings: found)
        try:
            research.parents_of(store, "1", hai_type, {"base_run": world.base, "population": "primary"})
        except JobFailure as error:
            problems.append(str(error))
    return problems


def the_last_group_drift_run_starts_all_four(order: tuple[str, ...]) -> Callable[[Path], Problems]:
    """Whatever order the four drift runs end in, the first three start nothing and name the runs they wait for, and the last one starts all four trainings."""

    def case(folder: Path) -> Problems:
        world = PromotionBase()
        problems: Problems = []
        for index, model in enumerate(order[:-1]):
            if world.run(model):
                problems.append(f"{model}, run {index + 1} of {order}, started training before the others' drift checks passed")
            waited = [drift_run_of_model(other, base=world.base) for other in order[index + 1 :]]
            if not any("waiting" in line and all(run in line for run in waited) for line in world.lines):
                problems.append(f"{model} did not name the drift runs {waited} it waits for: {world.lines}")
            world.lines.clear()
        problems += request_problems(world, world.run(order[-1]))
        if sorted(world.trainings) != sorted(trained_run_id(world.base, model) for model in TRAINING_GROUP):
            problems.append(f"the training runs are {sorted(world.trainings)}")
        for hai_type, (judge, word) in world.types.items():
            if not any(all(part in line for part in (hai_type, word, f"{judge} (")) for line in world.lines):
                problems.append(f"the log does not name the reason and the judge of {hai_type}: {world.lines}")
        return problems + research_parent_problems(world)

    return case


def a_failed_group_drift_check_holds_all_four(folder: Path) -> Problems:
    problems = []
    for failed in TRAINING_GROUP:
        for state in ("failed", "upstream_failed", "running"):
            world = PromotionBase()
            others = [model for model in TRAINING_GROUP if model != failed]
            world.run(failed, state=state)
            for model in others:
                if world.run(model):
                    problems.append(f"{model} trained although the drift check of {failed} is {state}")
            if world.trainings:
                problems.append(f"{failed} {state}: training runs {sorted(world.trainings)}")
    return problems


def a_hand_started_drift_run_waits_for_the_others(folder: Path) -> Problems:
    """A drift run started by hand with no other run on the base (Airflow holds no such run) trains nothing, whatever its own gate says, and names the runs it
    waits for: a group model's the rest of the group, and m3's, which trains alone, the runs of the models that judge a type."""
    world = PromotionBase()
    requests = world.run("m4")
    problems = [] if requests == [] and not world.trainings else [f"a hand-started drift run trained: {requests}"]
    alone = PromotionBase()
    problems += [] if alone.run("m3") == [] else ["a hand-started drift run of m3 trained before the judges' checks"]
    for held, models in ((world, ("m1", "m2", "m6")), (alone, ("m1", "m2", "m4"))):
        named = [drift_run_of_model(model) for model in models]
        problems += [] if any(all(run in line for run in named) for line in held.lines) else [f"the log names no run it waits for: {held.lines}"]
    return problems


def a_repeated_drift_run_starts_nothing_new(folder: Path) -> Problems:
    """A retried ``decide`` of the last run, and of an earlier one once all four passed, starts nothing new. While Airflow holds the four training runs queued
    with the settings the drift run gave and the launch store has no launch of them, the repeat asks for the same four runs, so the trigger keeps each. Once the
    four launched with those settings, the repeat asks for the same four training runs with the same settings again, so the trigger finds each there."""
    world = PromotionBase()
    world.run("m2")
    world.run("m1")
    world.run("m6")
    first = world.run("m4")
    created = dict(world.trainings)
    problems = request_problems(world, first)
    for model in ("m4", "m2", "m1", "m6"):
        try:
            again = world.decide(model)
        except RuntimeError as error:
            problems.append(f"the repeat of {model} before the launches was refused: {error}")
        else:
            if again != first:
                problems.append(f"the repeat of {model} before the launches asks for {again}, not the same requests")
    for model in TRAINING_GROUP:
        world.bind_training(model)
    for model in ("m4", "m2", "m1", "m6"):
        again = world.decide(model)
        if again != first:
            problems.append(f"the repeat of {model} asks for {again}, not the same requests")
    return problems + ([] if world.trainings == created else [f"a repeat created more training runs: {sorted(world.trainings)}"])


def two_drift_runs_that_decide_together_reuse_the_four_runs(folder: Path) -> Problems:
    """Two group drift runs end at nearly the same time, so each sees the other three drift checks passed and both decide. The first starts the four training
    runs. The second decides while they are still queued, or already running, and the launch store has no launch of them yet. Each was started with exactly
    the settings the second asks for, so the second asks for the same four runs and fails nothing, the trigger keeps each and starts nothing new, and once the
    four launch they train the same types."""
    problems = []
    for state in ("queued", "running"):
        world = PromotionBase()
        world.run("m1")
        world.run("m2")
        world.drift_task("m6", "success")
        world.drift_task("m4", "success")
        first = world.decide("m4")
        created = dict(world.trainings)
        for run in created:
            world.airflow.runs[("training_dag", run)]["state"] = state
        runs = sorted(run for dag, run in world.airflow.runs if dag == "training_dag")
        before = world.launches.tasks_started()
        try:
            second = world.decide("m6")
        except RuntimeError as error:
            problems.append(f"{state}: the second decision failed: {error}")
            continue
        if second != first:
            problems.append(f"{state}: the second decision asks for {second}, not the requests of the first")
        if sorted(run for dag, run in world.airflow.runs if dag == "training_dag") != runs or world.trainings != created:
            problems.append(f"{state}: the second decision started more training runs: {sorted(world.trainings)}")
        if world.launches.tasks_started() != before:
            problems.append(f"{state}: the second decision launched a task")
        for request in second:
            kept = world.airflow.runs[("training_dag", request["trigger_run_id"])]
            if kept["state"] != state or kept["conf"] != request["conf"]:
                problems.append(f"{state}: the kept run {request['trigger_run_id']} is {kept['state']} with {kept['conf']}, not the second request")
        for model in TRAINING_GROUP:
            world.bind_training(model)
        problems += [f"{state}: {problem}" for problem in request_problems(world, second) + research_parent_problems(world)]
    return problems


def a_later_drift_attempt_trains_none_of_the_four(folder: Path) -> Problems:
    """A first drift check of one group model failed and the other three passed. Its later attempt, which passes last, starts no training of any of the
    four and logs that the base needs a new base run, also when only its run ID says that it is one (``unnamed``)."""
    problems = []
    for failed, unnamed in itertools.product(TRAINING_GROUP, (False, True)):
        world = PromotionBase()
        world.run(failed, state="failed")
        requests = [request for model in TRAINING_GROUP if model != failed for request in world.run(model)]
        world.lines.clear()
        drift = world.drift_task(failed, "success", attempt=2)
        if unnamed:
            del world.airflow.runs[(DRIFT_DAG, drift)]["conf"]["drift_attempt"]
        requests += world.decide(failed, attempt=2)
        if requests or world.trainings:
            problems.append(f"{failed} attempt 2 started training: {sorted(world.trainings)}")
        later = drift_run_of_model(failed, 2)
        if not any("later drift attempt" in line and later in line and "new base run" in line for line in world.lines):
            problems.append(f"{failed}: the log does not name the later attempt and the new base run: {world.lines}")
    return problems


def a_later_drift_attempt_after_the_training_starts_nothing(folder: Path) -> Problems:
    """All six trained HAI_6. A later attempt of any model, whose check now finds one more drifted type, starts no training run of its own."""
    problems = []
    for retried in MODELS:
        world = PromotionBase(judged(HAI_6=("m4", "drifted")))
        for model in MODELS:
            world.run(model)
        before = dict(world.trainings)
        world.types = judged(HAI_6=("m4", "drifted"), HAI_2=("m2", "drifted"))
        requests = world.run(retried, attempt=2)
        runs = sorted(run for dag, run in world.airflow.runs if dag == "training_dag")
        if requests or len(before) != len(MODELS) or world.trainings != before or runs != sorted(before):
            problems.append(f"{retried}: the later attempt started training: {requests} {runs}, after {sorted(before)}")
        problems += [] if any("new base run" in line for line in world.lines) else [f"{retried}: the log names no new base run: {world.lines}"]
    return problems


def a_later_base_attempt_trains_all_four(folder: Path) -> Problems:
    """An attempt is later only against the base run's own attempt: on the base features_<hex>_2 the first drift runs carry _2 and start all four."""
    world = PromotionBase(base=f"{LIVE_BASE}_2")
    world.run("m2")
    world.run("m1")
    world.run("m6")
    return request_problems(world, world.run("m4")) + research_parent_problems(world)


def training_conf_of(world: PromotionBase, model: str) -> dict[str, Any]:
    """The settings the last drift run gives the training run of ``model``."""
    fixed, _ = route_run_conf("training", world.base, model)
    return {**fixed, "hai_types": trained_types(world)}


def a_training_run_with_other_settings_stops_all_four(folder: Path) -> Problems:
    """The launch store holds a launch under one group model's training run ID that trained other settings (other types or another population), reserved
    for them by an earlier decision. The last drift run asks for none of the four, so no model trains types the others lack, and its failure names the
    run, the name of the setting that differs (never its value) and the new base run. It reads what the launch trained from the launch store, so the same
    holds while Airflow holds no run under that ID and while it holds a failed replacement with the settings of the drift run."""
    problems = []
    for taken in TRAINING_GROUP:
        for name, value, shown in (("hai_types", ["HAI_3"], "HAI_3"), ("population", "sensitivity", "sensitivity")):
            for airflow in ("no Airflow run", "a failed replacement"):
                world = PromotionBase()
                run = world.bind_training(taken, **{name: value})
                if airflow != "no Airflow run":
                    world.airflow.create("training_dag", run, "replacement", training_conf_of(world, taken))
                    world.airflow.runs[("training_dag", run)]["state"] = "failed"
                world.run("m1")
                world.run("m2")
                world.run("m6")
                before = world.launches.tasks_started()
                try:
                    requests = world.run("m4")
                except RuntimeError as error:
                    if not all(part in str(error) for part in (run, name, "new base run")) or shown in str(error):
                        problems.append(f"{taken} {name} with {airflow}: the refusal names too little or a value: {error}")
                else:
                    problems.append(f"{taken} {name} with {airflow}: the last drift run asked for {[request['trigger_run_id'] for request in requests]}")
                if world.trainings or world.launches.tasks_started() != before:
                    problems.append(f"{taken} {name} with {airflow}: training runs {sorted(world.trainings)}")
    return problems


def a_training_run_with_the_same_settings_is_reused(folder: Path) -> Problems:
    """A launch that the launch store holds under one group model's training run ID with the settings the drift run gives, the same HAI types in another order
    included, is the same run: all four requests are made and the trigger finds it there. The decision reads no training run settings from Airflow, so a
    record of that run in Airflow with other settings changes nothing."""
    problems = []
    for order in ("same order", "reversed"):
        world = PromotionBase()
        types = trained_types(world)
        if len(types) < 2:
            problems.append(f"the types {types} have no other order")
        run = world.bind_training("m2", hai_types=types if order == "same order" else types[::-1])
        world.airflow.create("training_dag", run, "earlier", {**training_conf_of(world, "m2"), "hai_types": ["HAI_3"], "unexpected": "x"})
        world.run("m1")
        world.run("m2")
        world.run("m6")
        try:
            problems += request_problems(world, world.run("m4"))
        except RuntimeError as error:
            problems.append(f"{order}: a launch with the same settings was refused: {error}")
    return problems


def reservation_of(world: PromotionBase, model: str) -> dict[str, Any] | None:
    """The reservation that the launch store holds under the training run ID of ``model`` on the base, or None."""
    rig = world.launches
    family = training_family(rig.preflight.host["jobs"], model)
    found: dict[str, Any] | None = rig.preflight.store.run_record(trained_run_id(world.base, model), family, "reservation")
    return found


def verdict_of(world: PromotionBase) -> dict[str, Any]:
    """The verdict that the launch store holds for the base."""
    found = world.launches.preflight.store.run_record(world.base, "drift", "verdict")
    return dict(found or {})


def reserved_scope(world: PromotionBase, model: str, **changes: Any) -> dict[str, Any]:
    """The scope a decision of the group reserves for ``model`` on the base, written out here from the request the last drift run makes."""
    return {
        "model": model,
        "population": "primary",
        "hai_types": sorted(trained_types(world)),
        "mlflow": "aws",
        "base_run": world.base,
        "features_run": model_features_run_id(world.base, model),
        **changes,
    }


def put_reservation(world: PromotionBase, model: str, scope: dict[str, Any], drift: str) -> str:
    """A reservation under the training run ID of ``model`` on the base, written straight into the stand-in bucket of the launch store, as an earlier decision
    of the group left it. Return the run ID."""
    rig = world.launches
    run = trained_run_id(world.base, model)
    family = training_family(rig.preflight.host["jobs"], model)
    record = {"schema_version": 1, "event": "reservation", "run_id": run, "job": family, "at": "2026-12-10T00:00:00+00:00", "scope": scope, "drift_run": drift}
    rig.records.objects[rig.preflight.store.run_key(run, family, "reservation")] = json.dumps(record, sort_keys=True).encode()
    return run


def launch_held_training(world: PromotionBase, conf: dict[str, Any]) -> str | None:
    """Launch the training run that ``conf`` (the settings Airflow holds for it) names through the real launch preflight and launcher, as its training DAG
    does, and pass it. Return the refusal of the preflight, or None when it launched."""
    from orchestration.interface import SubmissionRequest
    from scripts.orchestration import research_chain_cases

    rig, run = world.launches, str(conf["run_id"])
    rig.stage_runs(run)
    named = {name: conf[name] for name in ("features_run", "population", "hai_types", "trigger", "mlflow", "model")}
    training = parameters_for("training_dag", named, LAUNCH_LANES)
    refused = type(rig.preflight).prepare.__globals__["LaunchRefused"]
    try:
        spec = rig.preflight.prepare(SubmissionRequest("guard", run, "real", 1, "training_dag", "guard", "manual__test", None, training=training))
    except refused as error:
        return str(error)
    with mock.patch.dict(os.environ, {data_key.VARIABLE: STAND_IN_DATA_KEY}):
        research_chain_cases.launch_spec(rig, spec, "guard")
    return None


def claimed_types(world: PromotionBase, model: str) -> list[str] | None:
    """The HAI types that the launch claim of ``model``'s training run on the base records, or None when nothing launched."""
    rig = world.launches
    claim = rig.preflight.store.run_record(trained_run_id(world.base, model), training_family(rig.preflight.host["jobs"], model), "claim")
    return None if claim is None else list(claim["scope"]["hai_types"])


def the_decision_reserves_the_four_runs_before_any_trigger(folder: Path) -> Problems:
    """The last drift run writes one reservation for each of the four training runs to the launch store before its trigger creates any of them: the request's
    scope (model, population, sorted HAI types, lane, base run and features run) and its own drift run, which decided."""
    world = PromotionBase()
    for model in ("m1", "m2", "m6"):
        world.run(model)
    world.drift_task("m4", "success")
    seen: dict[str, dict[str, Any]] = {}

    def at_trigger(dag: str, run: str) -> None:
        if dag == "training_dag":
            seen[run] = {model: reservation_of(world, model) for model in TRAINING_GROUP}

    world.airflow.on_create = at_trigger
    problems = request_problems(world, world.decide("m4"))
    deciding = drift_run_of_model("m4", base=world.base)
    if len(seen) != len(TRAINING_GROUP):
        problems.append(f"the trigger created {sorted(seen)}")
    for run, held in seen.items():
        for model in TRAINING_GROUP:
            found = held[model]
            if found is None or found.get("scope") != reserved_scope(world, model) or found.get("drift_run") != deciding:
                problems.append(f"when {run} was created the reservation of {model} was {found}")
    return problems


def two_decisions_at_once_share_one_reservation(folder: Path) -> Problems:
    """Two group drift runs decide at nearly the same time. The second finds the reservations of the first with its own scope, reuses them unchanged and asks
    for the same four runs, and the four train the same types."""
    world = PromotionBase()
    world.run("m1")
    world.run("m2")
    world.drift_task("m6", "success")
    world.drift_task("m4", "success")
    first = world.decide("m4")
    held = {model: reservation_of(world, model) for model in TRAINING_GROUP}
    problems = [] if all(held.values()) else [f"the first decision reserved {held}"]
    try:
        second = world.decide("m6")
    except RuntimeError as error:
        return [*problems, f"the second decision failed: {error}"]
    if second != first:
        problems.append(f"the second decision asks for {second}")
    if {model: reservation_of(world, model) for model in TRAINING_GROUP} != held:
        problems.append("the second decision changed a reservation")
    for request in second:
        if refusal := launch_held_training(world, request["conf"]):
            problems.append(f"{request['conf']['model']}: {refusal}")
    expected = trained_types(world)
    return problems + [f"{model} trained {types}" for model in TRAINING_GROUP if (types := claimed_types(world, model)) != expected]


def a_reservation_with_another_scope_stops_all_four(folder: Path) -> Problems:
    """The launch store holds a reservation under one group model's training run ID with another scope: other HAI types, or a setting this code does not know
    holding a synthetic value. The last drift run asks for none of the four and writes no reservation, and its failure names the run, the reserving drift run
    and the name of the setting that differs, never a value."""
    problems = []
    marker = "synthetic_marker_value"
    for taken in TRAINING_GROUP:
        for label, changes, name, value in (
            ("other types", {"hai_types": ["HAI_3"]}, "hai_types", "HAI_3"),
            ("an unknown setting", {"review_note": marker}, "setting", marker),
        ):
            world = PromotionBase()
            earlier = drift_run_of_model(taken, base=world.base)
            run = put_reservation(world, taken, reserved_scope(world, taken, **changes), earlier)
            world.run("m1")
            world.run("m2")
            world.run("m6")
            before = world.launches.tasks_started()
            try:
                requests = world.run("m4")
            except RuntimeError as error:
                if not all(part in str(error) for part in (run, earlier, name, "new base run")) or value in str(error):
                    problems.append(f"{taken} {label}: the refusal names too little or a value: {error}")
            else:
                problems.append(f"{taken} {label}: the last drift run asked for {[request['trigger_run_id'] for request in requests]}")
            if world.trainings or world.launches.tasks_started() != before:
                problems.append(f"{taken} {label}: training runs {sorted(world.trainings)}")
            written = [model for model in TRAINING_GROUP if model != taken and reservation_of(world, model) is not None]
            if written:
                problems.append(f"{taken} {label}: the refused decision reserved {written}")
    return problems


def a_start_that_takes_a_reserved_run_trains_nothing(folder: Path) -> Problems:
    """After the last drift run reserved the four runs, a manual start of one group model takes its training run ID with other HAI types before the trigger
    creates it, so the trigger keeps that run. Its launch preflight refuses it by name (the run, the reserving drift run and the setting name, not the value),
    so it trains nothing, the other three train the base's types, and research readiness finds no passed launch of the taken model."""
    return [problem for taken in TRAINING_GROUP for problem in taken_start_problems(taken)]


def taken_start_problems(taken: str) -> Problems:
    world = PromotionBase(judged(HAI_1=("m1", "drifted"), HAI_2=("m2", "drifted")))
    for model in TRAINING_GROUP:
        if model != "m4":
            world.run(model)
    world.drift_task("m4", "success")
    conf = training_conf_of(world, taken)
    key = ("training_dag", str(conf["run_id"]))
    manual = {**conf, "hai_types": ["HAI_1"], "trigger": "manual"}
    taken_first: dict[str, bool] = {}

    def takes_the_run(dag: str, run: str) -> None:
        if dag != "training_dag" or taken_first.get("done"):
            return
        taken_first["done"] = True
        if run == key[1]:
            world.airflow.runs[key]["conf"] = manual
        else:
            world.airflow.create(*key, "manual", manual)

    world.airflow.on_create = takes_the_run
    requests = world.decide("m4")
    world.airflow.on_create = None
    problems = []
    deciding = drift_run_of_model("m4", base=world.base)
    for request in requests:
        held = world.airflow.runs[("training_dag", request["trigger_run_id"])]["conf"]
        refusal = launch_held_training(world, held)
        if held["model"] == taken:
            if refusal is None or not all(part in refusal for part in (key[1], deciding, "hai_types")) or "HAI_1" in refusal:
                problems.append(f"{taken}: the start that took the run was not refused by name: {refusal}")
        elif refusal is not None:
            problems.append(f"{taken}: {held['model']} was refused: {refusal}")
    found = {model: claimed_types(world, model) for model in TRAINING_GROUP}
    expected = {model: None if model == taken else ["HAI_1", "HAI_2"] for model in TRAINING_GROUP}
    return problems + ([] if found == expected else [f"{taken}: the launch claims record {found}, not {expected}"])


def a_reservation_left_by_a_failed_trigger_is_reused(folder: Path) -> Problems:
    """The last drift run reserved the four runs and its trigger then failed before it created any of them. The next decision on the base, with the same
    scope, reuses the reservations and asks for the same four runs, and the four train them. A manual start with other settings is still refused."""
    world = PromotionBase()
    for model in ("m1", "m2", "m6"):
        world.run(model)
    world.drift_task("m4", "success")
    first = world.decide("m4")
    held = {model: reservation_of(world, model) for model in TRAINING_GROUP}
    for request in first:
        world.airflow.runs.pop(("training_dag", request["trigger_run_id"]))
    world.trainings.clear()
    try:
        again = world.decide("m1")
    except RuntimeError as error:
        return [f"the next decision after a failed trigger was refused: {error}"]
    problems = [] if again == first else [f"the next decision asks for {again}"]
    if {model: reservation_of(world, model) for model in TRAINING_GROUP} != held or not all(held.values()):
        problems.append(f"the reservations changed or are missing: {held}")
    manual = {**training_conf_of(world, "m6"), "hai_types": ["HAI_1"], "trigger": "manual"}
    if launch_held_training(world, manual) is None:
        problems.append("a manual start with other settings launched under a reserved run")
    for request in again:
        if refusal := launch_held_training(world, request["conf"]):
            problems.append(f"{request['conf']['model']}: {refusal}")
    expected = trained_types(world)
    return problems + [f"{model} trained {types}" for model in TRAINING_GROUP if (types := claimed_types(world, model)) != expected]


def a_training_run_only_airflow_holds_is_judged_at_its_launch(folder: Path) -> Problems:
    """Airflow holds a training run under one group model's training run ID that the launch store has no launch of: a manual start of other types, queued, or
    a run with the settings the drift run gives, queued or failed. The decision reads no training run from Airflow: it reserves the four and asks for all four,
    and the trigger keeps the held run. Its launch preflight refuses the run with other settings, so that model trains nothing, and launches the run with the
    reserved settings."""
    problems = []
    for taken in TRAINING_GROUP:
        for label, changes, state, launches in (
            ("other types queued", {"hai_types": ["HAI_1"], "trigger": "manual"}, "queued", False),
            ("same settings queued", {}, "queued", True),
            ("same settings, manual, running", {"trigger": "manual"}, "running", True),
        ):
            world = PromotionBase()
            conf = {**training_conf_of(world, taken), **changes}
            world.airflow.create("training_dag", str(conf["run_id"]), "earlier", conf)
            world.airflow.runs[("training_dag", str(conf["run_id"]))]["state"] = state
            world.run("m1")
            world.run("m2")
            world.run("m6")
            try:
                requests = world.run("m4")
            except RuntimeError as error:
                problems.append(f"{taken} {label}: the decision was refused: {error}")
                continue
            if len(requests) != len(TRAINING_GROUP) or reservation_of(world, taken) is None:
                problems.append(f"{taken} {label}: the decision asked for {len(requests)} runs or reserved nothing")
            refusal = launch_held_training(world, conf)
            if (refusal is None) != launches:
                problems.append(f"{taken} {label}: the held run {'was refused' if refusal else 'launched'}: {refusal}")
    return problems


def a_group_publication_of_another_base_stops_all_four(folder: Path) -> Problems:
    """The features run of one group model's set on the base records another base run, or none, as the base run it read (its run ID names the base, its launch
    claim does not). That model's training launch would be refused, so the last drift run asks for none of the four, and its failure names that features run,
    what it records and the new base run."""
    from scripts.orchestration import research_chain_cases

    problems = []
    for taken in ("m6", "m1"):
        for input_run, named in ((OTHER_GROUP_BASE, f"was built from base run {OTHER_GROUP_BASE}"), ("latest", "records no base run")):
            world = PromotionBase()
            features = research_chain_cases.recorded_as(world.launches, taken, input_run, world.base)
            world.run("m1")
            world.run("m2")
            world.run("m6")
            before = world.launches.tasks_started()
            try:
                requests = world.run("m4")
            except RuntimeError as error:
                if not all(part in str(error) for part in (features, named, "new base run")):
                    problems.append(f"{taken} {named}: the refusal names too little: {error}")
            else:
                problems.append(f"{taken} {named}: the last drift run asked for {[request['trigger_run_id'] for request in requests]}")
            if world.trainings or world.launches.tasks_started() != before:
                problems.append(f"{taken} {named}: training runs {sorted(world.trainings)}")
    return problems


OTHER_GROUP_BASE = "features_0e0e0e0e"


def a_sibling_run_of_another_features_run_is_refused(folder: Path) -> Problems:
    """Attempt 2 of the check of features_<model>_<hex> has the run ID of the first check of features_<model>_<hex>_2. On the base features_<hex>_2 such a
    sibling run is refused by name, whether its check passed or still runs, and its marker trains nothing. The refusal says which features run is meant by its
    role and gives no value of that setting, neither the found one nor the expected one."""
    problems = []
    for state in ("success", "running"):
        world = PromotionBase(base="features_deadbeef_2")
        aliased = world.drift_task("m2", state)
        earlier = model_features_run_id("features_deadbeef", "m2")
        world.airflow.runs[(DRIFT_DAG, aliased)]["conf"] |= {"features_run": earlier, "drift_attempt": 2}
        try:
            world.run("m1")
            world.run("m6")
            requests = world.run("m4")
        except RuntimeError as error:
            if not all(part in str(error) for part in (aliased, "its model's features run on this base", "(features_run, drift_attempt)", "new base run")):
                problems.append(f"{state}: the refusal names too little: {error}")
            if earlier in str(error):  # the expected features run starts with the stored one
                problems.append(f"{state}: the refusal gives a features run: {error}")
        else:
            problems.append(f"{state}: the aliased sibling run was accepted: {requests}")
        if world.trainings:
            problems.append(f"{state}: training runs {sorted(world.trainings)}")
    return problems


def an_explicit_attempt_under_a_first_check_id_starts_nothing(folder: Path) -> Problems:
    """On the base features_<hex>_2, ``--drift-attempt 2`` derives the ID of the first check. The run's conf names the attempt, so it is a later attempt:
    although the other two checks passed, it starts no training and logs that the group needs a new base run."""
    problems = []
    for retried in TRAINING_GROUP:
        world = PromotionBase(base="features_deadbeef_2")
        for model in TRAINING_GROUP:
            if model != retried:
                world.run(model)
        world.lines.clear()
        if drift_run_of_model(retried, 2, world.base) != drift_run_of_model(retried, base=world.base):
            problems.append(f"{retried}: attempt 2 no longer takes the first check's run ID")
        requests = world.run(retried, attempt=2)
        if requests or world.trainings:
            problems.append(f"{retried}: the explicit attempt started {[request['trigger_run_id'] for request in requests]}")
        named = drift_run_of_model(retried, base=world.base)
        if not any("later drift attempt" in line and named in line and "attempt 2" in line and "new base run" in line for line in world.lines):
            problems.append(f"{retried}: the log does not name the later attempt and the new base run: {world.lines}")
    return problems


def an_explicit_attempt_is_not_a_sibling_first_check(folder: Path) -> Problems:
    """A sibling run under a first check's ID whose conf names a later attempt is refused by name, whether its check passed or still runs: the first check
    can no longer be created, so the group needs a new base run."""
    problems = []
    for retried in TRAINING_GROUP:
        for state in ("success", "running"):
            world = PromotionBase(base="features_deadbeef_2")
            taken = world.drift_task(retried, state, attempt=2)
            requests: list[dict[str, Any]] = []
            refusals = []
            for model in (model for model in TRAINING_GROUP if model != retried):
                try:
                    requests += world.run(model)
                except RuntimeError as error:
                    refusals.append(str(error))
            if not refusals or not all(part in refusal for refusal in refusals for part in (taken, "drift_attempt", "new base run")):
                problems.append(f"{retried} {state}: the sibling was not refused by name: {refusals}")
            if requests or world.trainings:
                problems.append(f"{retried} {state}: training runs {sorted(world.trainings)}")
    return problems


def a_first_check_that_spells_out_attempt_one_takes_part(folder: Path) -> Problems:
    """Attempt 1 named in the conf, as the Airflow form stores it, is the first check: it starts the training and counts as a sibling."""
    problems = []
    for spelled in TRAINING_GROUP:
        world = PromotionBase()
        others = [model for model in TRAINING_GROUP if model != spelled]
        for order in ((spelled, *others), (*others, spelled)):
            world = PromotionBase()
            requests = []
            for model in order:
                drift = world.drift_task(model, "success")
                if model == spelled:
                    world.airflow.runs[(DRIFT_DAG, drift)]["conf"] |= {"drift_attempt": 1}
                requests = world.decide(model)
            problems += request_problems(world, requests)
    return problems


def a_sibling_marker_is_read_and_rechecked(damage: str, detail: str) -> Callable[[Path], Problems]:
    def case(folder: Path) -> Problems:
        world = PromotionBase()
        world.run("m1")
        world.run("m2")
        world.run("m6")
        key = (BUCKET, f"drift/{drift_run_of_model('m2')}/_complete.json")
        if damage == "missing":
            del world.s3.objects[key]
        elif damage == "denied":
            del world.s3.objects[key]
            world.s3 = DeniedReads(world.s3)
        elif damage == "old":
            marker = json.loads(world.s3.objects[key])
            world.s3.objects[key] = json.dumps({name: value for name, value in marker.items() if name != "production"}).encode()
        else:
            marker = json.loads(world.s3.objects[key])
            marker["gate"] = {**marker["gate"], "train_types": [], "train": False}
            world.s3.objects[key] = json.dumps(marker).encode()
        try:
            requests = world.run("m4")
        except RuntimeError as error:
            return [] if detail in str(error) else [f"the refusal does not say {detail!r}: {error}"]
        return [f"a {damage} sibling marker started {requests}"]

    return case


def research_request_problems(world: PromotionBase) -> Problems:
    """The research request that the finished training run of each group model makes (``research_requests``, as ``training_dag`` calls it): one for each of
    the four, all for one research run on the types of the base."""
    types = trained_types(world)
    confs = {}
    for run, conf in world.trainings.items():
        if conf["model"] not in TRAINING_GROUP:
            continue
        made = research_requests(conf["model"], run, conf["base_run"], conf["population"], conf["hai_types"], conf["mlflow"])
        confs[conf["model"]] = [request["conf"] for request in made]
    problems = [] if sorted(confs) == sorted(TRAINING_GROUP) else [f"research requests come from {sorted(confs)}, not from m1, m2, m4 and m6"]
    shared = [made[0] for made in confs.values() if len(made) == 1]
    for model, made in sorted(confs.items()):
        if len(made) != 1 or made[0]["hai_types"] != types or made[0] != shared[0]:
            problems.append(f"{model}: the research request is {made}, not one request on {types} shared by the four")
    return problems


def an_m6_drift_failure_holds_the_promotion_training(folder: Path) -> Problems:
    """The drift check of m6 failed: m1, m2 and m4 train nothing on the base, and the last of them names m6's drift run and the new base run they need."""
    world = PromotionBase()
    world.run("m6", state="failed")
    requests = [*world.run("m1"), *world.run("m2")]
    world.lines.clear()
    requests += world.run("m4")
    problems = [] if requests == [] and not world.trainings else [f"the promotion models trained although m6's drift check failed: {sorted(world.trainings)}"]
    failed = drift_run_of_model("m6")
    named = any("new base run" in line and failed in line for line in world.lines)
    return problems + ([] if named else [f"the last decision does not name {failed} and the new base run: {world.lines}"])


def a_base_with_no_production_model_trains_every_type_on_all_six(folder: Path) -> Problems:
    """No type has a Production model, so no model waits for a judge: m3 and m5 train the six types from their own decision, before any other run started, and
    the group trains them once its four checks passed."""
    world = PromotionBase(dict.fromkeys(HAI_TYPES, (None, "no_production_model")))
    problems = [problem for model in ("m3", "m5") for problem in request_problems(world, world.run(model), (model,))]
    problems += [f"{model} did not wait for the group" for model in ("m1", "m2", "m4") if world.run(model)]
    world.run("m6")
    wanted = {
        trained_run_id(world.base, model): {
            **route_run_conf("training", world.base, model)[0],
            "hai_types": list(HAI_TYPES),
            "trigger": f"drift:{drift_run_of_model(model)}",
        }
        for model in MODELS
    }
    return problems + ([] if world.trainings == wanted else [f"the bootstrap training runs are {world.trainings}, not {wanted}"])


def left_by(world: PromotionBase, model: str) -> tuple[str, int] | None:
    """What the ``decide`` of ``model`` left: its outcome and how many trainings it asked for."""
    found = world.airflow.decisions.get((DRIFT_DAG, drift_run_of_model(model, base=world.base)))
    return None if found is None else (found["outcome"], found["requests"])


def no_drift_trains_nothing(folder: Path) -> Problems:
    """The judge of each type says that it did not drift, so a new base on unchanged data trains nothing: every one of the six decisions, made after all six
    checks passed, is a decision for no training, and each names every type with its reason and its judge."""
    problems = []
    for types in (QUIET_TYPES, judged(HAI_1=("m2", "no_new_window")), judged(HAI_1=("m2", "not_drifted"), HAI_6=("m3", "not_drifted"))):
        world = PromotionBase(types)
        for model in MODELS:
            world.drift_task(model, "success")
        for model in MODELS:
            world.lines.clear()
            if requests := world.decide(model):
                problems.append(f"{model} asked for {[(request['conf']['model'], request['conf']['hai_types']) for request in requests]}")
            if left_by(world, model) != ("decided", 0):
                problems.append(f"{model} left {left_by(world, model)}")
            for hai_type, (judge, word) in types.items():
                if not any(all(part in line for part in ("no training", hai_type, word, f"{judge} (")) for line in world.lines):
                    problems.append(f"{model} does not name the reason and the judge of {hai_type}: {world.lines}")
    return problems


def a_type_that_its_judge_trains_is_trained_by_all_six(folder: Path) -> Problems:
    """One type trains, because its judge says that it drifted, that its features changed or that its Production model has no features, or because it has no
    Production model. All six models train exactly that type, whichever model is the judge and in both orders of the runs, and the research request of each
    group model carries it."""
    problems = []
    for hai_type, judge, word in (
        ("HAI_1", "m2", "drifted"),
        ("HAI_6", "m4", "feature_schema_changed"),
        ("HAI_3", None, "no_production_model"),
        ("HAI_5", "m1", "no_features"),
        ("HAI_2", "m6", "drifted"),
        ("HAI_4", "m5", "drifted"),
    ):
        for order in (MODELS, tuple(reversed(MODELS))):
            world = PromotionBase(judged(**{hai_type: (judge, word)}))
            asked = [request for model in order for request in world.run(model)]
            asked.sort(key=lambda request: MODELS.index(request["conf"]["model"]))
            found = request_problems(world, asked, MODELS) + research_request_problems(world) + research_parent_problems(world)
            problems += [f"{hai_type} {word}, {order[0]} first: {problem}" for problem in found]
    return problems


def each_set_is_asked_for_once_its_checks_and_the_judges_passed(folder: Path) -> Problems:
    """m2 judges every type and HAI_1 drifted. m3 passes first and waits for its judge. m2 passes while m6 is still open, so it asks for m3 alone and waits
    with its own group. m6 completes the group and asks for the four, and m5 asks for itself."""
    world = PromotionBase({**dict.fromkeys(HAI_TYPES, ("m2", "no_new_window")), "HAI_1": ("m2", "drifted")})
    problems: Problems = []
    for model, asked, outcome in (
        ("m1", (), "waited"),
        ("m3", (), "waited"),
        ("m4", (), "waited"),
        ("m2", ("m3",), "waited"),
        ("m6", TRAINING_GROUP, "decided"),
        ("m5", ("m5",), "decided"),
    ):
        world.lines.clear()
        problems += [f"{model}: {problem}" for problem in request_problems(world, world.run(model), asked)]
        if left_by(world, model) != (outcome, len(asked)):
            problems.append(f"{model} left {left_by(world, model)}, expected {outcome} with {len(asked)} requests")
        waits = {"m1": ("m2", "m4", "m6"), "m3": ("m2",), "m4": ("m2", "m6"), "m2": ("m6",)}.get(model, ())
        named = [line for line in world.lines if "waiting" in line]
        if len(named) != bool(waits) or not all(drift_run_of_model(other) in line for line in named for other in waits):
            problems.append(f"{model} does not name the runs of {waits} that it waits for: {world.lines}")
    return problems


def a_judge_that_trains_alone_asks_for_the_group(folder: Path) -> Problems:
    """Any of the six models can be a type's Production model. When m3 is, the group waits for it, and its run, which ends last, asks for all six."""
    world = PromotionBase(judged(HAI_5=("m3", "drifted")))
    problems = [f"{model} trained before its judge's check: {requests}" for model in MODELS if model != "m3" and (requests := world.run(model))]
    problems += request_problems(world, world.run("m3"), (*TRAINING_GROUP, "m3", "m5"))
    if any(reservation_of(world, model) is None for model in TRAINING_GROUP):
        problems.append("the judge asked for the four and reserved none of them")
    return problems


def a_failed_check_of_a_judge_stops_every_model(folder: Path) -> Problems:
    """The check of a judge ended without a pass, so nothing says whether its types drifted: no model trains any type on the base, those of the other judges
    among them. Each decision is over and warns with the type, the judge's run and the new base run."""
    problems = []
    for judge, hai_type in (("m2", "HAI_2"), ("m3", "HAI_5")):
        for state in ("failed", "upstream_failed"):
            types = judged(HAI_1=("m1", "drifted"), HAI_5=("m3" if judge == "m3" else "m4", "drifted"))
            world = PromotionBase(types)
            failed = world.run_failed(judge, state)
            for model in (model for model in MODELS if model != judge):
                world.lines.clear()
                if requests := world.run(model):
                    problems.append(f"{judge} {state}: {model} asked for {len(requests)} runs")
                if left_by(world, model) != ("over", 0):
                    problems.append(f"{judge} {state}: {model} left {left_by(world, model)}")
                if not any(all(part in line for part in (hai_type, failed, state, "new base run")) for line in world.lines):
                    problems.append(f"{judge} {state}: {model} does not name the type, the run and the new base run: {world.lines}")
    return problems


def a_failed_check_of_a_model_that_judges_nothing_stops_its_own_set(folder: Path) -> Problems:
    """The check of m6, which judges no type, failed: none of the four trains, and m3 and m5 train the types of the base. The check of m3 failed: only m3
    trains nothing. So it is in both orders, also when m3 waited and a judge asks for it."""
    problems = []
    for failed, asked in (("m6", ("m3", "m5")), ("m3", (*TRAINING_GROUP, "m5"))):
        for order in (MODELS, tuple(reversed(MODELS))):
            world = PromotionBase()
            world.run_failed(failed, "failed")
            requests = [request for model in order if model != failed for request in world.run(model)]
            requests.sort(key=lambda request: asked.index(request["conf"]["model"]) if request["conf"]["model"] in asked else len(asked))
            problems += [f"{failed} failed, {order[0]} first: {problem}" for problem in request_problems(world, requests, asked)]
            outcomes = {model: found[0] for model in MODELS if (found := left_by(world, model))}
            if failed == "m6" and any(
                outcomes[model] != ("over" if model in TRAINING_GROUP else "decided") for model in outcomes if model != "m3" and model != "m5"
            ):
                problems.append(f"{failed} failed: the decisions are {outcomes}")
    return problems


def a_judge_whose_marker_names_another_model_is_refused(folder: Path) -> Problems:
    """The Production version of HAI_1 changed between two checks: this run found m2 as its model and m2's own run found m4. No run judged the type, so the
    decision fails by name and asks for a new base run."""
    problems = []
    for decider in ("m3", "m1"):
        world = PromotionBase(judged(HAI_1=("m4", "no_new_window")))
        for model in ("m2", "m4", "m6"):
            world.drift_task(model, "success")
        world.types = judged(HAI_1=("m2", "drifted"))
        try:
            requests = world.run(decider)
        except RuntimeError as error:
            problems += [] if all(part in str(error) for part in ("HAI_1", "m2 (", "new base run")) else [f"{decider}: the error names too little: {error}"]
        else:
            problems.append(f"{decider} decided on a type that no run judged and asked for {len(requests)} runs")
    return problems


def a_production_model_that_changes_between_two_decisions_splits_no_base(folder: Path) -> Problems:
    """m1 and m2 are the Production models when m1, m3, m5 and m2 decide, so the list of types of the base is set and m3 and m5 train it, or nothing. Then the
    Production version of HAI_2, or of HAI_3 too, moves to m4, whose own run names itself. The last decision of the group would give another list: it fails by
    name, asks for no run and reserves none. A move that leaves the list as it was stops nothing."""
    problems = []
    before = {"HAI_1": ("m1", "drifted"), **dict.fromkeys(HAI_TYPES[1:], ("m2", "no_new_window"))}
    for label, word, moved, refused in (
        ("the drifted type became quiet", "drifted", {"HAI_2": ("m4", "no_new_window")}, True),
        ("the quiet type drifted", "no_new_window", {"HAI_2": ("m4", "drifted")}, True),
        ("another type drifted", "drifted", {"HAI_2": ("m4", "no_new_window"), "HAI_3": ("m4", "drifted")}, True),
        ("the type drifted for both", "drifted", {"HAI_2": ("m4", "drifted")}, False),
    ):
        for first in ("drifted", "no_new_window"):
            world = PromotionBase({**before, "HAI_1": ("m1", first), "HAI_2": ("m2", word)})
            types = trained_types(world)
            asked = [request["conf"] for model in ("m1", "m3", "m5", "m2") for request in world.run(model)]
            if [conf["model"] for conf in asked if conf["hai_types"] == types] != (["m3", "m5"] if types else []):
                problems.append(f"{label}, HAI_1 {first}: the first decisions asked for {asked}")
            world.types = {**world.types, **moved}
            world.run("m6")
            try:
                requests = world.run("m4")
            except RuntimeError as error:
                if not refused or not all(part in str(error) for part in (*moved, "m2 (", "m4 (", drift_run_of_model("m2"), "new base run")):
                    problems.append(f"{label}, HAI_1 {first}: the error is not the refusal, or it names too little: {error}")
            else:
                if refused:
                    lists = {tuple(request["conf"]["hai_types"]) for request in requests}
                    problems.append(f"{label}, HAI_1 {first}: m3 and m5 have {types} and the four were asked for {lists or 'nothing'}")
                elif [request["conf"]["model"] for request in requests if request["conf"]["hai_types"] == types] != [*TRAINING_GROUP, "m3", "m5"]:
                    problems.append(f"{label}, HAI_1 {first}: the four were not asked for: {requests}")
            stored = verdict_of(world)
            judges = {"HAI_1": "m1", **dict.fromkeys(HAI_TYPES[1:], "m2")}
            if [stored.get(name) for name in ("judges", "hai_types", "drift_run")] != [judges, types, drift_run_of_model("m2")]:
                problems.append(f"{label}, HAI_1 {first}: the stored verdict is {stored}")
            if refused and any(reservation_of(world, model) for model in TRAINING_GROUP):
                problems.append(f"{label}, HAI_1 {first}: a training run of the four is reserved")
    return problems


def named_problems(label: str, key: str, name: str, step: Callable[[], Any]) -> Problems:
    """What is wrong when ``step`` does not stop with a launch record error that names the record ``key`` and what does not fit (``name``)."""
    try:
        return [f"{label}: nothing stopped it, and it gave {step()}"]
    except (LaunchError, RuntimeError) as error:
        named = isinstance(error, LaunchError) and key in str(error) and name in str(error)
        return [] if named else [f"{label}: the error is not the record's, or it does not name {name}: {error}"]


def a_stored_verdict_that_cannot_be_read_stops_the_next_decision(folder: Path) -> Problems:
    """m1 judges every type and decided first. When a field of the stored verdict of the base is damaged, over every field of the record table, or the verdict
    does not fit its base or its key, the decision of m3 fails and names the record and the field, because nothing says which types the base trains. The
    undamaged verdict lets m3 ask for its training."""
    world = PromotionBase({hai_type: ("m1", "drifted" if hai_type == "HAI_1" else "no_new_window") for hai_type in HAI_TYPES})
    world.run("m1")
    world.drift_task("m3", "success")
    rig, record = world.launches, verdict_of(world)
    key, judges, other = rig.preflight.store.run_key(world.base, "drift", "verdict"), record["judges"], "another run, job, attempt or event"
    unfit: list[tuple[str, str, dict[str, Any]]] = [
        ("another attempt of the base", "drift_run", {**record, "run_id": "features_deadbeef_9"}),
        ("the whole verdict of another base", other, {**record, "run_id": "features_deadbeef", "drift_run": "drift_ols_deadbeef"}),
        ("another job", other, {**record, "job": "serve"}),
        ("a drift run of another base", "drift_run", {**record, "drift_run": "drift_elastic_net_deadbeef_9"}),
        ("an empty list of judges", "judges", {**record, "judges": {}}),
        ("a type without its judge", "judges", {**record, "judges": dict(list(judges.items())[1:])}),
        ("an unknown judge", "judges", {**record, "judges": {**judges, "HAI_1": "m9"}}),
    ]
    problems = []
    for label, name, damaged in [*damaged_records(record, FIELDS["verdict"]), *unfit]:
        rig.records.objects[key] = json.dumps(damaged).encode()
        problems += named_problems(f"{name}, {label}", key, name, lambda: world.decide("m3"))
    rig.records.objects[key] = b"{"
    problems += named_problems("no JSON", key, "not JSON", lambda: world.decide("m3"))
    if world.trainings:
        problems.append(f"training runs {sorted(world.trainings)}")
    rig.records.objects[key] = json.dumps(record).encode()
    return problems + request_problems(world, world.decide("m3"), ("m3",))


def a_stored_reservation_that_does_not_fit_stops_the_decision_and_the_launch(folder: Path) -> Problems:
    """The launch store holds the reservation of m1's training run with one damaged field, over every field of the record table, or with a drift run that is no
    first drift run of its base. The last drift run asks for none of the four and reserves no other, and the launch of the reserved run is refused, both with
    the record and the field. The undamaged reservation, which the first drift run of another model of the base wrote, lets the four train."""
    world = PromotionBase()
    for model in ("m1", "m2", "m6"):
        world.run(model)
    world.drift_task("m4", "success")
    rig, first = world.launches, drift_run_of_model("m2", base=world.base)
    run = put_reservation(world, "m1", reserved_scope(world, "m1"), first)
    key = rig.preflight.store.run_key(run, training_family(rig.preflight.host["jobs"], "m1"), "reservation")
    record, conf = json.loads(rig.records.objects[key]), training_conf_of(world, "m1")
    scope = record["scope"]
    unfit: list[tuple[str, str, dict[str, Any]]] = [
        ("the same model on another base", "drift_run", {**record, "drift_run": "drift_ols_deadbeef"}),
        ("a later attempt", "drift_run", {**record, "drift_run": f"{first}_2"}),
        ("a training run", "drift_run", {**record, "drift_run": run}),
        ("no base run", "scope.base_run", {**record, "scope": {name: value for name, value in scope.items() if name != "base_run"}}),
        ("a base that is a model's features run", "scope.base_run", {**record, "scope": {**scope, "base_run": scope["features_run"]}}),
    ]
    problems = []
    for label, name, damaged in [*damaged_records(record, FIELDS["reservation"]), *unfit]:
        rig.records.objects[key] = json.dumps(damaged).encode()
        problems += named_problems(f"decision: {name}, {label}", key, name, lambda: world.decide("m4"))
        problems += named_problems(f"launch: {name}, {label}", key, name, lambda: launch_held_training(world, conf))
    del rig.records.objects[key]
    written = [model for model in TRAINING_GROUP if reservation_of(world, model) is not None]
    if written or world.trainings:
        problems.append(f"reservations of {written} and training runs {sorted(world.trainings)}")
    rig.records.objects[key] = json.dumps(record).encode()
    requests = world.decide("m4")
    problems += request_problems(world, requests)
    return problems + [f"{request['conf']['model']}: {refusal}" for request in requests if (refusal := launch_held_training(world, request["conf"]))]


def a_judges_run_of_another_features_run_is_refused(folder: Path) -> Problems:
    """The run under the ID of m2's first check on the base features_<hex>_2 checked another features run, as a second attempt. m2 judges a type, so the
    decision of m3 fails by name, whether that check passed or still runs."""
    problems = []
    for state in ("success", "running"):
        world = PromotionBase(base="features_deadbeef_2")
        for model in ("m1", "m4"):
            world.drift_task(model, "success")
        aliased = world.drift_task("m2", state)
        world.airflow.runs[(DRIFT_DAG, aliased)]["conf"] |= {"features_run": model_features_run_id("features_deadbeef", "m2"), "drift_attempt": 2}
        try:
            requests = world.run("m3")
        except RuntimeError as error:
            if not all(part in str(error) for part in (aliased, "(features_run, drift_attempt)", "new base run")):
                problems.append(f"{state}: the refusal names too little: {error}")
        else:
            problems.append(f"{state}: m3 decided on another run of its judge and asked for {len(requests)} runs")
    return problems


def a_wrong_run_of_a_model_that_trains_alone_stops_only_that_model(folder: Path) -> Problems:
    """The run under the ID of m3's first check is a later attempt, or was deleted after its check passed. m3 judges no type: the decision of the last judge
    asks for every other model, warns about m3's run and does not ask for m3."""
    problems = []
    for wrong in ("later attempt", "deleted"):
        world = PromotionBase()
        for model in MODELS:
            if model != "m4":
                world.run(model)
        run = drift_run_of_model("m3")
        if wrong == "deleted":
            del world.airflow.runs[(DRIFT_DAG, run)]
        else:
            world.airflow.runs[(DRIFT_DAG, run)]["conf"] |= {"drift_attempt": 2}
        try:
            problems += [f"{wrong}: {problem}" for problem in request_problems(world, world.run("m4"), (*TRAINING_GROUP, "m5"))]
        except RuntimeError as error:
            problems.append(f"{wrong}: the wrong run of m3 stopped the other models: {error}")
        problems += [] if any(run in line and "new base run" in line for line in world.lines) else [f"{wrong}: the log does not name {run}: {world.lines}"]
    return problems


def a_type_that_its_judge_refused_trains_nowhere(folder: Path) -> Problems:
    """The judge's record of HAI_2 is refused, also when no model's check could read who the judge is. No model trains HAI_2, HAI_1 still trains, and the log
    of every decision that asks for a training warns with the type and the reason."""
    problems = []
    for judge in ("m2", None):
        world = PromotionBase(judged(HAI_1=("m1", "drifted"), HAI_2=(judge, "refused")))
        for model in MODELS:
            world.drift_task(model, "success")
        for model in MODELS:
            world.lines.clear()
            requests = world.decide(model)
            types = [request["conf"]["hai_types"] for request in requests]
            if not types or any(found != ["HAI_1"] for found in types):
                problems.append(f"judge {judge}: {model} asked for {types}")
            if not any("refused HAI_2" in line and "feature_all_missing" in line for line in world.lines):
                problems.append(f"judge {judge}: no warning of {model} names HAI_2 and its reason: {world.lines}")
    return problems


def a_repeated_decision_of_a_judge_asks_for_the_same_runs(folder: Path) -> Problems:
    """All six trained. A repeat of the decision of a judge asks for runs that exist, with their settings, and creates none. So does the repeat of any other
    model, for its own set."""
    world = PromotionBase()
    for model in MODELS:
        world.run(model)
    created = dict(world.trainings)
    problems = [] if len(created) == len(MODELS) else [f"the training runs are {sorted(created)}"]
    for model, asked in (("m2", (*TRAINING_GROUP, "m3", "m5")), ("m6", TRAINING_GROUP), ("m3", ("m3",)), ("m5", ("m5",))):
        problems += [f"the repeat of {model}: {problem}" for problem in request_problems(world, world.decide(model), asked)]
    return problems + ([] if world.trainings == created else [f"a repeat created more training runs: {sorted(world.trainings)}"])


def cases() -> list[tuple[str, Callable[[Path], Problems]]]:
    stale = [record("HAI_1", run="drift_elastic_net_ffffffff", triggered=True)]
    return [
        ("dag_declares_the_graph", graph_is_declared),
        ("dag_one_drifted_type_starts_one_training_run", one_drifted_type_starts_one_training_run),
        ("dag_drifted_types_share_one_training_run", several_drifted_types_share_one_run),
        ("dag_quiet_records_start_nothing", quiet_records_start_nothing),
        ("dag_refuses_a_marker_that_judges_no_type", refuses("does not judge HAI_1", lambda: bucket_with([], whole=False))),
        ("dag_refuses_a_marker_that_leaves_a_type_out", refuses("does not judge HAI_2", lambda: bucket_with([record("HAI_1")], whole=False))),
        ("dag_decision_repeats", decision_repeats),
        ("dag_a_model_without_a_production_model_trains_every_type", a_model_without_a_production_model_trains_every_type),
        ("dag_a_changed_schema_trains_beside_a_drifted_type", a_changed_schema_trains_beside_a_drifted_type),
        ("dag_a_skip_names_its_reason", a_skip_names_its_reason),
        ("dag_a_notice_names_the_excluded_features", a_notice_names_the_excluded_features),
        (
            "dag_refuses_a_current_record_without_its_excluded_features",
            refuses("excluded features", lambda: bucket_with([{key: value for key, value in record("HAI_1").items() if key != "excluded_features"}])),
        ),
        ("dag_replays_records_of_the_earlier_versions", replays_a_legacy_record),
        (
            "dag_refuses_a_legacy_record_with_a_malformed_field",
            refuses("excluded features", lambda: bucket_with([record("HAI_1", legacy=True) | {"excluded_features": "c142"}])),
        ),
        ("dag_refuses_an_unknown_schema_version", refuses("schema version", lambda: bucket_with([record("HAI_1") | {"schema_version": 4}]))),
        ("dag_reads_the_native_fixture_records", reads_the_native_fixture_records),
        ("dag_replays_the_native_fixture_in_its_legacy_shape", replays_the_native_fixture_in_its_legacy_shape),
        (
            "dag_refuses_an_exclusion_for_another_reason",
            refuses("excluded features", lambda: bucket_with([record("HAI_1") | {"excluded_features": [{"name": "c142__value__number", "reason": "other"}]}])),
        ),
        (
            "dag_refuses_excluded_features_that_are_not_a_list",
            refuses("excluded features", lambda: bucket_with([record("HAI_1") | {"excluded_features": "c142"}])),
        ),
        ("dag_refuses_a_marker_without_the_gate_decision", refuses("no gate decision", lambda: bucket_with([record("HAI_1", triggered=True)], gated=False))),
        (
            "dag_refuses_the_gate_decision_of_another_model",
            refuses("another model", lambda: bucket_with([record("HAI_1", triggered=True)], model="m4")),
        ),
        (
            "dag_refuses_a_gate_that_skips_a_drifted_type",
            refuses("inconsistent", lambda: with_gate(bucket_with([record("HAI_1", triggered=True)]), train_types=[], train=False)),
        ),
        (
            "dag_refuses_a_gate_that_trains_a_quiet_type",
            refuses("inconsistent", lambda: with_gate(bucket_with([record("HAI_1")]), train_types=["HAI_1"], train=True)),
        ),
        ("dag_refuses_an_unsupported_unmonitored_reason", refuses("artifact_missing", no_production_model_changed_to_an_unsupported_reason)),
        (
            "dag_refuses_a_gate_without_its_decisions",
            refuses("inconsistent", lambda: with_gate(bucket_with([], unmonitored={"HAI_1": "no_production_model"}), decisions={}, train=False)),
        ),
        (
            "dag_refuses_a_marker_that_monitors_a_type_without_a_record",
            refuses("monitored", lambda: with_marker(bucket_with([record("HAI_1")]), monitored=["HAI_1", "HAI_2"])),
        ),
        (
            "dag_refuses_a_record_of_a_type_the_marker_does_not_monitor",
            refuses("monitored", lambda: with_marker(bucket_with([record("HAI_1"), record("HAI_2")]), monitored=["HAI_1"])),
        ),
        (
            "dag_refuses_a_type_named_monitored_and_unmonitored",
            refuses("names a type twice", lambda: with_marker(bucket_with([record("HAI_1")]), unmonitored={"HAI_1": "no_production_model"})),
        ),
        (
            "dag_refuses_an_unknown_unmonitored_type",
            refuses("unknown type", lambda: with_marker(bucket_with([record("HAI_1")]), unmonitored={"HAI_9": "no_production_model"})),
        ),
        ("dag_refuses_a_train_flag_that_contradicts_the_types", refuses("inconsistent", lambda: with_gate(valid_marker(), train=False))),
        ("dag_refuses_a_train_flag_on_a_gate_that_trains_nothing", refuses("inconsistent", lambda: with_gate(bucket_with([record("HAI_1")]), train=True))),
        (
            "dag_refuses_a_decision_that_trains_a_quiet_type",
            refuses(
                "inconsistent",
                lambda: with_gate(
                    valid_marker(), decisions={"HAI_1": {"train": True, "reason": "no_production_model"}, "HAI_2": {"train": True, "reason": "drifted"}}
                ),
            ),
        ),
        (
            "dag_refuses_a_decision_with_another_reason",
            refuses(
                "inconsistent",
                lambda: with_gate(
                    valid_marker(), decisions={"HAI_1": {"train": True, "reason": "drifted"}, "HAI_2": {"train": False, "reason": "not_drifted"}}
                ),
            ),
        ),
        (
            "dag_refuses_skip_reasons_that_differ_from_the_decisions",
            refuses("inconsistent", lambda: with_gate(bucket_with([record("HAI_1")]), skip_reasons={})),
        ),
        ("dag_refuses_a_gate_of_another_schema", refuses("inconsistent", lambda: with_gate(bucket_with([record("HAI_1")]), schema=1))),
        ("dag_refuses_a_marker_without_its_production_models", refuses("before drift decided training", a_marker_without_its_production_models)),
        (
            "dag_refuses_a_marker_that_names_another_production_model",
            refuses("Production model of HAI_1", lambda: with_marker(bucket_with([record("HAI_1")]), production={"HAI_1": "m2"})),
        ),
        (
            "dag_refuses_a_gate_that_trains_a_type_no_record_covers",
            refuses("inconsistent", lambda: with_gate(valid_marker(), train_types=["HAI_1", "HAI_3"])),
        ),
        ("dag_the_docstring_names_the_outcomes", the_docstring_names_the_outcomes),
        ("dag_a_refused_type_is_named_and_the_others_train", a_refused_type_is_named_and_the_others_train),
        ("dag_a_failed_read_is_tried_again", a_failed_read_is_tried_again),
        ("dag_a_lasting_read_error_names_itself", a_lasting_read_error_names_itself),
        ("dag_a_failed_airflow_read_is_tried_again", a_failed_airflow_read_is_tried_again),
        ("dag_a_wrong_airflow_answer_ends_the_decision", a_wrong_airflow_answer_ends_the_decision),
        ("dag_a_deleted_sibling_run_is_not_waited_for", a_deleted_sibling_run_is_not_waited_for),
        (
            "dag_a_task_list_that_does_not_give_the_siblings_check_ends_the_decision",
            a_task_list_that_does_not_give_the_siblings_check_ends_the_decision,
        ),
        ("dag_a_sibling_that_is_not_finished_asks_for_the_training_itself", a_sibling_that_is_not_finished_asks_for_the_training_itself),
        ("dag_a_sibling_whose_check_ended_without_a_pass_is_not_waited_for", a_sibling_whose_check_ended_without_a_pass_is_not_waited_for),
        ("dag_a_decision_says_what_it_did", a_decision_says_what_it_did),
        ("dag_the_reads_of_a_decision_end_before_its_task", the_reads_of_a_decision_end_before_its_task),
        ("dag_the_bucket_client_makes_one_bounded_try", the_bucket_client_makes_one_bounded_try),
        ("dag_refuses_a_refused_record_that_triggers", refuses("inconsistent", lambda: bucket_with([record("HAI_1", status="refused", triggered=True)]))),
        ("dag_refuses_a_record_of_another_run", refuses("another run", lambda: bucket_with(stale))),
        ("dag_refuses_a_run_without_its_marker", refuses("not complete", lambda: bucket_with([record("HAI_1")], marker=False))),
        ("dag_refuses_a_marker_of_another_run", refuses("another run", lambda: bucket_with([record("HAI_1")], marker_run="drift_elastic_net_ffffffff"))),
        ("dag_refuses_a_changed_record", refuses("changed", a_changed_record)),
        (
            "dag_refuses_an_unreadable_record",
            refuses("unreadable", lambda: bucket_with([record("HAI_1")], raw={"drift_HAI_2.json": b"{not json"}, whole=False)),
        ),
        ("dag_refuses_a_skipped_record_that_triggers", refuses("inconsistent", lambda: bucket_with([record("HAI_1", status="skipped", triggered=True)]))),
        (
            "dag_refuses_a_sensitivity_record_that_triggers",
            refuses("population", lambda: bucket_with([record("HAI_1", triggered=True, population="sensitivity")])),
        ),
        ("dag_step_reaches_the_launch_library", launch_step),
        ("dag_aws_decision_reaches_a_training_request", aws_decision_reaches_a_training_request),
        ("dag_local_lane_is_refused_by_name", local_lane_is_refused_by_name),
        ("dag_decide_reads_the_launch_bucket", decide_reads_the_launch_bucket),
        ("dag_research_finds_a_parent_of_each_promotion_model_for_every_trained_type", the_last_group_drift_run_starts_all_four(("m2", "m1", "m6", "m4"))),
        ("dag_m4_first_the_last_drift_run_starts_all_four", the_last_group_drift_run_starts_all_four(("m4", "m1", "m6", "m2"))),
        ("dag_m1_last_the_last_drift_run_starts_all_four", the_last_group_drift_run_starts_all_four(("m2", "m4", "m6", "m1"))),
        ("dag_m6_last_the_last_drift_run_starts_all_four", the_last_group_drift_run_starts_all_four(("m1", "m2", "m4", "m6"))),
        ("dag_an_m6_drift_failure_holds_the_promotion_training", an_m6_drift_failure_holds_the_promotion_training),
        ("dag_a_base_with_no_production_model_trains_every_type_on_all_six", a_base_with_no_production_model_trains_every_type_on_all_six),
        ("dag_a_failed_group_drift_check_holds_all_four", a_failed_group_drift_check_holds_all_four),
        ("dag_a_hand_started_drift_run_waits_for_the_others", a_hand_started_drift_run_waits_for_the_others),
        ("dag_a_repeated_drift_run_starts_nothing_new", a_repeated_drift_run_starts_nothing_new),
        ("dag_two_drift_runs_that_decide_together_reuse_the_four_runs", two_drift_runs_that_decide_together_reuse_the_four_runs),
        ("dag_a_later_drift_attempt_trains_none_of_the_four", a_later_drift_attempt_trains_none_of_the_four),
        ("dag_a_later_drift_attempt_after_the_training_starts_nothing", a_later_drift_attempt_after_the_training_starts_nothing),
        ("dag_an_explicit_attempt_under_a_first_check_id_starts_nothing", an_explicit_attempt_under_a_first_check_id_starts_nothing),
        ("dag_an_explicit_attempt_is_not_a_sibling_first_check", an_explicit_attempt_is_not_a_sibling_first_check),
        ("dag_a_first_check_that_spells_out_attempt_one_takes_part", a_first_check_that_spells_out_attempt_one_takes_part),
        ("dag_a_later_base_attempt_trains_all_four", a_later_base_attempt_trains_all_four),
        ("dag_a_training_run_with_other_settings_stops_all_four", a_training_run_with_other_settings_stops_all_four),
        ("dag_a_training_run_with_the_same_settings_is_reused", a_training_run_with_the_same_settings_is_reused),
        ("dag_a_training_run_only_airflow_holds_is_judged_at_its_launch", a_training_run_only_airflow_holds_is_judged_at_its_launch),
        ("dag_the_decision_reserves_the_four_runs_before_any_trigger", the_decision_reserves_the_four_runs_before_any_trigger),
        ("dag_two_decisions_at_once_share_one_reservation", two_decisions_at_once_share_one_reservation),
        ("dag_a_reservation_with_another_scope_stops_all_four", a_reservation_with_another_scope_stops_all_four),
        ("dag_a_start_that_takes_a_reserved_run_trains_nothing", a_start_that_takes_a_reserved_run_trains_nothing),
        ("dag_a_reservation_left_by_a_failed_trigger_is_reused", a_reservation_left_by_a_failed_trigger_is_reused),
        ("dag_a_group_publication_of_another_base_stops_all_four", a_group_publication_of_another_base_stops_all_four),
        ("dag_refuses_a_sibling_run_of_another_features_run", a_sibling_run_of_another_features_run_is_refused),
        ("dag_refuses_a_missing_sibling_marker", a_sibling_marker_is_read_and_rechecked("missing", "not complete")),
        ("dag_refuses_an_inconsistent_sibling_gate", a_sibling_marker_is_read_and_rechecked("changed", "inconsistent")),
        ("dag_refuses_a_denied_sibling_marker", a_sibling_marker_is_read_and_rechecked("denied", "AccessDenied")),
        ("dag_refuses_a_sibling_marker_without_its_production_models", a_sibling_marker_is_read_and_rechecked("old", "before drift decided training")),
        ("dag_no_drift_trains_nothing", no_drift_trains_nothing),
        ("dag_a_type_that_its_judge_trains_is_trained_by_all_six", a_type_that_its_judge_trains_is_trained_by_all_six),
        ("dag_each_set_is_asked_for_once_its_checks_and_the_judges_passed", each_set_is_asked_for_once_its_checks_and_the_judges_passed),
        ("dag_a_judge_that_trains_alone_asks_for_the_group", a_judge_that_trains_alone_asks_for_the_group),
        ("dag_a_failed_check_of_a_judge_stops_every_model", a_failed_check_of_a_judge_stops_every_model),
        ("dag_a_failed_check_of_a_model_that_judges_nothing_stops_its_own_set", a_failed_check_of_a_model_that_judges_nothing_stops_its_own_set),
        ("dag_refuses_a_judge_whose_marker_names_another_model", a_judge_whose_marker_names_another_model_is_refused),
        ("dag_a_production_model_that_changes_between_two_decisions_splits_no_base", a_production_model_that_changes_between_two_decisions_splits_no_base),
        ("dag_a_stored_verdict_that_cannot_be_read_stops_the_next_decision", a_stored_verdict_that_cannot_be_read_stops_the_next_decision),
        (
            "dag_a_stored_reservation_that_does_not_fit_stops_the_decision_and_the_launch",
            a_stored_reservation_that_does_not_fit_stops_the_decision_and_the_launch,
        ),
        ("dag_refuses_a_judges_run_of_another_features_run", a_judges_run_of_another_features_run_is_refused),
        ("dag_a_wrong_run_of_a_model_that_trains_alone_stops_only_that_model", a_wrong_run_of_a_model_that_trains_alone_stops_only_that_model),
        ("dag_a_type_that_its_judge_refused_trains_nowhere", a_type_that_its_judge_refused_trains_nowhere),
        ("dag_a_repeated_decision_of_a_judge_asks_for_the_same_runs", a_repeated_decision_of_a_judge_asks_for_the_same_runs),
    ]
