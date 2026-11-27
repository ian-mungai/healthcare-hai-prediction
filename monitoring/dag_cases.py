"""E2E cases for ``dags/drift_monitoring_dag.py`` on synthetic drift records, with a declared stand-in for the Airflow SDK.

The real DAG file runs against stand-ins for ``airflow.sdk``, the standard provider's ``TriggerDagRunOperator`` and ``AirflowSkipException``, as the other
DAG cases do. The stand-ins record the graph the file declares and keep each task's function, so the cases run the real task bodies with a chosen DAG run
context. The launch library is stood in by a captured ``launch_step``. The task states that ``decide`` reads of the other promotion models' drift runs come from
the in-memory Airflow API of ``scripts/orchestration/airflow_api_fake.py`` through the real runtime readers. The generic cases use m3, which no other model
waits for. What this proves: the declared graph, the trigger arguments, the decision from records, the training configuration against the real validators,
the skip for nothing to monitor and that the three promotion models train together. What it does not prove: that Airflow accepts the graph, maps the trigger
over the list, or starts ``training_dag``. That needs ``airflow dags test`` in the orchestration image.
"""

from __future__ import annotations

import hashlib
import importlib
import importlib.util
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

from monitoring import drift_gate
from monitoring.aws_cases import MemoryS3
from orchestration.training_contract import (
    DAG_PARAM_DEFAULTS,
    HAI_TYPES,
    LAUNCH_LANES,
    PROMOTION_MODELS,
    RUN_ID,
    SET_RUN,
    base_run_of,
    model_drift_run_id,
    model_features_run_id,
    model_training_run_id,
    parameters_for,
    route_run_conf,
    run_id_pattern,
    trained_run_id,
)
from scripts.orchestration.airflow_api_fake import Cluster

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "dags/drift_monitoring_dag.py"
DRIFT_RUN = "drift_mixed_effects_0a1b2c3d"
FEATURES_RUN = "features_mixed_effects_feed5eed"
DRIFT_DAG = "drift_monitoring_dag"
BUCKET = "bucket-for-tests"
Problems = list[str]
CONTEXT: dict[str, Any] = {}


class Rule(StrEnum):
    ALL_SUCCESS = "all_success"
    ALL_DONE = "all_done"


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


class TriggerDagRunOperator:
    """Record ``partial(...).expand_kwargs(source)`` as one mapped task fed by the source task."""

    @staticmethod
    def partial(**settings: Any) -> SimpleNamespace:
        def expand_kwargs(source: Any) -> Node:
            if Dag.current is None:
                raise ValueError("an operator was created outside its DAG")
            node = Node(settings["task_id"], settings)
            node.upstream_task_ids.add(source.operator.task_id)
            Dag.current.task_dict[node.task_id] = node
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
    for module, name, value in ((exceptions, "AirflowSkipException", SkipSignal), (trigger, "TriggerDagRunOperator", TriggerDagRunOperator)):
        setattr(module, name, value)
    names = ("airflow", "airflow.providers", "airflow.providers.standard", "airflow.providers.standard.operators")
    return {
        **{name: ModuleType(name) for name in names},
        "airflow.sdk": sdk,
        "airflow.sdk.exceptions": exceptions,
        "airflow.providers.standard.operators.trigger_dagrun": trigger,
    }


@contextmanager
def loaded_dag() -> Any:
    """Load the real DAG file against the stand-ins and give back its module, restoring the real ``orchestration.dag_runtime`` afterwards."""
    previous = sys.modules.pop("orchestration.dag_runtime", None)
    try:
        with mock.patch.dict(sys.modules, modules()):
            specification = importlib.util.spec_from_file_location("drift_dag_under_test", DAG_FILE)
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
    """A drift record in the shape the drift task writes now (schema version 2, with ``excluded_features``); ``legacy`` is the version 1 shape of a run
    stored before the field existed."""
    found = {
        "schema_version": 1 if legacy else 2,
        "kind": "drift_record",
        "run_id": run,
        "hai_type": hai_type,
        "population": population,
        "status": status,
        "skip_reason": "no_new_window" if status == "skipped" else None,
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
) -> MemoryS3:
    """An in-memory bucket as the task's publish phase leaves it: the records, then the marker that names them and, for a run of one model, the gate's
    decision of that model (``monitoring.drift_gate``)."""
    s3 = MemoryS3()
    publish(s3, records, marker=marker, marker_run=marker_run, raw=raw, unmonitored=unmonitored, model=model, gated=gated)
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
) -> None:
    """Add one drift run's records and marker to the bucket, as the task's publish phase does."""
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
            baseline = {"monitored": document["monitored"], "unmonitored": document["unmonitored"]}
            document |= {"model": model, "gate": drift_gate.decide(model, baseline, {item["hai_type"]: item for item in records})}
        s3.put_object(Bucket=BUCKET, Key=f"drift/{drift_run}/_complete.json", Body=json.dumps(document).encode())


def decide(module: Any, s3: MemoryS3, *, mlflow: str = "aws", model: str = "m3") -> list[dict[str, Any]]:
    """Run the real ``decide`` task body for the DRIFT_RUN of one model run's set against the in-memory bucket."""
    CONTEXT["context"] = {"params": {"run_id": DRIFT_RUN, "mode": "real", "mlflow": mlflow, "model": model, "features_run": FEATURES_RUN}}
    with mock.patch.dict(os.environ, {"HAI_LAUNCH_BUCKET": BUCKET}), mock.patch.object(module, "s3_client", return_value=s3):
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
        if trigger.get("fail_when_dag_is_paused") is not True:
            problems.append("a trigger of a paused training_dag would pass silently")
        params = dag.settings["params"]
        if params["run_id"].settings.get("pattern") != f"^{run_id_pattern('drift', qualified=True)}$" or params["mode"].settings.get("enum") != ["real"]:
            problems.append("the run_id pattern differs from the training DAG's or the mode is not real only")
        if params["features_run"].default is not None or params["features_run"].settings.get("pattern") != f"^{SET_RUN}$":
            problems.append("the features_run is not a required run ID: the drift check reads one published set, never the latest")
        return problems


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
    """Round 2 review H4: with the aws lane (the only one a launched DAG step accepts) a drifted type becomes a training request whose parameters the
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


def a_run_with_nothing_to_monitor_starts_nothing(folder: Path) -> Problems:
    """Every type unmonitored: the marker names no record. The run ends well and the trigger is skipped."""
    with loaded_dag() as module:
        requests = decide(module, bucket_with([]))
        return [] if requests == [] else [f"an empty marker started {requests}"]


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


def replays_a_legacy_record(folder: Path) -> Problems:
    """A run stored by the drift task before ``excluded_features`` existed (schema version 1) is read again by ``decide`` as it always was: the decision is the
    gate's, and no notice names an exclusion."""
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
            quiet = decide(module, bucket_with([record("HAI_1", legacy=True), record("HAI_2", legacy=True, triggered=True)]))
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

    return native_decision(real_image_dags.drift_objects(DRIFT_RUN, "m3"))


def replays_the_native_fixture_in_its_legacy_shape(folder: Path) -> Problems:
    from scripts.orchestration import real_image_dags

    return native_decision(real_image_dags.drift_objects(DRIFT_RUN, "m3", legacy=True))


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


# The gate results of pipeline_c693ea4b: m2 (Elastic Net) trained HAI_2 to HAI_4 only and m4 (Gradient boosting) HAI_1, HAI_3, HAI_5 and HAI_6 only. The m1
# (OLS baseline) gate is synthetic: quiet.
LIVE_GATES: dict[str, tuple[str, ...]] = {"m1": (), "m2": ("HAI_2", "HAI_3", "HAI_4"), "m4": ("HAI_1", "HAI_3", "HAI_5", "HAI_6")}
LIVE_BASE = "features_c693ea4b"
QUIET_GATES: dict[str, tuple[str, ...]] = {model: () for model in PROMOTION_MODELS}


def drift_run_of_model(model: str, attempt: int | None = None, base: str = LIVE_BASE) -> str:
    return model_drift_run_id(model_features_run_id(base, model), attempt)


class PromotionBase:
    """The drift runs of the promotion models on one base: the bucket they publish to, the Airflow API that holds their task states and the training runs that
    their triggers create. A repeated training run ID is dropped, as the trigger operator's ``skip_when_already_exists`` drops it."""

    def __init__(self, gates: dict[str, tuple[str, ...]] | None = None, base: str = LIVE_BASE) -> None:
        self.gates, self.base = gates or LIVE_GATES, base
        self.s3, self.airflow = MemoryS3(), Cluster()
        self.trainings: dict[str, dict[str, Any]] = {}
        self.lines: list[str] = []

    def publish_marker(self, model: str, drift: str) -> None:
        records = [
            record(hai_type, run=drift, triggered=True) if hai_type in self.gates[model] else record(hai_type, run=drift, status="skipped")
            for hai_type in HAI_TYPES
        ]
        publish(self.s3, records, drift_run=drift, model=model)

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

    def decide(self, model: str, attempt: int | None = None) -> list[dict[str, Any]]:
        """The real ``decide`` of the drift run of ``model``, against the bucket and the Airflow API, with its log lines kept."""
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
            CONTEXT["context"] = {"params": {**DAG_PARAM_DEFAULTS[DRIFT_DAG], **held}}
            try:
                with (
                    mock.patch.dict(os.environ, {"HAI_LAUNCH_BUCKET": BUCKET}),
                    mock.patch.object(module, "s3_client", return_value=self.s3),
                    mock.patch.object(module.dag_runtime, "airflow_call", self.airflow),
                ):
                    requests: list[dict[str, Any]] = module.dag.task_dict["decide"].function()
            finally:
                logger.removeHandler(handler)
                logger.setLevel(previous)
        for request in requests:
            self.airflow.create("training_dag", request["trigger_run_id"], "dag", dict(request["conf"]))
            self.trainings.setdefault(request["trigger_run_id"], request["conf"])
        return requests

    def run(self, model: str, attempt: int | None = None, state: str = "success") -> list[dict[str, Any]]:
        """One whole drift run: its ``drift_run`` task and, when it succeeded, ``decide``."""
        self.drift_task(model, state, attempt)
        return self.decide(model, attempt) if state == "success" else []


def union_of(gates: dict[str, tuple[str, ...]]) -> list[str]:
    return [hai_type for hai_type in HAI_TYPES if any(hai_type in types for types in gates.values())]


def three_requests_problems(world: PromotionBase, requests: list[dict[str, Any]]) -> Problems:
    """The requests of the drift run that started the training: one for each promotion model, from its own drift run, all on the union and the one base."""
    union = union_of(world.gates)
    if sorted(request["conf"]["model"] for request in requests) != sorted(PROMOTION_MODELS):
        return [f"the last drift run asked for {[request['conf']['model'] for request in requests]}, not m1, m2 and m4"]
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
            "hai_types": union,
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

    union = [hai_type for hai_type in HAI_TYPES if any(hai_type in conf["hai_types"] for conf in world.trainings.values())]
    runs = [
        SimpleNamespace(
            info=SimpleNamespace(start_time=0),
            data=SimpleNamespace(tags={"model": conf["model"], "population": "primary", "run_id": run, run_tracking.COMPLETE_TAG: "1"}),
        )
        for run, conf in world.trainings.items()
    ]
    problems = [] if union == union_of(world.gates) else [f"the training runs cover {union}, not every type a gate trained"]
    for hai_type in union:
        held = [item for item in runs if hai_type in world.trainings[item.data.tags["run_id"]]["hai_types"]]
        store = SimpleNamespace(search_runs=lambda *arguments, found=held, **settings: found)
        try:
            research.parents_of(store, "1", hai_type, {"base_run": world.base, "population": "primary"})
        except JobFailure as error:
            problems.append(str(error))
    return problems


def the_last_promotion_drift_run_starts_all_three(order: tuple[str, ...]) -> Callable[[Path], Problems]:
    """Whatever order the three drift runs end in, the first two start nothing and name the run they wait for, and the last one starts all three trainings."""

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
        problems += three_requests_problems(world, world.run(order[-1]))
        if sorted(world.trainings) != sorted(trained_run_id(world.base, model) for model in PROMOTION_MODELS):
            problems.append(f"the training runs are {sorted(world.trainings)}")
        if not any("union" in line and all(hai_type in line for hai_type in union_of(world.gates)) for line in world.lines):
            problems.append(f"the log does not name the union of the three gates: {world.lines}")
        return problems + research_parent_problems(world)

    return case


def a_failed_promotion_drift_check_holds_all_three(folder: Path) -> Problems:
    problems = []
    for failed in PROMOTION_MODELS:
        for state in ("failed", "upstream_failed", "running"):
            world = PromotionBase()
            others = [model for model in PROMOTION_MODELS if model != failed]
            world.run(failed, state=state)
            for model in others:
                if world.run(model):
                    problems.append(f"{model} trained although the drift check of {failed} is {state}")
            if world.trainings:
                problems.append(f"{failed} {state}: training runs {sorted(world.trainings)}")
    return problems


def a_hand_started_drift_run_waits_for_the_others(folder: Path) -> Problems:
    """A drift run of one promotion model with no run of the others on the base (Airflow holds no such run) trains nothing, whatever its own gate says."""
    world = PromotionBase()
    requests = world.run("m4")
    named = [drift_run_of_model(model) for model in ("m1", "m2")]
    problems = [] if requests == [] and not world.trainings else [f"a hand-started drift run trained: {requests}"]
    return problems + ([] if any(all(run in line for run in named) for line in world.lines) else [f"the log names no run it waits for: {world.lines}"])


def a_repeated_drift_run_starts_nothing_new(folder: Path) -> Problems:
    """A retried ``decide`` of the last run, and of an earlier one once all three passed, asks for the same three training runs with the same settings, so the
    trigger finds each there and starts nothing new."""
    world = PromotionBase()
    world.run("m2")
    world.run("m1")
    first = world.run("m4")
    created = dict(world.trainings)
    problems = three_requests_problems(world, first)
    for model in ("m4", "m2", "m1"):
        again = world.decide(model)
        if again != first:
            problems.append(f"the repeat of {model} asks for {again}, not the same requests")
    return problems + ([] if world.trainings == created else [f"a repeat created more training runs: {sorted(world.trainings)}"])


def quiet_promotion_gates_start_nothing(folder: Path) -> Problems:
    world = PromotionBase(QUIET_GATES)
    requests = [request for model in PROMOTION_MODELS for request in world.run(model)]
    problems = [] if requests == [] else [f"three quiet gates started {requests}"]
    named = [model for model in PROMOTION_MODELS if not any(f"no training of {model} " in line and "no_new_window" in line for line in world.lines)]
    return problems + ([f"the log does not name the skip reasons of {named}: {world.lines}"] if named else [])


def one_gate_of_the_three_trains_all_three(folder: Path) -> Problems:
    """Only m4 trains HAI_6: m1 and m2, whose own gates are quiet, train it too, and no type that no gate trains is added."""
    gates = {"m1": (), "m2": (), "m4": ("HAI_6",)}
    world = PromotionBase(gates)
    world.run("m4")
    world.run("m1")
    requests = world.run("m2")
    return three_requests_problems(world, requests) + research_parent_problems(world)


def a_later_drift_attempt_trains_none_of_the_three(folder: Path) -> Problems:
    """A first drift check of one promotion model failed and the other two passed. Its later attempt, which passes last, starts no training of any of the
    three and logs that the group needs a new base run."""
    problems = []
    for failed in PROMOTION_MODELS:
        world = PromotionBase()
        world.run(failed, state="failed")
        requests = [request for model in PROMOTION_MODELS if model != failed for request in world.run(model)]
        world.lines.clear()
        requests += world.run(failed, attempt=2)
        if requests or world.trainings:
            problems.append(f"{failed} attempt 2 started training: {sorted(world.trainings)}")
        later = drift_run_of_model(failed, 2)
        if not any("later drift attempt" in line and later in line and "new base run" in line for line in world.lines):
            problems.append(f"{failed}: the log does not name the later attempt and the new base run: {world.lines}")
    return problems


def a_later_drift_attempt_after_the_training_starts_nothing(folder: Path) -> Problems:
    """The three trained the union. A later attempt whose gate trains one more type starts no training run of its own: research needs all three on one union."""
    world = PromotionBase({"m1": (), "m2": (), "m4": ("HAI_6",)})
    for model in PROMOTION_MODELS:
        world.run(model)
    before = dict(world.trainings)
    world.gates = {**world.gates, "m2": ("HAI_1",)}
    requests = world.run("m2", attempt=2)
    runs = sorted(run for dag, run in world.airflow.runs if dag == "training_dag")
    problems = [] if requests == [] and world.trainings == before and runs == sorted(before) else [f"the later attempt started training: {requests} {runs}"]
    return problems + ([] if any("new base run" in line for line in world.lines) else [f"the log names no new base run: {world.lines}"])


def a_later_base_attempt_trains_all_three(folder: Path) -> Problems:
    """An attempt is later only against the base run's own attempt: on the base features_<hex>_2 the first drift runs carry _2 and start all three."""
    world = PromotionBase(base=f"{LIVE_BASE}_2")
    world.run("m2")
    world.run("m1")
    return three_requests_problems(world, world.run("m4")) + research_parent_problems(world)


def training_conf_of(world: PromotionBase, model: str) -> dict[str, Any]:
    """The settings the last drift run gives the training run of ``model``."""
    fixed, _ = route_run_conf("training", world.base, model)
    return {**fixed, "hai_types": union_of(world.gates)}


def a_training_run_with_other_settings_stops_all_three(folder: Path) -> Problems:
    """A run exists under one promotion model's training run ID with other types, another trigger or an extra setting (a hand start). The last drift run
    asks for none of the three, so no model trains on a union the others lack, and its failure names the run, the setting and the new base run."""
    problems = []
    for taken in PROMOTION_MODELS:
        for name, value in (("hai_types", ["HAI_3"]), ("trigger", "manual"), ("unexpected", "x")):
            world = PromotionBase()
            run = trained_run_id(world.base, taken)
            world.airflow.create("training_dag", run, "earlier", {**training_conf_of(world, taken), name: value})
            world.run("m1")
            world.run("m2")
            try:
                requests = world.run("m4")
            except RuntimeError as error:
                if not all(part in str(error) for part in (run, name, "new base run")):
                    problems.append(f"{taken} {name}: the refusal names too little: {error}")
            else:
                problems.append(f"{taken} {name}: the last drift run asked for {[request['trigger_run_id'] for request in requests]}")
            if world.trainings:
                problems.append(f"{taken} {name}: training runs {sorted(world.trainings)}")
    return problems


def a_training_run_with_the_same_settings_is_reused(folder: Path) -> Problems:
    """A run that exists with the settings the drift run gives, with a form default left out or the lineage provider's setting added, is the same run: all
    three requests are made and the trigger finds it there."""
    problems = []
    changes: tuple[dict[str, Any] | None, ...] = ({}, {"openlineage": {"parentRunId": "x"}}, None)  # None leaves the form defaults out
    for change in changes:
        world = PromotionBase()
        conf = training_conf_of(world, "m2")
        if change is None:
            conf = {key: value for key, value in conf.items() if key not in ("population", "mlflow")}
        else:
            conf |= change
        world.airflow.create("training_dag", trained_run_id(world.base, "m2"), "earlier", conf)
        world.run("m1")
        world.run("m2")
        try:
            problems += three_requests_problems(world, world.run("m4"))
        except RuntimeError as error:
            problems.append(f"{'defaults left out' if change is None else change}: an identical run was refused: {error}")
    return problems


def a_sibling_run_of_another_features_run_is_refused(folder: Path) -> Problems:
    """Attempt 2 of the check of features_<model>_<hex> has the run ID of the first check of features_<model>_<hex>_2. On the base features_<hex>_2 such a
    sibling run is refused by name, whether its check passed or still runs, and its marker trains nothing."""
    problems = []
    for state in ("success", "running"):
        world = PromotionBase(base="features_deadbeef_2")
        aliased = world.drift_task("m2", state)
        earlier = model_features_run_id("features_deadbeef", "m2")
        world.airflow.runs[(DRIFT_DAG, aliased)]["conf"] |= {"features_run": earlier, "drift_attempt": 2}
        try:
            world.run("m1")
            requests = world.run("m4")
        except RuntimeError as error:
            if not all(part in str(error) for part in (aliased, earlier, model_features_run_id(world.base, "m2"), "new base run")):
                problems.append(f"{state}: the refusal names too little: {error}")
        else:
            problems.append(f"{state}: the aliased sibling run was accepted: {requests}")
        if world.trainings:
            problems.append(f"{state}: training runs {sorted(world.trainings)}")
    return problems


def an_explicit_attempt_under_a_first_check_id_starts_nothing(folder: Path) -> Problems:
    """On the base features_<hex>_2, ``--drift-attempt 2`` derives the ID of the first check. The run's conf names the attempt, so it is a later attempt:
    although the other two checks passed, it starts no training and logs that the group needs a new base run."""
    problems = []
    for retried in PROMOTION_MODELS:
        world = PromotionBase(base="features_deadbeef_2")
        for model in PROMOTION_MODELS:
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
    for retried in PROMOTION_MODELS:
        for state in ("success", "running"):
            world = PromotionBase(base="features_deadbeef_2")
            taken = world.drift_task(retried, state, attempt=2)
            first, last = (model for model in PROMOTION_MODELS if model != retried)
            requests: list[dict[str, Any]] = []
            refusals = []
            for model in (first, last):
                try:
                    requests += world.run(model)
                except RuntimeError as error:
                    refusals.append(str(error))
            if not refusals or not all(part in refusal for refusal in refusals for part in (taken, "drift attempt 2", "new base run")):
                problems.append(f"{retried} {state}: the sibling was not refused by name: {refusals}")
            if requests or world.trainings:
                problems.append(f"{retried} {state}: training runs {sorted(world.trainings)}")
    return problems


def a_first_check_that_spells_out_attempt_one_takes_part(folder: Path) -> Problems:
    """Attempt 1 named in the conf, as the Airflow form stores it, is the first check: it starts the training and counts as a sibling."""
    problems = []
    for spelled in PROMOTION_MODELS:
        world = PromotionBase()
        others = [model for model in PROMOTION_MODELS if model != spelled]
        for order in ((spelled, *others), (*others, spelled)):
            world = PromotionBase()
            requests = []
            for model in order:
                drift = world.drift_task(model, "success")
                if model == spelled:
                    world.airflow.runs[(DRIFT_DAG, drift)]["conf"] |= {"drift_attempt": 1}
                requests = world.decide(model)
            problems += three_requests_problems(world, requests)
    return problems


def a_sibling_marker_is_read_and_rechecked(damage: str, detail: str) -> Callable[[Path], Problems]:
    def case(folder: Path) -> Problems:
        world = PromotionBase()
        world.run("m1")
        world.run("m2")
        key = (BUCKET, f"drift/{drift_run_of_model('m2')}/_complete.json")
        if damage == "missing":
            del world.s3.objects[key]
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


def another_model_asks_airflow_nothing(folder: Path) -> Problems:
    """m3, m5 and m6 train from their own gate only: ``decide`` reads no other run of Airflow's."""
    with loaded_dag() as module:
        with mock.patch.object(module.dag_runtime, "airflow_call", side_effect=AssertionError("m3 asked Airflow")) as asked:
            requests = decide(module, bucket_with([record("HAI_1", triggered=True)]), model="m3")
        problems = [] if asked.call_count == 0 else ["decide of m3 asked the Airflow API"]
        types = [request["conf"]["hai_types"] for request in requests]
        return problems + ([] if types == [["HAI_1"]] else [f"m3 asked for {types}"])


def cases() -> list[tuple[str, Callable[[Path], Problems]]]:
    stale = [record("HAI_1", run="drift_elastic_net_ffffffff", triggered=True)]
    return [
        ("dag_declares_the_graph", graph_is_declared),
        ("dag_one_drifted_type_starts_one_training_run", one_drifted_type_starts_one_training_run),
        ("dag_drifted_types_share_one_training_run", several_drifted_types_share_one_run),
        ("dag_quiet_records_start_nothing", quiet_records_start_nothing),
        ("dag_nothing_to_monitor_starts_nothing", a_run_with_nothing_to_monitor_starts_nothing),
        ("dag_decision_repeats", decision_repeats),
        ("dag_a_model_without_a_production_model_trains_every_type", a_model_without_a_production_model_trains_every_type),
        ("dag_a_changed_schema_trains_beside_a_drifted_type", a_changed_schema_trains_beside_a_drifted_type),
        ("dag_a_skip_names_its_reason", a_skip_names_its_reason),
        ("dag_a_notice_names_the_excluded_features", a_notice_names_the_excluded_features),
        (
            "dag_refuses_a_current_record_without_its_excluded_features",
            refuses("excluded features", lambda: bucket_with([{key: value for key, value in record("HAI_1").items() if key != "excluded_features"}])),
        ),
        ("dag_replays_a_legacy_record_without_the_field", replays_a_legacy_record),
        (
            "dag_refuses_a_legacy_record_with_a_malformed_field",
            refuses("excluded features", lambda: bucket_with([record("HAI_1", legacy=True) | {"excluded_features": "c142"}])),
        ),
        ("dag_refuses_an_unknown_schema_version", refuses("schema version", lambda: bucket_with([record("HAI_1") | {"schema_version": 3}]))),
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
        ("dag_refuses_a_gate_of_another_schema", refuses("inconsistent", lambda: with_gate(bucket_with([record("HAI_1")]), schema=2))),
        (
            "dag_refuses_a_gate_that_trains_a_type_no_record_covers",
            refuses("inconsistent", lambda: with_gate(valid_marker(), train_types=["HAI_1", "HAI_3"])),
        ),
        ("dag_refuses_a_record_of_another_run", refuses("another run", lambda: bucket_with(stale))),
        ("dag_refuses_a_run_without_its_marker", refuses("not complete", lambda: bucket_with([record("HAI_1")], marker=False))),
        ("dag_refuses_a_marker_of_another_run", refuses("another run", lambda: bucket_with([record("HAI_1")], marker_run="drift_elastic_net_ffffffff"))),
        ("dag_refuses_a_changed_record", refuses("changed", a_changed_record)),
        ("dag_refuses_an_unreadable_record", refuses("unreadable", lambda: bucket_with([record("HAI_1")], raw={"drift_HAI_2.json": b"{not json"}))),
        ("dag_refuses_a_skipped_record_that_triggers", refuses("inconsistent", lambda: bucket_with([record("HAI_1", status="skipped", triggered=True)]))),
        (
            "dag_refuses_a_sensitivity_record_that_triggers",
            refuses("population", lambda: bucket_with([record("HAI_1", triggered=True, population="sensitivity")])),
        ),
        ("dag_step_reaches_the_launch_library", launch_step),
        ("dag_aws_decision_reaches_a_training_request", aws_decision_reaches_a_training_request),
        ("dag_local_lane_is_refused_by_name", local_lane_is_refused_by_name),
        ("dag_decide_reads_the_launch_bucket", decide_reads_the_launch_bucket),
        ("dag_research_finds_a_parent_of_each_promotion_model_for_every_trained_type", the_last_promotion_drift_run_starts_all_three(("m2", "m1", "m4"))),
        ("dag_m4_first_the_last_drift_run_starts_all_three", the_last_promotion_drift_run_starts_all_three(("m4", "m1", "m2"))),
        ("dag_m1_last_the_last_drift_run_starts_all_three", the_last_promotion_drift_run_starts_all_three(("m2", "m4", "m1"))),
        ("dag_a_failed_promotion_drift_check_holds_all_three", a_failed_promotion_drift_check_holds_all_three),
        ("dag_a_hand_started_drift_run_waits_for_the_others", a_hand_started_drift_run_waits_for_the_others),
        ("dag_a_repeated_drift_run_starts_nothing_new", a_repeated_drift_run_starts_nothing_new),
        ("dag_quiet_promotion_gates_start_nothing", quiet_promotion_gates_start_nothing),
        ("dag_one_gate_of_the_three_trains_all_three", one_gate_of_the_three_trains_all_three),
        ("dag_a_later_drift_attempt_trains_none_of_the_three", a_later_drift_attempt_trains_none_of_the_three),
        ("dag_a_later_drift_attempt_after_the_training_starts_nothing", a_later_drift_attempt_after_the_training_starts_nothing),
        ("dag_an_explicit_attempt_under_a_first_check_id_starts_nothing", an_explicit_attempt_under_a_first_check_id_starts_nothing),
        ("dag_an_explicit_attempt_is_not_a_sibling_first_check", an_explicit_attempt_is_not_a_sibling_first_check),
        ("dag_a_first_check_that_spells_out_attempt_one_takes_part", a_first_check_that_spells_out_attempt_one_takes_part),
        ("dag_a_later_base_attempt_trains_all_three", a_later_base_attempt_trains_all_three),
        ("dag_a_training_run_with_other_settings_stops_all_three", a_training_run_with_other_settings_stops_all_three),
        ("dag_a_training_run_with_the_same_settings_is_reused", a_training_run_with_the_same_settings_is_reused),
        ("dag_refuses_a_sibling_run_of_another_features_run", a_sibling_run_of_another_features_run_is_refused),
        ("dag_refuses_a_missing_sibling_marker", a_sibling_marker_is_read_and_rechecked("missing", "not complete")),
        ("dag_refuses_an_inconsistent_sibling_gate", a_sibling_marker_is_read_and_rechecked("changed", "inconsistent")),
        ("dag_another_model_asks_airflow_nothing", another_model_asks_airflow_nothing),
    ]
