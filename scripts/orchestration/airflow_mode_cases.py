"""Cases of the DAG steps on the direct ECS launch library: every shipped DAG step launches its job through ``orchestration/airflow_steps.py``.

Isolation is justified because the cloud has to fail on cue (a refused record, a throttled call, a staged file that is missing or denied) and time has to
move by minutes. Every case calls ``orchestration.dag_runtime.run_step`` or runs a shipped DAG file, over the real preflight, the real ``Launcher`` and
the real launch operator guarantees. The Airflow SDK and the provider operator are stand-ins, because Airflow is not installed here: rerun the cases in
the Airflow image after a provider or Airflow upgrade. The failure modes, each with the case that covers it:

1. A DAG file or the DAG runtime reaches a broker client, or a step reaches anything but the launch library (``dags_hold_no_broker_client``).
2. The pool applies only where the deployment names it, and every task that launches a job takes it (``pool_only_when_configured``).
3. Each gate refuses before any record or ECS call: real mode, the previous job's success, the training parameters, the
   promotion approval, the staged bronze request, the closed serving request, the staged code digest (``gates_refuse_before_any_cloud_call`` and the request
   and digest cases). A staged input that is not ready yet is waited for within a bound. A ``LaunchUnavailable`` of the library is never repeated by the step
   (``unavailable_is_bounded``).
4. A chain step and the binding gate run without a signed record, and the gate binds the pipeline's code runs (``chain_runs_without_a_signed_record``).
   A run binds its code run once, an unreadable binding is not read as missing, and the drift run binds its training run (``code_run_is_bound_once``).
5. A control step launches nothing (``control_step_launches_nothing``). A job launches once, later steps of its DAG join it, a failure fails every step,
   and a retry launches nothing (``job_runs_once_and_steps_join``, ``failed_job_fails_every_step``).
6. The silver, gold, features base, promotion and serving DAGs are one task per job: preflight, job, evidence and gate, and a refused preflight or a failed
   job fails the gate with nothing launched again (``collapsed_job_dags_are_one_chain``). The five DAGs of the chain run end to end
   (``five_dags_run_end_to_end``), and every DAG triggered with only its required values runs with its form's defaults: no form defaults to a mode
   the direct path refuses
   (``dags_run_with_their_form_defaults``). The features base DAG's form requires the gold run its features job publishes from, and a run without it
   is refused before any launch (``base_dag_takes_its_gold_run``). Its launch names the feature set ``base`` from the DAG, and a DAG that names no
   feature set cannot launch the features job (``features_job_names_its_feature_set``).
7. The modules, the mount list and the host table agree, and a container without the launch module names it (``launch_modules_are_in_the_mount_list``,
   ``host_table_matches_the_job_table``, ``missing_launch_module_is_named``).
8. The launch services come from the named environment, with the session adapter (``services_come_from_named_environment``,
   ``services_build_the_session_adapter``).
9. The metadata job sends overrides only for the one container of its host definition (``metadata_uses_the_host_containers``). The rig's fake ECS holds
   the containers that Terraform plans for the nine host definitions (``infra/jobs/tests/host_definitions.json``, which a Terraform test keeps equal to the
   plan) and the case ``host_definitions_hold_the_init_step_and_the_layer_guards`` checks them against what the job table and the owner decisions expect.
10. Host launch capacity binding: a host job runs only the revision whose binding the preflight checked against the current host
   capacity. A latest active revision without a binding (registered before ``host_usable_memory_mib`` set the job memory) is refused
   (``unbound_revision_is_refused``), so is one bound to another capacity or sized to other memory (``revision_bound_to_another_capacity_is_refused``).
   The capacity is a required launch setting, since the services stack always renders it, and an empty or malformed one refuses every host job
   (``malformed_capacity_refuses``). Every refusal comes before any write, and the malformed capacity before any AWS call: no staged-input or record
   read and no ECS call masks it (``malformed_capacity_refuses``), and a drift job refused for its unbound
   revision writes no training code-run binding
   (``unbound_revision_is_refused``). A bound revision runs by its exact ARN,
   so a revision registered after the check never runs in its place (``bound_revision_runs_by_its_exact_arn``).
11. Host job cap setting (no SSM parameter): the services stack renders the cap into every Airflow
   container as ``HAI_LAUNCH_HOST_JOB_CAP_MIB`` from its one variable ``host_job_cap_mib``, and the preflight refuses a revision whose label gives a job
   more memory, or any launch while the cap is missing or malformed (``revision_above_the_host_job_cap_is_refused``). A revision at or below the cap
   runs (``revision_within_the_host_job_cap_runs``). The production wiring of ``airflow_steps.services()`` reads the cap from the environment alone, with
   no SSM call, and fails visibly on a missing or invalid value; a process with a lower cap refuses the revision and one with a higher cap runs it
   (``production_cap_comes_from_the_environment``). A constant reader in its place fails those checks (``a_constant_cap_reader_is_caught``), and the
   services stack renders the setting from its variable with no cap parameter left (``cap_setting_is_rendered_by_the_services_stack``).
12. Launch hold during services applies: the preflight refuses every host launch while the hold is set or its parameter is
   missing (``launch_during_the_hold_is_refused``); the fit probe rereads the hold before every RunTask, so a hold set after the preflight sends no
   RunTask (``a_hold_set_after_the_preflight_withholds_runtask``, ``a_hold_set_after_the_probe_withholds_runtask``), the fit probe never offers more
   memory than the cap (``the_fit_probe_never_offers_more_than_the_cap``) and a cleared hold lets a launch run (``a_cleared_hold_lets_the_launch_run``).
13. The six trainings run in two slots (m3 first even when its run arrives later, ``m3_runs_first_when_its_run_arrives_later``,
    ``the_wait_for_m3_follows_its_route`` and ``the_wait_for_m3_frees_its_slot_and_ends``; a launch left unresolved keeps its slot,
    ``an_unresolved_queue_training_keeps_the_queue_slot``): each training launches through its slot's launch task in its model's own family
    (``trainings_launch_in_their_own_families``), a failed launch fails the run (``a_failed_training_launch_fails_the_run``), only the launch tasks take the
    pool, each one at a time (``training_launches_take_the_pool``), the six take about 162 minutes with m3 alone (``six_trainings_run_in_two_slots``), one
    family's running task never blocks another's (``a_training_runs_beside_a_training_of_another_family``) and the graph rules hold the slots
    (``training_graph_rules_hold_the_slots``). Every reservation keeps the 80% margin (``every_reservation_keeps_the_80_percent_margin``) and passes the
    engine floor of its phases (``every_reservation_leaves_its_engines_room``).
"""

from __future__ import annotations

import ast
import hashlib
import importlib
import inspect
import itertools
import json
import os
import re
import runpy
import shutil
import sys
import tempfile
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from functools import partial
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast
from unittest import mock

import jinja2
from botocore.exceptions import ClientError, ReadTimeoutError

from orchestration import graph, training_contract
from orchestration.ecs_adapter import EcsAdapter, EcsSettings, FamilyNames, TaskUnavailable
from orchestration.ecs_launch import EcsFitProbe, Launcher, LaunchError, LaunchRefused, LaunchUnavailable, S3LaunchStore, launch_record_prefix
from orchestration.ecs_launch_operator import JobFailed
from orchestration.ecs_preflight import HeldCapProbe, InputNotReady, S3CodeRuns
from orchestration.interface import SubmissionRequest
from orchestration.training_contract import PIPELINE_DAG, compose_run_id, model_param_schema, record_key, research_run_id, run_id_parts
from orchestration.training_contract import PIPELINE_RUN as PIPELINE_RUN_NAME
from scripts.orchestration.airflow_api_fake import STATE_MODULES
from scripts.orchestration.ecs_adapter_cases import require
from scripts.orchestration.ecs_chain_cases import Dag, Operator
from scripts.orchestration.ecs_fake import CLUSTER, FakeEcs, FakeLogs, FakeS3, client_error
from scripts.orchestration.ecs_launch_cases import refuses
from scripts.orchestration.ecs_launch_fake import START_TIME, FakeClock, FakeLaunchBucket, RevisionEcs
from scripts.orchestration.ecs_launch_operator_cases import StandInLaunchOperator
from scripts.orchestration.ecs_run_fixtures import (
    BRONZE_RUN,
    DIGEST,
    DRIFT_RUN,
    GOLD_RUN,
    INVENTORY,
    PROMOTE_RUN,
    SERVE_RUN,
    SILVER_RUN,
    TRAIN_PARAMS,
    bronze_request,
    collections_of_table_map,
    table_pair,
)


def derived_run_id(parent_run: str, layer: str) -> str:
    """The run ID of ``layer`` in the pipeline run of ``parent_run``: the layer's name and the parent's hex and attempt."""
    parts = run_id_parts(parent_run)
    return compose_run_id(layer, parts.hex, parts.attempt)


PIPELINE_RUN = derived_run_id(BRONZE_RUN, PIPELINE_RUN_NAME)


CONTRACT_NAMES = {
    name: getattr(training_contract, name) for name in ("BASE_RUN", "SET_RUN", "DRIFT_RUN", "RESEARCH_RUN", "RUN_ID", "run_id_pattern", "model_run_pattern")
}


def static_value(node: ast.expr) -> Any:
    """The value of a DAG form's constant expression: a literal, or an f-string over the contract's run ID patterns and the DAG's own constants."""
    if isinstance(node, ast.JoinedStr):
        return "".join(str(static_value(part.value)) if isinstance(part, ast.FormattedValue) else str(cast(ast.Constant, part).value) for part in node.values)
    if isinstance(node, ast.Name):
        return {**CONTRACT_NAMES, "MODEL": "m1", "RETRY_FIRST_DAY": training_contract.RETRY_FIRST_DAY, "RETRY_LAST_DAY": training_contract.RETRY_LAST_DAY}[
            node.id
        ]
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in CONTRACT_NAMES:
        return CONTRACT_NAMES[node.func.id](
            *(static_value(item) for item in node.args), **{item.arg: static_value(item.value) for item in node.keywords if item.arg}
        )
    return ast.literal_eval(node)


ROOT = Path(__file__).resolve().parents[2]
TRAIN_LAUNCH = {key: TRAIN_PARAMS[key] for key in ("features_run", "population", "hai_types", "trigger", "mlflow")}
BUCKET = "example-private-bucket"
PREFIX = launch_record_prefix()
NAMES = FamilyNames.deployment("example", "dev")
SCRATCH_FREE = 400 * 2**30
FEATURES_RUN = "features_feed5eed"
SET_FEATURES_RUN = "features_ols_feed5eed"
OTHER_RUN = "silver_0f0f0f0f"
OTHER_BASE = "features_0f0f0f0f"
OTHER_SET_RUN = "features_elastic_net_0f0f0f0f"
RUN_KEY = "lakehouse/run_stage/{run}/inputs/{name}"
LAUNCH_MOUNT = re.compile(r'=\s*"orchestration/([A-Za-z0-9_]+\.py)"')
DAG_ID = re.compile(r'dag_id="([a-z0-9_]+)"')
MOUNT = re.compile(r'containerPath\s*=\s*"/opt/hai/orchestration/([A-Za-z0-9_]+\.py)"')
HOST_DEFINITIONS = ROOT / "infra/jobs/tests/host_definitions.json"
# The publisher host definition as infra/jobs/publisher.tf plans it (publisher_host): its containers, the label of its init container and its task memory.
# A Terraform test (tests/publisher.tftest.hcl) keeps this file equal to that plan.
PUBLISHER_HOST_DEFINITION = ROOT / "infra/jobs/tests/publisher_host_definition.json"
PUBLISHER_RUN = "ingestion_ab12cd34"
PUBLISHER_TEST_ROOT = "ingestion_test/ingestion_0a1b2c3d/"
PUBLISHER_PARAMS = {"run_id": PUBLISHER_RUN, "mode": "real", "run_kind": "bootstrap", "capture_root": "raw/"}
LAYER_JOBS = frozenset({"silver", "gold", "features"})
POLARIS = "http://10.0.0.5:8181/api/catalog"
MLFLOW = "http://10.0.0.5:5100"
# TEST FIXTURE ONLY, not measured values: the usable-memory inputs the services stack renders (HAI_LAUNCH_HOST_CAPACITY), the binding label of a host
# revision sized from them (the services output host_capacity_binding) and the job memory it gives.
JOB_MEMORY = 23552
CAPACITY = "usable_memory_mib=30720 system_reserve_mib=2048"
BINDING = f"job_memory_mib={JOB_MEMORY} {CAPACITY} service_reservations_mib=5120"
NOMINAL_BINDING = "job_memory_mib=25600 usable_memory_mib=32768 system_reserve_mib=2048 service_reservations_mib=5120"
TRIGGER_MODULE = "airflow.providers.standard.operators.trigger_dagrun"
PYTHON_OPERATORS = "airflow.providers.standard.operators.python"
PYTHON_SENSORS = "airflow.providers.standard.sensors.python"


class StageBucket(FakeS3):
    """The staged inputs of a run: reads that can be denied and write-once puts, as the launch role would see them."""

    def __init__(self, log: list[str] | None = None) -> None:
        super().__init__()
        self.denied: set[str] = set()
        self.puts: list[str] = []
        self.log = [] if log is None else log

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        self.log.append(f"s3:GetObject {arguments['Key']}")
        if arguments["Key"] in self.denied:
            raise client_error("AccessDenied", "GetObject")
        return super().get_object(**arguments)

    def put_object(self, **arguments: Any) -> dict[str, Any]:
        self.log.append(f"s3:PutObject {arguments['Key']}")
        self.puts.append(arguments["Key"])
        if arguments.get("IfNoneMatch") != "*":
            raise client_error("AccessDenied", "PutObject", "an unconditional write is not allowed")
        if arguments["Key"] in self.objects:
            raise client_error("PreconditionFailed", "PutObject")
        body = arguments["Body"]
        self.objects[arguments["Key"]] = body if isinstance(body, bytes) else str(body).encode()
        return {}

    def stage(self, run: str, name: str, body: object) -> None:
        self.objects[RUN_KEY.format(run=run, name=name)] = body if isinstance(body, bytes) else json.dumps(body).encode()


def host_planned_containers() -> dict[str, dict[str, Any]]:
    """The containers of each host family as Terraform plans them: ``containers`` in order and ``start_with_scratch_wipe``, the containers whose first command
    starts with the scratch wipe (``infra/jobs/tests/host_definitions.json``, written by ``host_definitions_fixture`` from the plan)."""
    return {**json.loads(HOST_DEFINITIONS.read_text()), **json.loads(PUBLISHER_HOST_DEFINITION.read_text())}


def planned_binding(family: str) -> tuple[int, str | None]:
    """The task memory and the capacity label of the init container of a host revision as the rig registers it: the pinned plan where it names them (the
    publisher's), the shared job memory and binding for the other families."""
    name = str(NAMES.job_of(family))
    planned = host_planned_containers()[name]
    need = json.loads((ROOT / "config/orchestration/host_jobs.json").read_text())["jobs"][name]
    if need.get("reserve"):  # a model set: its row's memory, and the binding with that job memory (infra/jobs/host_sets.tf reads the same row)
        return need["memory_mib"], BINDING.replace(f"job_memory_mib={JOB_MEMORY}", f"job_memory_mib={need['memory_mib']}")
    return planned.get("memory_mib", JOB_MEMORY), planned.get("init_labels", {"hai.host_capacity": BINDING}).get("hai.host_capacity")


def host_definitions() -> dict[str, frozenset[str]]:
    """The containers of each host task definition the rig's fake ECS knows, by the family name ECS sees."""
    return {NAMES.of(family): frozenset(planned["containers"]) for family, planned in host_planned_containers().items()}


class Rig:
    """The stand-in cloud, the staged inputs and the launch services of one case. With ``archive``, every staged run holds that code archive and its digest,
    and the preflight reads its run manifest with the production reader."""

    def __init__(self, capacity: str = CAPACITY, host_cap: str | None = str(JOB_MEMORY), archive: bytes | None = None) -> None:
        preflight, steps = importlib.import_module("orchestration.ecs_preflight"), importlib.import_module("orchestration.airflow_steps")
        self.host_cap, self.archive = host_cap, archive
        self.built: Any = None  # the production launch services, when held_rig builds them
        self.cap_reads = 0  # how often the preflight asked for the host job cap
        self.cloud: list[str] = []  # the staged-input S3 reads and writes, in order
        self.ecs, self.logs, self.stage = RevisionEcs(), FakeLogs(), StageBucket(self.cloud)
        self.records = FakeLaunchBucket(BUCKET, f"{PREFIX}/")
        self.time = FakeClock()
        self.ecs.clock = lambda: self.time.now
        table, host = preflight.load_tables(ROOT)
        self.ecs.definitions = host_definitions()
        self.bound = {family: self.ecs.register(family, *planned_binding(family)) for family in self.ecs.definitions}
        settings = EcsSettings(
            cluster=CLUSTER,
            names=NAMES,
            project_tag="example",
            log_group="example_jobs_dev",
            families=frozenset(table["jobs"]),
            host_capacity_provider="stand-in_host",
        )
        self.adapter = EcsAdapter(self.ecs, self.logs, settings)
        store = S3LaunchStore(self.records, BUCKET, PREFIX)
        self.launcher = Launcher(self.adapter, store, EcsFitProbe(self.ecs, CLUSTER, lambda: SCRATCH_FREE), self.time.clock())
        self.preflight = preflight.Preflight(
            table=table,
            host=host,
            settings=preflight.PreflightSettings(polaris_uri=POLARIS, mlflow_uri=MLFLOW),
            code_digest=preflight.s3_digest_reader(self.stage, BUCKET),
            store=store,
            code_runs=preflight.S3CodeRuns(self.stage, BUCKET),
            clock=lambda: self.time.now,
            bronze_request=preflight.bronze_request_reader(self.stage, BUCKET, collections_of_table_map()),
            host_capacity=capacity,
            task_definition=self.adapter.task_definition,
            host_job_cap=self.read_host_cap,
            read_record=steps.object_reader(self.stage, BUCKET),
            code_manifest=self.read_manifest if archive is None else preflight.s3_manifest_reader(self.stage, BUCKET),
        )
        self.preflight.host_launch_hold = lambda: "clear"  # no services apply is running; held_rig puts the production hold reader here
        self.services = steps.LaunchServices(
            preflight=self.preflight,
            launcher=self.launcher,
            operator_class=StandInLaunchOperator,
            cluster=CLUSTER,
            definition=lambda job: self.adapter.definition(job),
            clock=self.time.clock(),
            report=steps.layer_report.ReportAccess(
                s3=None,
                bucket=BUCKET,
                ecs=None,
                autoscaling=None,
                cluster=CLUSTER,
                names=FamilyNames("", ""),
                host_group="stand_in_host",
                directory=Path("stand_in_reports"),
            ),
            read_object=steps.object_reader(self.stage, BUCKET),
        )
        self.reports: list[str] = []
        self.airflow_runs: dict[tuple[str, str], dict[str, Any]] = {}  # the DAG runs Airflow holds from before the case's worlds, with their settings
        self.manifest_reads: list[tuple[str, str]] = []
        self.stage_runs(
            BRONZE_RUN, SILVER_RUN, GOLD_RUN, FEATURES_RUN, SET_FEATURES_RUN, PROMOTE_RUN, DRIFT_RUN, SERVE_RUN, PUBLISHER_RUN, str(TRAIN_PARAMS["run_id"])
        )

    def read_manifest(self, code_run: str, digest: str) -> str:
        """The stand-in of the preflight's manifest reader for a rig with no archive, which binds a digest that no archive has. ``manifest_rig`` puts the
        production reader in its place and stages the silver archive only, so a read of another run's archive fails."""
        self.manifest_reads.append((code_run, digest))
        return "0" * 64

    def read_host_cap(self) -> str | None:
        """The stand-in of the host job cap reader: the value the services stack renders into the environment."""
        self.cap_reads += 1
        return self.host_cap

    def aws_calls(self) -> list[str]:
        """Every AWS call of the case so far: the staged-input S3 reads and writes, the launch-record S3 calls, ECS and CloudWatch Logs."""
        return [
            *self.cloud,
            *(f"s3:{name} {arguments.get('Key', '')}" for name, arguments in self.records.calls),
            *(f"ecs:{name}" for name, _ in self.ecs.calls),
            *("logs:GetLogEvents" for _ in self.logs.calls),
        ]

    def stage_runs(self, *runs: str) -> None:
        digest = DIGEST if self.archive is None else hashlib.sha256(self.archive).hexdigest()
        for run in runs:
            self.stage.objects[RUN_KEY.format(run=run, name="code.sha256")] = digest.encode() + b"\n"
            if self.archive is not None:
                self.stage.objects[RUN_KEY.format(run=run, name="code.tar.gz")] = self.archive

    def tasks_started(self) -> int:
        return self.ecs.count("run_task")

    def environment(self, index: int = 0) -> dict[str, dict[str, str]]:
        sent = [arguments for name, arguments in self.ecs.calls if name == "run_task"][index]
        return {item["name"]: {pair["name"]: pair["value"] for pair in item["environment"]} for item in sent["overrides"]["containerOverrides"]}

    def end(self, run: str, job: str) -> dict[str, Any] | None:
        claim = self.launcher.store.run_record(run, job, "claim")
        if claim is None:
            return None
        found = {record["event"]: record for record in self.launcher.store.records(run, job, [claim["attempt"]])}
        return found.get("end")


def json_type_matches(value: Any, declared: str | list[str]) -> bool:
    """Whether ``value`` has the JSON Schema type the form declares (as Airflow's form validation does): a bool is never a number."""
    kinds = {
        "string": lambda item: isinstance(item, str),
        "integer": lambda item: isinstance(item, int) and not isinstance(item, bool),
        "number": lambda item: isinstance(item, int | float) and not isinstance(item, bool),
        "boolean": lambda item: isinstance(item, bool),
        "array": lambda item: isinstance(item, list),
        "object": lambda item: isinstance(item, dict),
        "null": lambda item: item is None,
    }
    return any(kinds[kind](value) for kind in ([declared] if isinstance(declared, str) else declared))


class Skipped(Exception):
    """The stand-in of Airflow's ``AirflowSkipException``: the task ends skipped, not failed."""


class FailedForGood(Exception):
    """The stand-in of ``AirflowFailException``: the task ends failed and does not run again, whatever retries it has left."""


class SensorTimeout(Exception):
    """The stand-in of ``AirflowSensorTimeout``: the sensor's timeout ended before its callable answered true."""


class FormRefused(Exception):
    """Airflow refused the trigger at the DAG's form: no DAG run and no task."""


class World:
    """The DAG runtime with the SDK stand-in, the rig's Variable and launch services, and the current task's context."""

    def __init__(self, rig: Rig, runtime: ModuleType, dag_id: str, params: dict[str, Any]) -> None:
        self.rig, self.runtime, self.dag_id, self.params = rig, runtime, dag_id, params
        # The tasks that the DAG ships. The live drift DAG is outside the graph inventory but builds the one-job chain. No other DAG outside it has any.
        self.tasks = (
            set(graph.reference_graph(dag_id)) if dag_id in graph.GRAPH_DAGS else set(graph.COLLAPSED_UPSTREAM) if dag_id == "drift_live_check_dag" else set()
        )
        self.context: dict[str, Any] = {}
        self.states: dict[str, str] = {}
        self.results: dict[str, Any] = {}
        self.attempts: dict[str, int] = {}  # the last attempt of each task that ran
        self.built: list[Operator] = []
        self.dag_settings: dict[str, Any] = {}
        self.strict_enum = False  # a case that tests a form's enum turns this on; the other cases keep the stand-in's lenient form
        self.dag_runs: list[tuple[str, str, dict[str, str]]] = []  # the DAG runs that a task asked the Airflow API to create
        self.dag_run_exists = False  # the API answers that the run exists already (409)
        self.dag_run_error: Exception | None = None  # the API call raises this
        self.pushed: dict[tuple[str, str], Any] = {}  # what a task left under a key of its own, by task ID and key
        self.paused: set[str] = set()  # the DAGs that Airflow holds paused
        self.existing_conf: Any = "same"  # the settings the existing run was started with ("same" as the request that found it, or a dict, or None)

    def dag_is_paused(self, dag_id: str) -> bool:
        """The stand-in of ``dag_runtime.dag_is_paused``."""
        return dag_id in self.paused

    def dag_run(self, dag_id: str, dag_run_id: str) -> dict[str, Any] | None:
        """The stand-in of ``dag_runtime.dag_run``: the run that a request found existing, with the settings it was started with, or else a run the rig holds
        from before (``Rig.airflow_runs``)."""
        asked = [conf for dag, run, conf in self.dag_runs if (dag, run) == (dag_id, dag_run_id)]
        if not asked:
            held = self.rig.airflow_runs.get((dag_id, dag_run_id))
            return None if held is None else {"dag_id": dag_id, "dag_run_id": dag_run_id, "state": "success", "conf": held}
        return {"dag_id": dag_id, "dag_run_id": dag_run_id, "state": "success", "conf": asked[-1] if self.existing_conf == "same" else self.existing_conf}

    def create_dag_run(self, dag_id: str, dag_run_id: str, conf: dict[str, str]) -> bool:
        """The stand-in of ``dag_runtime.create_dag_run``: it records the request and answers as configured."""
        if self.dag_run_error is not None:
            raise self.dag_run_error
        self.dag_runs.append((dag_id, dag_run_id, conf))
        return not self.dag_run_exists

    def enter(self, task_id: str, attempt: int = 1) -> None:
        def get_task_states(dag_id: str, task_ids: list[str], run_ids: list[str]) -> dict[str, dict[str, str]]:
            return {run_ids[0]: {name: self.states[name] for name in task_ids if name in self.states}}

        def xcom_pull(task_ids: str) -> Any:
            return self.results.get(task_ids)

        def xcom_push(key: str, value: Any) -> None:
            self.pushed[(task_id, key)] = value

        instance = SimpleNamespace(
            try_number=attempt,
            dag_id=self.dag_id,
            task_id=task_id,
            run_id="manual__test",
            map_index=-1,
            get_task_states=get_task_states,
            xcom_pull=xcom_pull,
            xcom_push=xcom_push,
        )
        self.context = {"params": self.params, "ti": instance}

    def step(self, template: str, attempt: int = 1) -> str:
        """Run the work step of ``template``. A template that is no task of the DAG is the launch of its one-job chain, which runs in the task ``job``."""
        self.enter("job" if "job" in self.tasks and template not in self.tasks else template, attempt)
        return str(self.runtime.run_step(template))

    def build_dag(self, dag_file: str) -> list[dict[str, Any]]:
        """Run a shipped DAG file over the stand-ins without running its tasks: ``built`` then holds its task nodes. Returns the trigger forms of the file."""
        built = self.built
        built.clear()

        def task(**settings: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
            def decorate(function: Callable[..., Any]) -> Callable[..., Any]:
                def call() -> SimpleNamespace:
                    node = Operator(**settings)
                    node.function = function
                    built.append(node)
                    return SimpleNamespace(operator=node)

                return call

            return decorate

        forms: list[dict[str, Any]] = []
        dag_settings = self.dag_settings
        dag_settings.clear()

        class FormDag(Dag):
            def __init__(self, **settings: Any) -> None:
                super().__init__(**settings)
                forms.append(settings.get("params", {}))
                dag_settings.clear()
                dag_settings.update(settings)

        class Trigger:
            """The stand-in of ``TriggerDagRunOperator``: called, or partial with the requests mapped over a task's output (``expand_kwargs``)."""

            def __call__(self, **settings: Any) -> Operator:
                node = Operator(**settings)
                built.append(node)
                return node

            def partial(self, **settings: Any) -> SimpleNamespace:
                def expand_kwargs(source: Any) -> Operator:
                    node = self(**settings)
                    source.operator >> node
                    return node

                return SimpleNamespace(expand_kwargs=expand_kwargs)

        trigger = Trigger()

        def branch(**settings: Any) -> Operator:
            """The stand-in of ``BranchPythonOperator``: its callable names the downstream tasks that go on; the others are skipped."""
            node = Operator(**settings)
            node.function = settings["python_callable"]
            node.settings["branches"] = True
            built.append(node)
            return node

        def sensor(**settings: Any) -> Operator:
            """The stand-in of ``PythonSensor``: it pokes its callable, with the runtime's clock and wait, until it answers true or its timeout ends."""
            node = Operator(**settings)

            def poke() -> None:
                deadline = self.runtime.CLOCK() + settings["timeout"]
                while not settings["python_callable"]():
                    if self.runtime.CLOCK() >= deadline:
                        raise SensorTimeout(f"{node.task_id} timed out after {settings['timeout']} seconds")
                    self.runtime.SLEEP(settings["poke_interval"])

            node.function = poke
            built.append(node)
            return node

        with (
            mock.patch.object(sys.modules["airflow.sdk"], "task", task),
            mock.patch.object(sys.modules["airflow.sdk"], "DAG", FormDag),
            mock.patch.object(sys.modules["airflow.sdk"], "get_current_context", lambda: self.context),
            mock.patch.object(self.runtime, "task", task),
            mock.patch.object(sys.modules[TRIGGER_MODULE], "TriggerDagRunOperator", trigger),
            mock.patch.object(sys.modules[PYTHON_OPERATORS], "BranchPythonOperator", branch, create=True),
            mock.patch.object(sys.modules[PYTHON_SENSORS], "PythonSensor", sensor, create=True),
        ):
            runpy.run_path(str(ROOT / "dags" / dag_file))
        return forms

    def run_dag(self, dag_file: str) -> dict[str, str]:
        """Run the tasks of a shipped DAG file in order, as the scheduler would: a task runs when its upstream tasks passed, or always for ``all_done``.
        A task that raised runs again, as its next attempt, while it has retries left, unless it failed for good."""
        built = self.built
        forms = self.build_dag(dag_file)
        for form in forms:  # Airflow fills a parameter the trigger leaves out with the form's default, and refuses the trigger before any task runs
            for name, (arguments, settings) in form.items():  # when a required parameter is missing or a value breaks its pattern.
                if arguments and name not in self.params:
                    self.params[name] = arguments[0]
                if name not in self.params:
                    raise FormRefused(f"{name} is required")
                value, declared = self.params[name], settings.get("type")
                if declared is not None and not json_type_matches(value, declared):
                    raise FormRefused(f"{name}={value!r} is not of the declared type {declared}")
                if self.strict_enum and "enum" in settings and value not in settings["enum"]:  # an enum limits the value to the listed ones, as Airflow does
                    raise FormRefused(f"{name}={value!r} is not one of {settings['enum']}")
                pattern = settings.get("pattern")
                if pattern and re.search(pattern, value) is None:  # the form's patterns apply to strings, which the type check above guarantees
                    raise FormRefused(f"{name}={value!r} does not match {pattern}")
        left_out: set[str] = set()  # the tasks that a branch did not choose
        for node in built:
            before_states = [self.states.get(before.task_id) for before in node.upstream]
            rule = node.settings.get("trigger_rule")
            if node.task_id in left_out:
                self.states[node.task_id] = "skipped"
                continue
            joins = rule == "none_failed_min_one_success" and "success" in before_states and set(before_states) <= {"success", "skipped"}
            if not joins and not all(state == "success" for state in before_states) and rule != "all_done":
                # A skipped upstream task skips an all_success task and a failed one fails it, as Airflow does.
                self.states[node.task_id] = "skipped" if all(state in ("success", "skipped") for state in before_states) else "upstream_failed"
                continue
            tries = int(node.settings.get("retries", 0)) + 1
            for attempt in range(1, tries + 1):
                self.enter(node.task_id, attempt)
                self.attempts[node.task_id] = attempt
                try:
                    self.results[node.task_id] = node.function() if node.function else None
                    self.states[node.task_id] = "success"
                    if node.settings.get("branches"):
                        chosen = self.results[node.task_id]
                        names = {chosen} if isinstance(chosen, str) else set(chosen)
                        below = {other.task_id for other in built if node in other.upstream}
                        require(names <= below, f"{node.task_id} chose {sorted(names - below)}, which do not follow it")
                        left_out |= below - names
                    break
                except Skipped as error:
                    self.results[node.task_id] = f"{type(error).__name__}: {error}"
                    self.states[node.task_id] = "skipped"
                    break
                except Exception as error:
                    self.results[node.task_id] = f"{type(error).__name__}: {error}"
                    self.states[node.task_id] = "failed"
                    if isinstance(error, FailedForGood):
                        break
        return dict(self.states)


class StockCronTimetable:
    """Stand-in of Airflow's ``CronTriggerTimetable``: the cron and the time zone it was given, and the name its scheduler gives a run (``<type>__<time>``)."""

    def __init__(self, cron: str, *, timezone: str, **_: Any) -> None:
        self.cron, self.timezone = cron, timezone

    def generate_run_id(self, *, run_type: Any, run_after: Any, data_interval: Any, **_: Any) -> str:
        return f"{getattr(run_type, 'value', run_type)}__{run_after.isoformat()}"


@contextmanager
def world(rig: Rig, dag_id: str, params: dict[str, Any]) -> Iterator[World]:
    """``run_step`` of the shipped DAG runtime over the SDK stand-in, with the rig's launch services."""
    sdk = ModuleType("airflow.sdk")
    for name, value in (
        ("Asset", str),
        ("TriggerRule", SimpleNamespace(ALL_SUCCESS="all_success", ALL_DONE="all_done", NONE_FAILED_MIN_ONE_SUCCESS="none_failed_min_one_success")),
        ("DAG", Dag),
        ("Param", lambda *a, **k: (a, k)),
        ("task", lambda **_: lambda f: f),
        ("get_current_context", dict),
    ):
        setattr(sdk, name, value)
    previous = sys.modules.pop("orchestration.dag_runtime", None)
    modules: dict[str, Any] = {
        name: ModuleType(name) for name in ("airflow", "airflow.providers", "airflow.providers.standard", "airflow.providers.standard.operators")
    }
    modules |= {"airflow.sdk": sdk, **STATE_MODULES}
    modules["airflow.timetables"] = ModuleType("airflow.timetables")
    modules["airflow.timetables.trigger"] = SimpleNamespace(CronTriggerTimetable=StockCronTimetable)
    modules["airflow.sdk.exceptions"] = ModuleType("airflow.sdk.exceptions")
    modules["airflow.sdk.exceptions"].__dict__.update(AirflowSkipException=Skipped, AirflowFailException=FailedForGood)
    modules[TRIGGER_MODULE] = SimpleNamespace(TriggerDagRunOperator=lambda **settings: Operator(**settings))
    modules[PYTHON_OPERATORS] = SimpleNamespace(BranchPythonOperator=lambda **settings: Operator(**settings))
    modules[PYTHON_SENSORS] = SimpleNamespace(PythonSensor=lambda **settings: Operator(**settings))
    try:
        with mock.patch.dict(sys.modules, modules):
            runtime = importlib.import_module("orchestration.dag_runtime")
            steps = importlib.import_module("orchestration.airflow_steps")
            current = World(rig, runtime, dag_id, params)

            def accepted_report(access: Any, layer: str, run: str) -> dict[str, Any]:
                rig.reports.append(f"report {layer} {run}")
                return {"report": "stand_in", "passed": True}

            with (
                mock.patch.object(runtime, "get_current_context", lambda: current.context),
                mock.patch.object(runtime, "create_dag_run", current.create_dag_run),
                mock.patch.object(runtime, "dag_is_paused", current.dag_is_paused, create=True),
                mock.patch.object(runtime, "dag_run", current.dag_run, create=True),
                mock.patch.object(steps, "services", lambda: rig.services),
                mock.patch.object(steps.layer_report, "save_before_listing", lambda access, layer, run: rig.reports.append(f"listing {layer} {run}")),
                mock.patch.object(steps.layer_report, "save_closing_evidence", lambda access, layer, run, **_: rig.reports.append(f"closing {layer} {run}")),
                mock.patch.object(steps.layer_report, "accept", accepted_report),
            ):
                yield current
    finally:
        sys.modules.pop("orchestration.dag_runtime", None)
        if previous is not None:
            sys.modules["orchestration.dag_runtime"] = previous


SILVER = {"run_id": SILVER_RUN, "mode": "real"}
GOLD = {"run_id": GOLD_RUN, "mode": "real", "silver_snapshot_run": SILVER_RUN}


def silver_passed(rig: Rig) -> None:
    with world(rig, "silver_transform_dag", SILVER) as current:
        require(current.step("pin_bronze") == "succeeded", "the silver job did not pass")


def pool_only_when_configured() -> None:
    rig = Rig()
    with world(rig, "silver_transform_dag", SILVER) as current:
        runtime = current.runtime
        with mock.patch.dict("os.environ", {}, clear=True):
            require(runtime.launch_pool() == "default_pool", "an unconfigured deployment got a pool that may not exist")
        with mock.patch.dict("os.environ", {"HAI_LAUNCH_POOL": "host_jobs"}, clear=True):
            require(runtime.launch_pool() == "host_jobs", "the configured pool was not used")
        for bad in ("", "host jobs", "x" * 300):
            with mock.patch.dict("os.environ", {"HAI_LAUNCH_POOL": bad}, clear=True):
                refuses(ValueError, runtime.launch_pool)
        built: list[Operator] = []

        def task(**settings: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
            def decorate(function: Callable[..., Any]) -> Callable[..., Any]:
                def call() -> SimpleNamespace:
                    node = Operator(**settings)
                    built.append(node)
                    return SimpleNamespace(operator=node)

                return call

            return decorate

        for dag_file in COLLAPSED_FILES:
            built.clear()
            with (
                mock.patch.dict("os.environ", {"HAI_LAUNCH_POOL": "host_jobs"}, clear=True),
                mock.patch.object(sys.modules["airflow.sdk"], "task", task),
                mock.patch.object(runtime, "task", task),
            ):
                runpy.run_path(str(ROOT / "dags" / dag_file))
            pools = {node.task_id: node.settings.get("pool") for node in built}
            deploys = {"stable_deploy": "host_jobs"} if dag_file == "model_promotion_dag.py" else {}
            wanted = {"preflight": None, "job": "host_jobs", "evidence": None, "gate": None, **deploys}
            require(pools == wanted, f"{dag_file}: only the tasks that launch a job take the pool: {pools}")
        trigger = ModuleType("airflow.providers.standard.operators.trigger_dagrun")
        trigger.__dict__["TriggerDagRunOperator"] = SimpleNamespace(partial=lambda **_: SimpleNamespace(expand_kwargs=lambda *_: None))
        providers = {name: ModuleType(name) for name in ("airflow.providers", "airflow.providers.standard", "airflow.providers.standard.operators")}
        for dag_file, launch_task in (("drift_monitoring_dag.py", "drift_run"), ("metadata_ingest_dag.py", "metadata_run")):
            built.clear()
            with (
                mock.patch.dict("os.environ", {"HAI_LAUNCH_POOL": "host_jobs"}, clear=True),
                mock.patch.dict(sys.modules, {**providers, trigger.__name__: trigger}),
                mock.patch.object(sys.modules["airflow.sdk"], "task", task),
                mock.patch.object(runtime, "task", task),
            ):
                runpy.run_path(str(ROOT / "dags" / dag_file))
            pools = {node.task_id: node.settings.get("pool") for node in built}
            require(pools.get(launch_task) == "host_jobs", f"{launch_task} of {dag_file} launches a job outside the pool: {pools}")
            built.clear()
            with (
                mock.patch.dict("os.environ", POOL_ENVIRONMENT, clear=True),
                mock.patch.dict(sys.modules, {**providers, trigger.__name__: trigger}),
                mock.patch.object(sys.modules["airflow.sdk"], "task", task),
                mock.patch.object(runtime, "task", task),
            ):
                runpy.run_path(str(ROOT / "dags" / dag_file))
            slots = {node.task_id: node.settings.get("pool_slots") for node in built}
            want = {"drift_run": 32, "metadata_run": 16}[launch_task]  # drift 2,048 units, metadata 1,024 units: slots of 64
            require(slots.get(launch_task) == want, f"{launch_task} of {dag_file} takes the slots {slots}, expected {want}")
    text = (ROOT / "infra/services/airflow.tf").read_text()
    require(
        re.search(r"airflow pools set \$\{local\.airflow_launch_pool\} \$\{local\.airflow_pool_slots\} ", text) is not None
        and re.search(r"HAI_LAUNCH_POOL\s*=\s*local\.airflow_launch_pool", text) is not None,
        "the deployment neither creates the pool with its computed slots nor names it to the tasks",
    )


def gates_refuse_before_any_cloud_call() -> None:
    rig = Rig()
    with world(rig, "silver_transform_dag", {**SILVER, "mode": "publish_fixture"}) as current:
        error = refuses(LaunchRefused, lambda: current.step("pin_bronze"))
        require("real mode" in str(error) and not rig.ecs.calls, f"a job step outside real mode was not refused: {error}")
    rig = Rig()
    with world(rig, "silver_transform_dag", SILVER) as current:
        error = refuses(LaunchRefused, lambda: current.step("ghost_step"))
        require("no ECS job" in str(error) and not rig.ecs.calls, f"an unknown step was not refused: {error}")


def chain_runs_without_a_signed_record() -> None:
    """Signing the first publishes is the owner's manual step (owner decision, Nov 10 2026), not a code gate: the direct path reads no signed record and
    takes no setting for one, a chain step and the binding gate run without it, and the gate still binds the pipeline's code runs."""
    preflight, steps = importlib.import_module("orchestration.ecs_preflight"), importlib.import_module("orchestration.airflow_steps")
    require("signed" not in inspect.signature(preflight.Preflight).parameters, "the preflight still takes a signed record reader")
    require(not hasattr(preflight.Preflight, "require_signed"), "the preflight still has the signed gate")
    require(not any("SIGNED" in name for name in steps.SETTINGS), f"the launch settings still name a signed record: {steps.SETTINGS}")
    require("ssm_signed_reader" not in (ROOT / "orchestration/airflow_steps.py").read_text(), "the launch services still build a signed record reader")
    rig = Rig()
    with world(rig, "silver_transform_dag", SILVER) as current:
        require(current.step("pin_bronze") == "succeeded", "a chain step did not run without a signed record")
    require(rig.tasks_started() == 1, "the chain step did not launch its job")
    rig = Rig()
    silver = derived_run_id(BRONZE_RUN, "silver")
    with world(rig, PIPELINE_DAG, {"run_id": PIPELINE_RUN, "mode": "real"}) as current:
        require(current.step("bind_code") == "succeeded", "the binding gate did not run without a signed record")
    require(rig.preflight.code_runs.stored(silver) == BRONZE_RUN, "the binding gate did not bind the silver run to the bronze run's code")
    require(not rig.ecs.calls, "the binding gate launched a task")


def after_needs_the_previous_job_to_pass() -> None:
    rig = Rig()
    with world(rig, "gold_transform_dag", GOLD) as current:
        error = refuses(LaunchRefused, lambda: current.step("pin_silver"))
        require("silver" in str(error) and not rig.ecs.calls, f"gold ran before silver: {error}")
    failing = Rig()
    failing.ecs.plan = {"validate": 1}
    with world(failing, "silver_transform_dag", SILVER) as current:
        refuses(JobFailed, lambda: current.step("pin_bronze"))
    with world(failing, "gold_transform_dag", GOLD) as current:
        refuses(LaunchRefused, lambda: current.step("pin_silver"))
    require(failing.tasks_started() == 1, "gold launched after a failed silver")
    latest = Rig()
    silver_passed(latest)
    with world(latest, "gold_transform_dag", {**GOLD, "silver_snapshot_run": "latest"}) as current:
        error = refuses(LaunchRefused, lambda: current.step("pin_silver"))
        require("silver run it publishes from" in str(error), f"a gold run with no input run was not refused: {error}")
    passed = Rig()
    silver_passed(passed)
    with world(passed, "gold_transform_dag", GOLD) as current:
        require(current.step("pin_silver") == "succeeded", "gold did not run after a passed silver")
        require(passed.environment(1)["pin"]["INPUT_RUN_ID"] == SILVER_RUN, "the gold pin container lacks the input run")
        lineage = {name: values["LINEAGE_INVOCATION"] for name, values in passed.environment(1).items() if "LINEAGE_INVOCATION" in values}
        require(
            set(lineage) == {"pin", "upload"} and lineage["pin"] == lineage["upload"],
            f"only the gold pin and upload containers get the lineage identity: {sorted(lineage)}",
        )
        wanted = {
            "template": "pin_silver",
            "dag_id": "gold_transform_dag",
            "task_id": "job",
            "dag_run_id": "manual__test",
            "attempt": 1,
            "input_run": SILVER_RUN,
        }
        found = json.loads(lineage["pin"])
        deadline = found.pop("deadline_epoch")
        require(found == wanted, f"the lineage identity is {lineage['pin']}")
        # the absolute launch deadline: the request's build time plus the job's 6 hours, never later than the launcher's (task start plus 6 hours)
        require(
            int(passed.time.now) - 60 <= deadline - 21600 <= int(passed.time.now),
            f"the lineage deadline {deadline} is not the launch time plus the job's deadline",
        )
        current.step("gold_build")
        require(passed.tasks_started() == 2, "a later gold step launched again")


def training_parameters_are_checked() -> None:
    rig = Rig()
    bad = {**TRAIN_PARAMS, "hai_types": ["HAI_9"]}
    with world(rig, "training_dag", bad) as current:
        refuses(Exception, lambda: current.step("guard"))
    require(not rig.ecs.calls, "bad training parameters reached the cloud")
    with world(rig, "training_dag", TRAIN_PARAMS) as current:
        require(current.step("guard") == "succeeded", "the training job did not pass")
    values = rig.environment()
    require(json.loads(values["prepare"]["TRAINING_PARAMETERS"])["mlflow"] == "aws", "the training lane is not the AWS one")


def aws_mlflow_lane_reaches_the_jobs() -> None:
    """Every DAG step runs on AWS through the launch library, so the training and promotion DAGs accept mlflow=aws (review, Nov 7 2026)."""
    rig = Rig()
    with world(rig, "training_dag", {**TRAIN_PARAMS, "mlflow": "aws"}) as current:
        require(current.step("guard") == "succeeded", "a training run with mlflow=aws did not launch")
    require(json.loads(rig.environment()["prepare"]["TRAINING_PARAMETERS"])["mlflow"] == "aws", "the training lane is not the AWS one")
    params = {"run_id": PROMOTE_RUN, "mode": "promote", "hai_type": "HAI_1", "model_version": "3", "mlflow": "aws"}
    with world(rig, "model_promotion_dag", params) as current:
        require(current.step("promote") == "succeeded", "a promotion with mlflow=aws did not launch")
    with world(rig, "training_dag", {**TRAIN_PARAMS, "mlflow": "other"}) as current:
        refuses(Exception, lambda: current.step("guard"))


def local_mlflow_is_refused_visibly() -> None:
    """Every DAG step launches its job on AWS, where the MLflow lane is aws. A run that names mlflow=local is refused by name before anything is read or
    launched, instead of being turned into aws without a word (lead decision, Nov 7 2026). The shipped DAGs and the chain default to aws."""
    rig = Rig()
    with world(rig, "training_dag", {**TRAIN_PARAMS, "mlflow": "local"}) as current:
        error = refuses(ValueError, lambda: current.step("guard"))
    require("mlflow=local" in str(error) and "mlflow=aws" in str(error), f"the refusal does not name the lane and its fix: {error}")
    params = {"run_id": PROMOTE_RUN, "mode": "promote", "hai_type": "HAI_1", "model_version": "3", "mlflow": "local"}
    with world(rig, "model_promotion_dag", params) as current:
        refuses(ValueError, lambda: current.step("promote"))
    require(not rig.ecs.calls and not rig.records.calls, "a run that named mlflow=local reached the cloud or the launch records")
    preflight = rig.preflight
    request = SubmissionRequest(
        "guard", str(TRAIN_PARAMS["run_id"]), "real", 1, "training_dag", "guard", "manual__test", None, training={**TRAIN_LAUNCH, "mlflow": "local"}
    )
    refuses(LaunchRefused, lambda: preflight.prepare(request))
    for name in ("training_dag.py", "model_promotion_dag.py", "drift_monitoring_dag.py"):
        text = (ROOT / "dags" / name).read_text()
        require('"mlflow": Param("aws"' in text, f"{name} does not default to the aws lane")
    for dag_id in MODEL_DAGS:
        require('"mlflow": "aws"' in (ROOT / "dags" / f"{dag_id}.py").read_text(), f"{dag_id} starts its drift check with another MLflow lane than aws")


FRESH_SILVER_RUN = "silver_f2e5f2e5"


def unfinished_silver_launch(rig: Rig) -> str:
    """A silver launch whose scheduler died after the task started: the records stop at ``intent`` and ``started``. The owner then stopped the task
    (``aws_tasks stop``), so ECS shows it STOPPED. Returns the task ARN."""
    rig.ecs.hold = True
    request = SubmissionRequest("pin_bronze", SILVER_RUN, "real", 1, "silver_transform_dag", "job", "manual__test", None)
    spec = rig.preflight.prepare(request)
    require(spec is not None, "the silver step names no job")
    launch = rig.launcher.attach(spec)
    rig.launcher.start(launch)
    events = sorted(rig.launcher.events(SILVER_RUN, "silver", 1))
    require(events == ["intent", "started"] and launch.arn is not None, f"the unfinished launch has other records: {events}")
    rig.ecs.stop_task(cluster=CLUSTER, task=launch.arn, reason="aws_tasks stop")
    rig.ecs.hold = False
    return str(launch.arn)


def fresh_run_settles_the_unfinished_launch_itself() -> None:
    """Automatic launch recovery: a silver launch whose scheduler died after its task started, with the task now STOPPED, has no end record. The next
    run of the family meets it at the family gate, settles it through the scheduler's own launch services (the gate finds the stopped task and records the
    outcome the acceptance judge gives it, here failed because the task was stopped by hand) and launches in the same step. No DAG and no owner command runs
    between the two runs."""
    rig = Rig()
    unfinished_silver_launch(rig)
    require(rig.end(SILVER_RUN, "silver") is None, "the earlier launch has an end record before the settle")
    rig.stage_runs(FRESH_SILVER_RUN)
    fresh = {"run_id": FRESH_SILVER_RUN, "mode": "real"}
    started = rig.tasks_started()
    with world(rig, "silver_transform_dag", fresh) as current:
        require(current.step("pin_bronze") == "succeeded", "the fresh run did not launch after settling the unfinished launch")
    end = rig.end(SILVER_RUN, "silver")
    require(end is not None and end["outcome"] == "failed" and end["exit_code"] == 137, "the unfinished launch was not judged and ended by the fresh run")
    require(rig.tasks_started() == started + 1, "the fresh run did not start its own task")
    require((rig.end(FRESH_SILVER_RUN, "silver") or {}).get("outcome") == "succeeded", "the fresh run has no success record")


def promotion_needs_no_approval() -> None:
    """A promotion launches with no owner approval staged: a challenger that passes the promotion rule goes to the canary automatically and the owner is
    notified (owner decision "Per-model feature DAGs", Q10, Nov 9 2026). The launch reads no promotion_approval.json."""
    rig = Rig()
    params = {"run_id": PROMOTE_RUN, "mode": "promote", "hai_type": "HAI_1", "model_version": "3", "mlflow": "aws"}
    with world(rig, "model_promotion_dag", params) as current:
        require(current.step("promote") == "succeeded", "a promotion without a staged approval did not launch")
    require(not any("promotion_approval.json" in str(key) for key in rig.stage.reads), f"the launch read a promotion approval: {rig.stage.reads}")


def bronze_request_is_checked_and_bound() -> None:
    pair, other = table_pair()
    good = bronze_request(pair)
    params = {"run_id": BRONZE_RUN, "mode": "real"}
    rig = Rig()
    with world(rig, "ingestion_dag", params) as current:
        raised = refuses(LaunchUnavailable, lambda: current.step("bronze_load"))
        require("not_staged" in str(raised) and rig.time.now - 1_800_000_000.0 <= 700, f"a missing request was not retried within a bound: {raised}")
        bads = (b"not json", {**good, "extra": 1}, {**good, "tables": [other, "ghost"]}, {**good, "dry_run": "no"}, {**good, "target": "other"})
        no_list = {key: value for key, value in good.items() if key != "skipped_tables"}
        for bad in (*bads, no_list, {**good, "skipped_tables": [pair[0]]}, {**good, "skipped_tables": ["ghost"]}, {**good, "skipped_tables": other}):
            rig.stage.stage(BRONZE_RUN, "bronze_request.json", bad)
            refuses(LaunchRefused, lambda: current.step("bronze_load"))
        require(not rig.ecs.calls, "a bad bronze request reached the cloud")
        rig.stage.stage(BRONZE_RUN, "bronze_request.json", good)
        require(current.step("bronze_load") == "succeeded", "a good bronze request did not run")
        values = rig.environment()
        require(
            values["load"]["BRONZE_TARGET"] == "real" and len(values["load"]["BRONZE_REQUEST_SHA256"]) == 64, f"the checked values are wrong: {values['load']}"
        )
        rig.stage.objects[RUN_KEY.format(run=BRONZE_RUN, name="bronze_request.json")] = json.dumps({**good, "inventory_sha256": "ef" * 32}).encode()
        error = refuses(LaunchRefused, lambda: current.step("bronze_load", 2))
        require("bound" in str(error) and rig.tasks_started() == 1, f"a changed request on a retry was not refused: {error}")


def a_full_bronze_run_fits_the_runtask_overrides() -> None:
    """The bronze_stage job stages a request for every table of the table map (87 at Dec 30 2026, about 2.2 KB) and the bronze job runs it. A RunTask call
    takes at most 8192 characters of container overrides, all containers together (the fake refuses more, as the service does). The tables travel in the
    staged request, which each phase reads and checks against its digest, and never in the overrides of the pin, load or check container. A full run is
    every table of the map, so the case proves it can see a table list in the overrides: the lists of those three containers would take more than the 4096
    characters that a job's overrides may use."""
    names = list(collections_of_table_map())
    good = bronze_request(names)
    ingestion, bronze = "ingestion_0f0f0f0f", "bronze_0f0f0f0f"
    rig = Rig()
    rig.stage_runs(ingestion)
    rig.stage.stage(bronze, "bronze_request.json", good)
    require(good["tables"] == names, "the request does not name every table of the map")
    require(3 * len(",".join(names)) > 4096, "the table lists of a full run would fit in the overrides, so the case cannot see them there")
    with world(rig, "bronze_dag", {"run_id": bronze, "mode": "real"}) as current:
        require(current.step("bronze_stage") == "succeeded", "the stage job did not launch")
        require(current.step("bronze_load") == "succeeded", "a full-map bronze request did not launch")
    sent = [arguments for name, arguments in rig.ecs.calls if name == "run_task"]
    require(len(sent) == 2, f"{len(sent)} tasks started")
    for arguments in sent:
        size = len(json.dumps(arguments["overrides"], separators=(",", ":")))
        require(size < 4096, f"the overrides of {arguments['taskDefinition']} hold {size} characters, with a service limit of 8192")
        # A command override could carry the table list past the environment checks below (the worker gives --tables precedence over the request).
        fields = [sorted(override) for override in arguments["overrides"]["containerOverrides"]]
        require(set(arguments["overrides"]) == {"containerOverrides"}, f"the overrides of {arguments['taskDefinition']} set {sorted(arguments['overrides'])}")
        require(all(names == ["environment", "name"] for names in fields), f"a container override of {arguments['taskDefinition']} sets {fields}")
    values = rig.environment(1)
    require(set(values) == {"fetch", "pin", "load", "check"}, f"{sorted(values)}")
    # The check container's lineage identity is JSON, so it holds commas: it must be exactly the closed identity, which has no room for a table name.
    identity = json.loads(values["check"]["LINEAGE_INVOCATION"])
    require(set(identity) == {"template", "dag_id", "task_id", "dag_run_id", "attempt", "input_run", "deadline_epoch"}, f"{sorted(identity)}")
    require(not set(map(str, identity.values())) & set(names) and len(values["check"]["LINEAGE_INVOCATION"]) < 512, f"{identity}")
    require(
        all(not value or "," not in value for variables in values.values() for name, value in variables.items() if name != "LINEAGE_INVOCATION"),
        "a table list is in the container overrides",
    )
    require(values["pin"]["BRONZE_TABLES"] == values["load"]["BRONZE_TABLES"] == values["check"]["BRONZE_TABLES"] == "", f"{values}")
    require(len(values["load"]["BRONZE_REQUEST_SHA256"]) == 64 and values["pin"]["BRONZE_INVENTORY_SHA256"] == INVENTORY, f"{values['pin']}")


def a_bronze_run_runs_the_code_of_its_ingestion_run() -> None:
    """A bronze run that its ingestion run started has no code staged under its own run ID. Its own jobs bind it, and the binding gate binds the layer runs of
    its pipeline, to the code of its ingestion run, and its bronze job fetches that code. A bronze run with code staged by hand keeps that code, and a
    binding is never replaced."""
    pair, _ = table_pair()
    good = bronze_request(pair)
    ingestion, bronze = "ingestion_0b0b0b0b", "bronze_0b0b0b0b"
    rig = Rig()
    rig.stage_runs(ingestion)
    rig.stage.stage(bronze, "bronze_request.json", good)
    pipeline = derived_run_id(bronze, PIPELINE_RUN_NAME)
    with world(rig, PIPELINE_DAG, {"run_id": pipeline, "mode": "real"}) as current:
        require(current.step("bind_code") == "succeeded" and not rig.ecs.calls, "the binding gate failed or reached ECS")
        require(rig.preflight.code_runs.stored(bronze) == ingestion, "the bronze run is not bound to the code of its ingestion run")
        for layer in ("silver", "gold", "features"):
            require(rig.preflight.code_runs.stored(f"{layer}_0b0b0b0b") == ingestion, f"the {layer} run is not bound to the code of the ingestion run")
    with world(rig, "bronze_dag", {"run_id": bronze, "mode": "real"}) as current:
        require(current.step("bronze_load") == "succeeded", "the bronze job did not run")
    require(rig.environment()["fetch"]["CODE_RUN_ID"] == ingestion, "the bronze job fetches its own code, not its ingestion run's")
    own = Rig()
    own.stage_runs("ingestion_0c0c0c0c", "bronze_0c0c0c0c")
    with world(own, PIPELINE_DAG, {"run_id": "pipeline_0c0c0c0c", "mode": "real"}) as current:
        current.step("bind_code")
    require(own.preflight.code_runs.stored("bronze_0c0c0c0c") is None, "a bronze run with its own staged code was bound away from it")
    require(own.preflight.code_runs.stored("silver_0c0c0c0c") == "bronze_0c0c0c0c", "its layers do not run its own code")
    none = Rig()
    with world(none, PIPELINE_DAG, {"run_id": "pipeline_0d0d0d0d", "mode": "real"}) as current:
        current.step("bind_code")
    require(
        none.preflight.code_runs.stored("silver_0d0d0d0d") == "ingestion_0d0d0d0d",
        "a run with no code anywhere is bound to its ingestion run, which then refuses it by name",
    )
    alone = Rig()
    alone.stage_runs("ingestion_0e1e0e1e")
    with world(alone, "bronze_dag", {"run_id": "bronze_0e1e0e1e", "mode": "real"}) as current:
        require(current.step("bronze_stage") == "succeeded" and alone.tasks_started() == 1, "a hand-started bronze DAG did not launch its stage job")
    require(
        alone.preflight.code_runs.stored("bronze_0e1e0e1e") == "ingestion_0e1e0e1e", "the stage job did not bind the bronze run to its ingestion run's code"
    )
    require(
        all(alone.preflight.code_runs.stored(f"{layer}_0e1e0e1e") is None for layer in ("silver", "gold", "features")),
        "a hand-started bronze DAG bound a layer run: only the binding gate binds the layers",
    )


def the_binding_gate_takes_only_a_pipeline_run() -> None:
    """The binding gate binds the code of a pipeline run's layers: it refuses a run of another name by that name, before it binds anything."""
    rig = Rig()
    rig.stage_runs("ingestion_0f1f0f1f")
    for run in ("bronze_0f1f0f1f", "silver_0f1f0f1f", "ingestion_0f1f0f1f", "latest", "20261116T201053Z-b10a4f2d"):
        with world(rig, PIPELINE_DAG, {"run_id": run, "mode": "real"}) as current:
            error = refuses(LaunchRefused, lambda current=current: current.step("bind_code"))
        require(
            "bind_code" in str(error) and PIPELINE_RUN_NAME in str(error), f"bind_code on {run} was refused without naming the step and the run name: {error}"
        )
    require(not any("code_run.json" in key for key in rig.stage.objects) and not rig.ecs.calls, "the gate bound a run or reached ECS for a run of another name")


def the_stage_job_runs_before_the_request_exists_and_the_bronze_job_after() -> None:
    """The owner chose to stage a pipeline run's bronze inputs from Airflow: the chain launches the ``bronze_stage`` job, which writes the request and the
    source inventory, and then the ``bronze`` job under the same run ID. A launch is keyed by the run and the job, so each job has its own launch record.
    The stage launch needs no staged request and runs the code of the ingestion run. Airflow writes none of the staged inputs."""
    pair, _ = table_pair()
    good = bronze_request(pair)
    ingestion, bronze = "ingestion_0e0e0e0e", "bronze_0e0e0e0e"
    rig = Rig()
    rig.stage_runs(ingestion)
    with world(rig, "bronze_dag", {"run_id": bronze, "mode": "real"}) as current:
        require(current.step("bronze_stage") == "succeeded", "the stage job did not launch with no staged request")
        require(rig.tasks_started() == 1, f"the stage launch started {rig.tasks_started()} tasks")
        sent = [arguments for name, arguments in rig.ecs.calls if name == "run_task"][0]
        require(sent["taskDefinition"].endswith("_job_bronze_stage_host") or "_job_bronze_stage_host" in sent["taskDefinition"], f"{sent['taskDefinition']}")
        values = rig.environment()
        require(set(values) == {"fetch", "stage"}, f"the stage task overrides other containers: {sorted(values)}")
        require(values["fetch"]["CODE_RUN_ID"] == ingestion, "the stage job does not fetch the code of the ingestion run")
        require(values["stage"]["RUN_ID"] == bronze and not any(name.startswith("BRONZE_") for name in values["stage"]), f"{values['stage']}")
        require(
            not any("bronze_request.json" in str(key) or "bronze_inventory.json" in str(key) for key in rig.stage.objects), "the launch wrote a staged input"
        )
        raised = refuses(LaunchUnavailable, lambda: current.step("bronze_load"))
        require("not_staged" in str(raised) and rig.tasks_started() == 1, f"the bronze job launched before its request was staged: {raised}")
        rig.stage.stage(bronze, "bronze_request.json", good)
        require(current.step("bronze_load") == "succeeded" and rig.tasks_started() == 2, "the bronze job did not launch once the request was staged")
    require((rig.end(bronze, "bronze_stage") or {}).get("outcome") == "succeeded", "the stage job has no success record under the bronze run ID")
    require((rig.end(bronze, "bronze") or {}).get("outcome") == "succeeded", "the bronze job has no success record under the same run ID")
    require(rig.preflight.code_runs.stored(bronze) == ingestion, "the run is not bound to the code of its ingestion run")


def the_inventory_job_runs_between_the_stage_job_and_the_bronze_job() -> None:
    """The ``source_objects`` step launches its own job under the bronze run ID, with the code of the ingestion run and the catalog address. It reads no staged
    request, so it launches as soon as the stage job ended, and it has its own launch record."""
    ingestion, bronze = "ingestion_0a5e0a5e", "bronze_0a5e0a5e"
    rig = Rig()
    rig.stage_runs(ingestion)
    with world(rig, "bronze_dag", {"run_id": bronze, "mode": "real"}) as current:
        require(current.step("bronze_stage") == "succeeded", "the stage job did not launch")
        require(current.step("source_objects") == "succeeded" and rig.tasks_started() == 2, "the inventory job did not launch with no staged request")
    sent = [arguments for name, arguments in rig.ecs.calls if name == "run_task"][1]
    require("_job_source_objects_host" in sent["taskDefinition"], f"{sent['taskDefinition']}")
    values = rig.environment(1)
    require(set(values) == {"fetch", "inventory"}, f"the inventory task overrides other containers: {sorted(values)}")
    require(values["fetch"]["CODE_RUN_ID"] == ingestion, "the inventory job does not fetch the code of the ingestion run")
    require(values["inventory"]["RUN_ID"] == bronze and values["inventory"]["POLARIS_URI"].startswith("http"), f"{values['inventory']}")
    require(not any(name.startswith("BRONZE_") for name in values["inventory"]), f"{values['inventory']}")
    require((rig.end(bronze, "source_objects") or {}).get("outcome") == "succeeded", "the inventory job has no success record under the bronze run ID")
    require(rig.preflight.code_runs.stored(bronze) == ingestion, "the run is not bound to the code of its ingestion run")


SERVE_BASE = "features_b45e0001"
SERVE_RESEARCH = research_run_id(SERVE_BASE)
SERVE_FORM = {"run_id": SERVE_RUN, "mode": "real", "hai_type": "HAI_1", "deploy_mode": "stable", "research_run": "latest"}
SERVE_CANARY = {**SERVE_FORM, "deploy_mode": "canary", "research_run": SERVE_RESEARCH}


def research_record_of(rig: Rig, challenger: dict[str, Any] | None, hai_type: str = "HAI_1") -> None:
    """Store a research record the way the research phase does, naming ``challenger`` (or none) as the type's challenger."""
    document = {"schema": 1, "hai_type": hai_type, "base_run": SERVE_BASE, "runs": {}, "promotion": {"challenger": challenger}}
    rig.stage.objects[record_key("research", SERVE_RESEARCH, hai_type)] = json.dumps(document).encode()


def serving_request_is_closed_and_derived() -> None:
    """The launch form carries the infection type and the mode and nothing else. The preflight derives the candidate version of a canary from the type's
    research record, fixes the share from the job table and gives a stable deploy no version, so no request can name a version or a share."""
    rig = Rig()
    challenger = {"model": "m2", "version": "4", "verdict": "pass", "source_run": "mlrun4"}
    with world(rig, "serving_deploy_dag", SERVE_CANARY) as current:
        for name, record in (("no research record", None), ("a type without a challenger", {"challenger": None})):
            if record is not None:
                research_record_of(rig, None)
            error = refuses(LaunchRefused, lambda: current.step("serve_deploy"))
            require("serving_candidate_refused" in str(error), f"{name}: {error}")
        require(not rig.ecs.calls, "a canary with no candidate reached the cloud")
        research_record_of(rig, challenger)
        require(current.step("serve_deploy") == "succeeded", "a canary of the research record's challenger did not run")
        derived = json.loads(rig.environment()["serve"]["SERVING_REQUEST"])
        require(
            derived
            == {"hai_type": "HAI_1", "deploy_mode": "canary", "candidate_version": "4", "percent": 10, "canary_ttl_hours": 2, "research_run": SERVE_RESEARCH},
            f"the derived request is {derived}",
        )
    with world(rig, "serving_deploy_dag", {**SERVE_CANARY, "deploy_mode": "promote"}) as current:
        current.strict_enum = True
        refuses(FormRefused, partial(current.run_dag, "serving_deploy_dag.py"))
    with world(rig, "serving_deploy_dag", {**SERVE_CANARY, "research_run": "latest"}) as current:
        error = refuses(LaunchRefused, lambda: current.step("serve_deploy"))
        require("names none" in str(error), f"a canary without a research run: {error}")
    stable_run = "serving_5e5e5e5f"
    rig.stage_runs(stable_run)
    with world(rig, "serving_deploy_dag", {**SERVE_FORM, "run_id": stable_run}) as current:
        require(current.step("serve_deploy") == "succeeded", "a stable deploy did not run")
        derived = json.loads(rig.environment(1)["serve"]["SERVING_REQUEST"])
        require(
            derived == {"hai_type": "HAI_1", "deploy_mode": "stable", "candidate_version": None, "percent": 0, "canary_ttl_hours": None, "research_run": None},
            f"the derived stable request is {derived}",
        )
    before = rig.tasks_started()
    for extra in ({"candidate_version": "9"}, {"percent": 40}, {"candidate_version": "9", "percent": 40}, {"deploy_mode": "rollback"}):
        training = {"hai_type": "HAI_1", "deploy_mode": "canary", **extra}
        request = SubmissionRequest(
            "serve_deploy", "serving_5e5e5e60", "real", 1, "serving_deploy_dag", "job", "manual__test", SERVE_RESEARCH, training=training
        )
        rig.stage_runs(request.run_id)
        refuses(LaunchRefused, partial(rig.preflight.prepare, request))
    require(rig.tasks_started() == before, "a request that named a version or a share reached the cloud")


def code_digest_is_checked() -> None:
    rig = Rig()
    key = RUN_KEY.format(run=SILVER_RUN, name="code.sha256")
    del rig.stage.objects[key]
    with world(rig, "silver_transform_dag", SILVER) as current:
        error = refuses(LaunchUnavailable, lambda: current.step("pin_bronze"))
        require("code_digest_not_staged" in str(error), f"a missing digest was not named: {error}")
        rig.stage.objects[key] = b"not a digest\n"
        refuses(LaunchRefused, lambda: current.step("pin_bronze"))
        rig.stage.objects[key] = DIGEST.encode()
        rig.stage.denied.add(key)
        error = refuses(LaunchUnavailable, lambda: current.step("pin_bronze"))
        require("unreadable" in str(error), f"a denied digest read was taken for a missing one: {error}")
    require(not rig.ecs.calls, "a bad digest reached the cloud")


def code_run_is_bound_once() -> None:
    rig = Rig()
    layers = derived_run_id
    silver = layers(BRONZE_RUN, "silver")
    params = {"run_id": PIPELINE_RUN, "mode": "real"}
    with world(rig, PIPELINE_DAG, params) as current:
        require(current.step("bind_code") == "succeeded" and not rig.ecs.calls, "the gate failed or reached ECS")
        require(current.step("bind_code") == "succeeded", "a repeated gate failed")
    bound = json.loads(rig.stage.objects[RUN_KEY.format(run=silver, name="code_run.json")])
    require(bound == {"code_run": BRONZE_RUN}, f"the layer run is not bound to the bronze run: {bound}")
    with world(rig, "silver_transform_dag", {"run_id": silver, "mode": "real"}) as current:
        current.step("pin_bronze")
        require(rig.environment()["fetch"]["CODE_RUN_ID"] == BRONZE_RUN, "the layer run fetches its own code, not its bronze run's")
    other = layers("silver_b1b1b1b1", "silver")
    require(other != silver, "two bronze runs share a layer run")
    with world(rig, PIPELINE_DAG, params) as current:
        rig.stage.objects[RUN_KEY.format(run=silver, name="code_run.json")] = json.dumps({"code_run": "20261031T090000Z-b1b1b1b1"}).encode()
        error = refuses(LaunchRefused, lambda: current.step("bind_code"))
        require("another run" in str(error), f"a rebind to another code run was not refused: {error}")
        rig.stage.denied.add(RUN_KEY.format(run=silver, name="code_run.json"))
        refuses(LaunchUnavailable, lambda: current.step("bind_code"))
    binding_key = RUN_KEY.format(run=silver, name="code_run.json")
    valid = json.dumps({"code_run": BRONZE_RUN}).encode()
    rig.stage.denied.discard(binding_key)
    for label, body in (
        ("padded to 256 bytes and followed by junk", valid + b" " * (256 - len(valid)) + b"junk"),
        ("padded to 257 bytes", valid + b" " * (257 - len(valid))),
    ):
        rig.stage.objects[binding_key] = body
        error = refuses(LaunchRefused, lambda: S3CodeRuns(rig.stage, BUCKET).stored(silver))
        require("malformed" in str(error), f"a binding {label} was not refused as malformed: {error}")
    rig.stage.objects[binding_key] = valid + b" " * (256 - len(valid))
    require(S3CodeRuns(rig.stage, BUCKET).stored(silver) == BRONZE_RUN, "a valid binding of exactly 256 bytes was refused")
    fresh = Rig()
    with world(fresh, "silver_transform_dag", SILVER) as current:
        fresh.stage.denied.add(RUN_KEY.format(run=SILVER_RUN, name="code_run.json"))
        error = refuses(LaunchUnavailable, lambda: current.step("pin_bronze"))
        require("binding" in str(error) and not fresh.ecs.calls, f"a denied binding read was taken for no binding: {error}")
    chained = Rig()
    _, features_model = model_chain_passed(chained, "m1")
    drift_run = drift_run_of(features_model)
    started = chained.tasks_started()
    with world(
        chained, "drift_monitoring_dag", {"run_id": drift_run, "mode": "real", "mlflow": "aws", "model": "m1", "features_run": features_model}
    ) as current:
        current.step("drift_run")
    require(chained.environment(started)["fetch"]["CODE_RUN_ID"] == BRONZE_RUN, "the drift run fetches its own code, not its bronze run's")
    training = json.loads(chained.stage.objects[RUN_KEY.format(run=training_run_of(drift_run, "m1"), name="code_run.json")])
    require(training == {"code_run": BRONZE_RUN}, f"the training run is not bound to the bronze run's code: {training}")


def control_step_launches_nothing() -> None:
    rig = Rig()
    with world(rig, "silver_transform_dag", SILVER) as current:
        for control in ("acquire_run", "catalog_up", "seal_silver", "silver_final_gate_accepted", "release_accepted"):
            require(current.step(control) == "succeeded", f"{control} failed")
    require(not rig.ecs.calls and not rig.records.calls, "a control step reached ECS or the launch records")


def job_runs_once_and_steps_join() -> None:
    rig = Rig()
    with world(rig, "silver_transform_dag", SILVER) as current:
        require(current.step("pin_bronze") == "succeeded", "the first silver step did not pass")
        sent = [arguments for name, arguments in rig.ecs.calls if name == "run_task"][0]
        require(sent["taskDefinition"] == "example_job_silver_host_dev" and "networkConfiguration" not in sent, "silver did not run as a host task")
        require(sent["capacityProviderStrategy"] == [{"capacityProvider": "stand-in_host", "weight": 1}], "the capacity provider is wrong")
        values = rig.environment()
        require(values["fetch"] == {"RUN_ID": SILVER_RUN, "CODE_RUN_ID": SILVER_RUN, "CODE_SHA256": DIGEST}, f"fetch variables: {values['fetch']}")
        require(values["pin"]["POLARIS_URI"] == "http://10.0.0.5:8181/api/catalog", f"pin variables: {values['pin']}")
        for step in ("silver_build", "silver_commit", "record_silver_snapshot", "pin_bronze"):
            require(current.step(step) == "succeeded", f"{step} did not pass")
    require(rig.tasks_started() == 1, "later steps started more tasks")
    end = rig.end(SILVER_RUN, "silver")
    require(end is not None and end["outcome"] == "succeeded", f"the launch has no success record: {end}")


def failed_job_fails_every_step() -> None:
    rig = Rig()
    rig.ecs.plan = {"validate": 3}
    with world(rig, "silver_transform_dag", SILVER) as current:
        error = refuses(JobFailed, lambda: current.step("pin_bronze"))
        require("3" in str(error), f"the exit code is not named: {error}")
        error = refuses(JobFailed, lambda: current.step("silver_build"))
        require("failed" in str(error) and "3" in str(error), f"a later step did not report the failed job: {error}")
        error = refuses(JobFailed, lambda: current.step("pin_bronze", 2))
        require("earlier attempt" in str(error) and "new run" in str(error), f"a retry did not say that a new run is needed: {error}")
    require(rig.tasks_started() == 1, "a retry launched beside a failed job")


def unbound_revision_is_refused() -> None:
    """Host launch capacity binding: the latest active revision of a family carries no capacity binding when it was
    registered before ``host_usable_memory_mib`` set the job memory (sized from the nominal host memory). The step is refused by name, nothing is
    recorded and no task starts. An empty label is refused the same way."""
    for label in (None, ""):
        rig = Rig()
        old = rig.ecs.register("example_job_silver_host_dev", 25600, label)
        with world(rig, "silver_transform_dag", SILVER) as current:
            error = refuses(LaunchRefused, lambda: current.step("pin_bronze"))
        require(
            "carries no host capacity binding" in str(error) and f"example_job_silver_host_dev:{old.rsplit(':', 1)[1]}" in str(error),
            f"the unbound revision is not named: {error}",
        )
        require("000000000000" not in str(error) and "arn:" not in str(error), f"the refusal shows an ARN or an account: {error}")
        require(rig.tasks_started() == 0 and not rig.records.calls, "an unbound revision launched or wrote a record")
    rig = Rig()
    _, run = model_chain_passed(rig, "m2")
    rig.ecs.register("example_job_drift_host_dev", 25600, None)
    started = rig.tasks_started()
    writes = len([call for call in rig.aws_calls() if call.startswith("s3:Put")])
    params = {"run_id": drift_run_of(run), "mode": "real", "mlflow": "aws", "model": "m2", "features_run": run}
    with world(rig, "drift_monitoring_dag", params) as current:
        error = refuses(LaunchRefused, lambda: current.step("drift_run"))
    require("carries no host capacity binding" in str(error), f"the unbound drift revision is not named: {error}")
    after = [call for call in rig.aws_calls() if call.startswith("s3:Put")]
    require(len(after) == writes, f"a drift job refused for its unbound revision wrote before the refusal: {after[writes:]}")
    require(rig.tasks_started() == started, "an unbound drift revision launched")


def revision_bound_to_another_capacity_is_refused() -> None:
    """A revision bound to another usable memory (here the nominal 32768 MiB) is refused. So is a revision whose label names the current inputs but
    gives a job more than the room, and one whose task memory is not the job memory of its label (a label that does not describe its own revision)."""
    for memory, label, named in (
        (25600, NOMINAL_BINDING, ("bound to job_memory_mib=25600", CAPACITY)),
        (25600, BINDING.replace(f"job_memory_mib={JOB_MEMORY}", "job_memory_mib=25600"), ("more than the room",)),
        (25600, BINDING, ("25600 MiB", f"{JOB_MEMORY} MiB")),
    ):
        rig = Rig()
        rig.ecs.register("example_job_silver_host_dev", memory, label)
        with world(rig, "silver_transform_dag", SILVER) as current:
            error = refuses(LaunchRefused, lambda: current.step("pin_bronze"))
        require(all(part in str(error) for part in named), f"the refusal does not name {named}: {error}")
        require(rig.tasks_started() == 0 and not rig.records.calls, f"a revision with {label} and {memory} MiB launched or wrote a record")


def malformed_capacity_refuses() -> None:
    """The services stack always renders HAI_LAUNCH_HOST_CAPACITY (host_usable_memory_mib defaults to the current host size, owner decision Nov 10
    2026), so the Airflow environment requires it like every other launch setting. A capacity that is empty or not the rendered form is refused by
    name before any ECS call or record, and no cloud-reading gate masks it."""
    steps = importlib.import_module("orchestration.airflow_steps")
    require(steps.HOST_CAPACITY in steps.SETTINGS, "the rendered host capacity is not a required launch setting")
    environment = {name: value for name, value in launch_environment("example-scratch").items() if name != steps.HOST_CAPACITY}
    with mock.patch.dict("os.environ", environment, clear=True):
        error = refuses(Exception, steps.services)
    require(f"{steps.HOST_CAPACITY} is not set" in str(error), f"a missing host capacity setting is not named: {error}")
    for capacity in ("", BINDING):
        rig = Rig(capacity=capacity)
        with world(rig, "silver_transform_dag", SILVER) as current:
            error = refuses(LaunchRefused, lambda: current.step("pin_bronze"))
        require("not in the rendered form" in str(error), f"the malformed capacity {capacity!r} is not named: {error}")
        require("host_usable_memory_mib" not in str(error), f"the refusal still asks the owner to set the defaulted input: {error}")
        require(not rig.aws_calls(), f"a malformed capacity made an AWS call before the refusal: {rig.aws_calls()}")
    for dag_id, params, template in (
        ("silver_transform_dag", SILVER, "pin_bronze"),
        ("gold_transform_dag", GOLD, "pin_silver"),
        ("drift_monitoring_dag", {"run_id": DRIFT_RUN, "mode": "real", "mlflow": "aws", "model": "m1", "features_run": SET_FEATURES_RUN}, "drift_run"),
    ):
        rig = Rig(capacity="")
        with world(rig, dag_id, params) as current:
            error = refuses(LaunchRefused, partial(current.step, template))
        require("not in the rendered form" in str(error), f"{template}: a cloud-reading gate masked the malformed capacity: {error}")
        require(not rig.aws_calls(), f"{template}: a malformed capacity made an AWS call before the refusal: {rig.aws_calls()}")


CAP_SETTING = "HAI_LAUNCH_HOST_JOB_CAP_MIB"


def revision_above_the_host_job_cap_is_refused() -> None:
    """Host job cap setting (Nov 11 2026): the services stack renders the cap (the job room the owner chose) into the Airflow environment, and the
    preflight checks it at every host launch. A revision whose label gives a job more memory than that cap is refused by name; so is a launch while the
    cap is missing or not a whole number of MiB. Nothing is recorded and no task starts."""
    steps = importlib.import_module("orchestration.airflow_steps")
    require(CAP_SETTING in steps.SETTINGS, "the host job cap setting is not a required launch setting")
    for cap, named in (
        (str(JOB_MEMORY - 1), ("host job cap", str(JOB_MEMORY - 1), str(JOB_MEMORY))),
        (None, ("host job cap", CAP_SETTING, "missing")),
        ("23552.5", ("host job cap", "not a whole number")),
        ("", ("host job cap", "not a whole number")),
    ):
        rig = Rig(host_cap=cap)
        with world(rig, "silver_transform_dag", SILVER) as current:
            error = refuses(LaunchRefused, lambda: current.step("pin_bronze"))
        require(all(part in str(error) for part in named), f"the refusal for the cap {cap!r} does not name {named}: {error}")
        require(rig.cap_reads >= 1, f"the cap {cap!r} was not read")
        require(rig.tasks_started() == 0 and not rig.records.calls, f"a revision over the cap {cap!r} launched or wrote a record")


def revision_within_the_host_job_cap_runs() -> None:
    """A revision whose job memory equals the cap, or is below it, runs, and the preflight reads the cap once per launch."""
    for cap in (str(JOB_MEMORY), str(JOB_MEMORY + 1024)):
        rig = Rig(host_cap=cap)
        with world(rig, "silver_transform_dag", SILVER) as current:
            require(current.step("pin_bronze") == "succeeded", f"a revision within the cap {cap} did not run")
        require(rig.tasks_started() == 1 and rig.cap_reads == 1, f"the cap {cap} was not read once: {rig.cap_reads}")
    rig = Rig()
    rig.ecs.register("example_job_silver_host_dev", 20480, BINDING.replace(f"job_memory_mib={JOB_MEMORY}", "job_memory_mib=20480"))
    with world(rig, "silver_transform_dag", SILVER) as current:
        require(current.step("pin_bronze") == "succeeded", "a revision sized to a cap below the room did not run")


def launch_environment(scratch: str, cap: str | None = str(JOB_MEMORY), **extra: str) -> dict[str, str]:
    """The Airflow launch environment the services stack renders, in stand-in values: the scratch folder is a real folder, the capacity and the host job
    cap are in their rendered forms, and ``cap`` None leaves the cap setting out."""
    steps = importlib.import_module("orchestration.airflow_steps")
    environment = {name: scratch if name.endswith("SCRATCH_PATH") else f"example-{name.lower()}" for name in steps.SETTINGS}
    environment |= {"HAI_LAUNCH_HOST_CAPACITY": CAPACITY, **extra}
    environment.pop(CAP_SETTING, None)
    if cap is not None:
        environment[CAP_SETTING] = cap
    return environment


class RecordingSsm:
    """The SSM client of the production launch services when no parameter is meant to be read: it records every request and refuses it, so a reader that
    still asks for the host job cap fails the launch."""

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []

    def get_parameter(self, **request: Any) -> dict[str, Any]:
        self.requests.append(dict(request))
        raise client_error("AccessDeniedException", "GetParameter", f"the launch role may not read {request.get('Name')}")


def production_services(ssm: Any, environment: dict[str, str], s3: Any = None) -> Any:
    """The launch services that ``airflow_steps.services()`` builds from ``environment`` with a stand-in boto3 session whose SSM client is ``ssm`` and whose S3
    client is ``s3`` (a new stand-in when None)."""
    steps = importlib.import_module("orchestration.airflow_steps")

    class Session:
        def __init__(self, region_name: str) -> None:
            self.region = region_name

        def client(self, name: str, config: Any = None) -> Any:
            return (
                ssm if name == "ssm" else FakeEcs() if name == "ecs" else FakeLogs() if name == "logs" else s3 if s3 is not None and name == "s3" else FakeS3()
            )

    provider = SimpleNamespace(BrokerlessEcsRunTaskOperator=StandInLaunchOperator)
    with (
        mock.patch.dict("os.environ", environment, clear=True),
        mock.patch.dict(sys.modules, {"orchestration.ecs_launch_provider": provider}),
        mock.patch("boto3.session.Session", Session),
    ):
        return steps.services()


def check_production_cap_setting() -> None:
    """The production wiring, through the shipped preflight and DAG runtime: the cap is the value of the environment setting, a process with a cap
    below the revision refuses it, one with the cap at or above it runs it, no SSM call asks for the cap, and a missing or invalid setting fails the
    build of the launch services by its name."""
    for cap, runs in ((str(JOB_MEMORY), True), (str(JOB_MEMORY + 1024), True), (str(JOB_MEMORY - 1024), False)):
        ssm = RecordingSsm()
        with tempfile.TemporaryDirectory() as scratch:
            built = production_services(ssm, launch_environment(scratch, cap))
        require(built.preflight.host_job_cap() == cap, f"the production reader does not return the environment cap {cap}: {built.preflight.host_job_cap()!r}")
        rig = Rig()
        rig.preflight.host_job_cap = built.preflight.host_job_cap
        with world(rig, "silver_transform_dag", SILVER) as current:
            if runs:
                require(current.step("pin_bronze") == "succeeded", f"a revision at or below the environment cap {cap} did not run")
                require(rig.tasks_started() == 1, f"the launch under the cap {cap} started {rig.tasks_started()} tasks")
            else:
                error = refuses(LaunchRefused, lambda: current.step("pin_bronze"))
                require("host job cap" in str(error) and cap in str(error), f"a revision above the environment cap {cap} was not refused by name: {error}")
                require(rig.tasks_started() == 0 and not rig.records.calls, f"a revision above the environment cap {cap} launched or wrote a record")
        require(not ssm.requests, f"the host job cap was read through SSM: {ssm.requests}")
    room = 30720 - 2048  # the usable memory less the system reserve of CAPACITY (30720 and 2048): the most a cap can be before any service reservation
    for cap, runs in ((str(room), True), (str(room + 1), False), ("999999", False)):
        with tempfile.TemporaryDirectory() as scratch:
            built = production_services(RecordingSsm(), launch_environment(scratch, cap))
        rig = Rig()
        rig.preflight.host_job_cap = built.preflight.host_job_cap
        with world(rig, "silver_transform_dag", SILVER) as current:
            if runs:
                require(current.step("pin_bronze") == "succeeded", f"a cap at the room {cap} did not run")
            else:
                error = refuses(LaunchRefused, lambda: current.step("pin_bronze"))
                require(CAP_SETTING in str(error) and str(room) in str(error), f"the cap {cap} above the host room {room} is not refused by name: {error}")
                require(
                    not rig.aws_calls() and rig.tasks_started() == 0 and not rig.records.calls,
                    f"the cap {cap} above the host room reached the cloud: {rig.aws_calls()}",
                )
    for bad_cap in (None, "", "0", "-1", "23552.5", "many", "0x5c00"):
        with tempfile.TemporaryDirectory() as scratch:
            error = refuses(Exception, partial(production_services, RecordingSsm(), launch_environment(scratch, bad_cap)))
        require(CAP_SETTING in str(error), f"the launch services build did not name {CAP_SETTING} for the cap {bad_cap!r}: {type(error).__name__}: {error}")


def production_cap_comes_from_the_environment() -> None:
    """The launch suite runs the production reader and its wiring in ``airflow_steps.services()``, not a reader of its own."""
    check_production_cap_setting()


def a_constant_cap_reader_is_caught() -> None:
    """Mutation: the production cap reader swapped for a reader that always answers 999999 MiB whatever the environment says. The production checks
    must fail, so the suite cannot pass with the environment read removed."""
    preflight = importlib.import_module("orchestration.ecs_preflight")
    steps = importlib.import_module("orchestration.airflow_steps")

    def constant(_value: str) -> Callable[[], str | None]:
        return lambda: "999999"

    with mock.patch.object(preflight, "host_cap_reader", constant), mock.patch.object(steps, "host_cap_reader", constant):
        try:
            check_production_cap_setting()
        except AssertionError:
            return
    raise AssertionError("a constant 999999 MiB cap reader passed the production cap checks")


def migration_states_launch_nothing_and_the_procedure_is_written() -> None:
    """The move of the cap to the environment and every later cap change pass through mixed states, and none of them starts a task. New code with
    the old container environment (no cap setting) fails the build of the launch services by the setting's name before any AWS call, held or not. New
    code with the new environment and a revision above a lowered cap is refused by the revision check, and a revision at or below the cap runs. The
    owner procedure that keeps the hold until the jobs apply is written where the services apply command is documented, and names only commands that
    exist."""
    for hold in ("clear", "held"):
        ssm = RecordingSsm()
        with tempfile.TemporaryDirectory() as scratch:
            environment = launch_environment(scratch, None, HAI_LAUNCH_HOST_HOLD_PARAMETER=f"{HOLD_PARAMETER}_{hold}")
            error = refuses(Exception, partial(production_services, ssm, environment))
        require(
            CAP_SETTING in str(error) and "not set" in str(error), f"new code with the old environment ({hold} hold) is not refused by the setting: {error}"
        )
        require(not ssm.requests, f"new code with the old environment ({hold} hold) made an SSM call: {ssm.requests}")
    old_revision = BINDING.replace(f"job_memory_mib={JOB_MEMORY}", "job_memory_mib=23552")
    for cap, runs in ((str(JOB_MEMORY), True), (str(JOB_MEMORY - 1024), False)):
        with tempfile.TemporaryDirectory() as scratch:
            built = production_services(RecordingSsm(), launch_environment(scratch, cap))
        rig = Rig()
        rig.ecs.register("example_job_silver_host_dev", JOB_MEMORY, old_revision)
        rig.preflight.host_job_cap = built.preflight.host_job_cap
        with world(rig, "silver_transform_dag", SILVER) as current:
            if runs:
                require(current.step("pin_bronze") == "succeeded", f"the old revision did not run under the cap {cap}")
            else:
                error = refuses(LaunchRefused, lambda: current.step("pin_bronze"))
                require(
                    "Render and apply the jobs stack" in str(error) and rig.tasks_started() == 0,
                    f"the old revision was not refused under the lowered cap: {error}",
                )
    apply = (ROOT / "scripts/infrastructure/services_apply.py").read_text()
    wrapper = (ROOT / "scripts/infrastructure/terraform.sh").read_text()
    text = apply[apply.index("Changing the host job cap") : apply.index("Run from the repository root")]
    require(
        "--keep-launch-hold" in wrapper and "--continue-launch-hold" in wrapper and "--keep-hold" in apply,
        "the procedure names a hold option that the commands lack",
    )
    order = (
        "services_apply status",
        "plan -out=host_job_cap.tfplan",
        '--keep-launch-hold --jobs-inputs "$JOBS_INPUTS" --jobs-sha256 "$JOBS_SHA" apply',
        "manage_policies apply",
        '"$TF" --iam plan',
        '"$TF" --iam apply',
        '"${JOBS_FLAGS[@]}" apply',
        "services_apply finish",
    )
    require("--iam --admin-profile" not in text, "the procedure applies the IAM stack with the administrator: the project profile plans and applies it")
    where = [text.find(part) for part in order]
    require(all(position >= 0 for position in where) and where == sorted(where), f"the owner procedure is incomplete or out of order: {where}")
    require("--preparation-inputs" in text and "--preparation-sha256" in text, "the procedure leaves out the preparation inputs of the reviewed plan")
    # Every command of the procedure is run as written by scripts.infrastructure.run_activation_inputs_e2e (procedure_cases).


def cap_setting_is_rendered_by_the_services_stack() -> None:
    """The services stack renders the cap into every Airflow container from its one variable, the job room it hands to the jobs stack is that variable,
    and the stack manages no Parameter Store parameter."""
    airflow = (ROOT / "infra/services/airflow.tf").read_text()
    main = (ROOT / "infra/services/main.tf").read_text()
    variables = (ROOT / "infra/services/variables.tf").read_text()
    require(
        re.search(r"HAI_LAUNCH_HOST_JOB_CAP_MIB\s*=\s*tostring\(local\.host_job_memory_mib\)", airflow) is not None,
        "the services stack does not render the cap into the Airflow environment from the job memory local",
    )
    require(
        re.search(r"host_job_memory_mib\s*=\s*var\.host_job_cap_mib\b", main) is not None,
        "the job memory local is not the one variable host_job_cap_mib",
    )
    require('variable "host_job_cap_mib"' in variables, "the services stack has no host_job_cap_mib variable")
    require("aws_ssm_parameter" not in main + airflow, "the services stack still manages a Parameter Store parameter")


HOLD_PARAMETER = "/healthcare_hai_prediction/host_launch_hold"
LOCK_PARAMETER = "/healthcare_hai_prediction/services_apply_lock"
CURRENT_CODE_PARAMETER = "/healthcare_hai_prediction/current_code_run"
APPLY_LOCK_VALUE = "apply-host:4242:20261110T230000Z:0badc0de"  # an apply lock value in its token shape, not a credential
CLEAR = "clear"
HELD = "held by services_apply at 2026-11-10T20:00:00Z"


class LaunchSsm:
    """The SSM client of the production launch services for the launch hold and the apply lock: a queue of answers per name (the last repeats),
    every request recorded in order, and an access refusal for any other name (the host job cap is not a parameter)."""

    def __init__(self, answers: Mapping[str, Sequence[str | Exception]]) -> None:
        self.answers = {name: list(values) for name, values in answers.items()}
        self.requests: list[dict[str, Any]] = []
        self.slow_after: int | None = None  # reads after this many take slow_seconds on slow_clock
        self.slow_seconds = 0.0
        self.slow_clock: Any = None

    def get_parameter(self, **request: Any) -> dict[str, Any]:
        self.requests.append(dict(request))
        if self.slow_after is not None and len(self.requests) > self.slow_after:
            self.slow_clock.sleep(self.slow_seconds)
        queue = self.answers.get(str(request.get("Name")))
        if not queue:
            raise client_error("AccessDeniedException", "GetParameter", f"the launch role may not read {request.get('Name')}")
        answer = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(answer, Exception):
            raise answer
        return {"Parameter": {"Name": request["Name"], "Type": "String", "Value": answer}}

    def reads(self, name: str) -> int:
        return sum(1 for item in self.requests if item == {"Name": name})


def no_lock() -> list[str | Exception]:
    """The apply lock answers of a stack with no services apply running: the parameter does not exist."""
    return [client_error("ParameterNotFound", "GetParameter")]


def held_rig(hold: Sequence[str | Exception], lock: Sequence[str | Exception] | None = None, cap: str = str(JOB_MEMORY)) -> tuple[Rig, LaunchSsm]:
    """A rig whose preflight hold and cap readers and whose fit probe wrapper are the production ones from ``airflow_steps.services()``, wired to a
    stand-in SSM client for the hold and the apply lock and to the environment cap ``cap``. Before the launch hold exists the production pieces are
    missing and the case fails on that, not on a type error."""
    steps = importlib.import_module("orchestration.airflow_steps")
    ssm = LaunchSsm({HOLD_PARAMETER: hold, LOCK_PARAMETER: no_lock() if lock is None else lock})

    with tempfile.TemporaryDirectory() as scratch:
        built = production_services(
            ssm, launch_environment(scratch, cap, HAI_LAUNCH_HOST_HOLD_PARAMETER=HOLD_PARAMETER, HAI_LAUNCH_APPLY_LOCK_PARAMETER=LOCK_PARAMETER)
        )
    require("HAI_LAUNCH_HOST_HOLD_PARAMETER" in steps.SETTINGS, "the launch hold parameter name is not a required launch setting")
    hold_reader = getattr(built.preflight, "host_launch_hold", None)
    require(callable(hold_reader), "the production preflight has no launch hold reader")
    require(callable(getattr(steps, "host_fit_probe", None)), "airflow_steps has no host_fit_probe that rechecks the hold and the cap before RunTask")
    probe = built.launcher.probe
    require(
        getattr(probe, "hold", None) is hold_reader and getattr(probe, "cap", None) is built.preflight.host_job_cap,
        "the production fit probe does not recheck the production hold and cap readers",
    )
    require(not ssm.requests, f"building the launch services read SSM before any launch: {ssm.requests}")
    rig = Rig()
    rig.preflight.host_job_cap = built.preflight.host_job_cap
    rig.preflight.host_launch_hold = hold_reader
    fitted = steps.host_fit_probe(rig.launcher.probe, hold_reader, built.preflight.host_job_cap)
    fitted.monotonic = rig.time.clock().monotonic  # the rig's virtual clock in place of the process clock
    rig.launcher.probe = fitted
    rig.launcher.send_check = getattr(fitted, "authorize", None)
    rig.built = built
    return rig, ssm


def the_production_launcher_rechecks_at_send() -> None:
    """The launcher that ``airflow_steps.services()`` builds rereads the hold and the cap at the send boundary: its ``send_check`` is the fit
    probe's ``authorize``."""
    rig, _ = held_rig([CLEAR])
    launcher = rig.built.launcher
    check = getattr(launcher, "send_check", None)
    require(
        check is not None and getattr(check, "__self__", None) is launcher.probe and getattr(check, "__name__", "") == "authorize",
        "the production launcher does not recheck the hold and the cap at the send boundary (Launcher.send_check of the fit probe)",
    )


def launch_during_the_hold_is_refused() -> None:
    """Launch hold during services applies: while the hold is set, or while the hold parameter is missing (fail closed), the
    preflight refuses every host launch by name before any record or ECS call: zero tasks."""
    structured = json.dumps({"state": "held", "by": "services_apply", "at": "2026-11-10T20:00:00Z", "reason": "clear"})
    pending = json.dumps({"state": "held for a host job cap change", "by": "services_apply", "at": "2026-11-10T20:00:00Z", "reason": "jobs apply pending"})
    for hold, named in (
        ([HELD], "launch hold"),
        ([structured], "launch hold"),
        ([pending], "launch hold"),
        ([client_error("ParameterNotFound", "GetParameter")], "launch hold"),
    ):
        rig, ssm = held_rig(hold)
        with world(rig, "silver_transform_dag", SILVER) as current:
            error = refuses(LaunchRefused, lambda: current.step("pin_bronze"))
        require(named in str(error), f"the hold {hold[0]!r} is not named: {error}")
        require(ssm.reads(HOLD_PARAMETER) >= 1, f"the hold was not read: {ssm.requests}")
        require(rig.tasks_started() == 0 and not rig.records.calls and not rig.ecs.count("run_task"), "a launch went ahead during the hold")


def a_hold_set_after_the_preflight_withholds_runtask() -> None:
    """Forced order: the preflight reads a clear hold, then the services apply sets the hold before the launcher's fit check. The fit probe rereads
    the hold before every RunTask, so no RunTask is sent; the launch closes without a task when its window ends."""
    rig, ssm = held_rig([CLEAR, HELD])
    with world(rig, "silver_transform_dag", SILVER) as current:
        refuses(Exception, lambda: current.step("pin_bronze"))
    require(ssm.reads(HOLD_PARAMETER) >= 2, f"the fit probe did not reread the hold: {ssm.requests}")
    require(rig.ecs.count("run_task") == 0 and rig.tasks_started() == 0, "RunTask was sent after the hold was set")


def a_hold_set_after_the_probe_withholds_runtask() -> None:
    """Forced order: the preflight and the fit probe read a clear hold, then the services apply sets the hold before the send. The send boundary
    rereads the hold immediately before RunTask, so no RunTask is sent."""
    rig, ssm = held_rig([CLEAR, CLEAR, HELD])
    with world(rig, "silver_transform_dag", SILVER) as current:
        refuses(Exception, lambda: current.step("pin_bronze"))
    require(ssm.reads(HOLD_PARAMETER) >= 3, f"the send boundary did not reread the hold: {ssm.requests}")
    require(rig.ecs.count("run_task") == 0 and rig.tasks_started() == 0, "RunTask was sent after the hold was set behind the probe")


def a_slow_authorization_withholds_runtask() -> None:
    """The send boundary's reads are bounded: when they take longer than the authorization window, the send is withheld, so the time from the
    observed clear hold to the RunTask reply stays below the services apply command's drain wait."""
    preflight = importlib.import_module("orchestration.ecs_preflight")
    adapter = importlib.import_module("orchestration.ecs_adapter")
    apply = importlib.import_module("scripts.infrastructure.services_apply")
    window = getattr(preflight, "SEND_AUTHORIZATION_SECONDS", None)
    if window is None:
        raise AssertionError("the preflight has no SEND_AUTHORIZATION_SECONDS")
    config = adapter.send_config()
    require(
        window + config.connect_timeout + config.read_timeout < apply.HOLD_SETTLE_SECONDS,
        f"authorization {window} s plus one RunTask attempt is not below the drain wait {apply.HOLD_SETTLE_SECONDS} s",
    )
    rig, ssm = held_rig([CLEAR])
    ssm.slow_after, ssm.slow_seconds, ssm.slow_clock = 2, window + 1, rig.time
    with world(rig, "silver_transform_dag", SILVER) as current:
        refuses(Exception, lambda: current.step("pin_bronze"))
    require(rig.ecs.count("run_task") == 0, "RunTask was sent although the authorization reads took longer than the window")


def a_present_or_unreadable_apply_lock_refuses_launch() -> None:
    """Apply lock in the launch authorization: a services apply that crashed between taking the lock and setting the hold
    (the hold still reads clear), or between settle's clear and the lock delete, leaves the lock present; an unreadable lock is not known to be
    absent. Each refuses every host launch at the preflight, by name, with zero tasks."""
    for label, lock in (
        ("crash between lock and hold", [APPLY_LOCK_VALUE]),
        ("crash between the hold clear and the lock delete", [APPLY_LOCK_VALUE]),
        ("lock unreadable", [client_error("AccessDeniedException", "GetParameter")]),
    ):
        rig, ssm = held_rig([CLEAR], lock)
        with world(rig, "silver_transform_dag", SILVER) as current:
            error = refuses(Exception, lambda: current.step("pin_bronze"))
        require(ssm.reads(LOCK_PARAMETER) >= 1, f"{label}: the apply lock was not read: {ssm.requests}")
        require("apply lock" in str(error) or "launch_hold_unreadable" in str(error), f"{label}: the refusal does not name the lock: {error}")
        require(rig.tasks_started() == 0 and not rig.ecs.count("run_task"), f"{label}: a launch went ahead")


def an_apply_lock_taken_after_the_probe_withholds_runtask() -> None:
    """Forced order: the preflight and the fit probe find no apply lock, then a services apply takes the lock before the send. The send
    boundary rereads the lock, so no RunTask is sent."""
    missing = client_error("ParameterNotFound", "GetParameter")
    rig, ssm = held_rig([CLEAR], [missing, missing, APPLY_LOCK_VALUE])
    with world(rig, "silver_transform_dag", SILVER) as current:
        refuses(Exception, lambda: current.step("pin_bronze"))
    require(ssm.reads(LOCK_PARAMETER) >= 3, f"the send boundary did not reread the apply lock: {ssm.requests}")
    require(rig.ecs.count("run_task") == 0 and rig.tasks_started() == 0, "RunTask was sent after a services apply took the lock")


def a_padded_clear_value_holds_launches() -> None:
    """The hold is clear only for the exact value "clear": a padded or differently written value holds every host launch."""
    for value in (" clear ", "clear\n", "Clear", "CLEAR"):
        rig, _ = held_rig([value])
        with world(rig, "silver_transform_dag", SILVER) as current:
            error = refuses(LaunchRefused, lambda: current.step("pin_bronze"))
        require("launch hold" in str(error) and rig.tasks_started() == 0, f"the hold value {value!r} let a launch run: {error}")


def the_fit_probe_never_offers_more_than_the_cap() -> None:
    """The fit probe the launcher asks before every RunTask gives the job no more memory than the environment cap, even when the host has more free."""
    cap = JOB_MEMORY - 1024
    rig, _ = held_rig([CLEAR], cap=str(cap))
    probe = rig.launcher.probe
    if not isinstance(probe, HeldCapProbe):
        raise AssertionError(f"the launcher's fit probe is {type(probe).__name__}, not the probe that holds the cap")
    free = probe.inner.free().memory_mib
    require(free > cap, f"the stand-in host has no more free memory than the cap {cap}: {free}")
    require(probe.free().memory_mib == cap, f"the fit probe offers {probe.free().memory_mib} MiB, not the cap {cap}")


def a_cleared_hold_lets_the_launch_run() -> None:
    """After the apply reaches steady state the hold is cleared: the launch runs, and the hold is read by the preflight and before the RunTask."""
    rig, ssm = held_rig([CLEAR])
    with world(rig, "silver_transform_dag", SILVER) as current:
        require(current.step("pin_bronze") == "succeeded", "a launch with a clear hold did not run")
    require(rig.tasks_started() == 1, "a launch with a clear hold did not start exactly one task")
    require(ssm.reads(HOLD_PARAMETER) >= 2, f"the hold was not read twice: {ssm.requests}")


def bound_revision_runs_by_its_exact_arn() -> None:
    """A bound revision is described once and runs by its exact ARN. A revision registered after the check (here an unbound one, made latest while
    the task starts) never runs in its place: the RunTask call names the checked revision, not the family."""
    rig = Rig()
    checked = rig.bound["example_job_silver_host_dev"]

    def register_late(operation: str) -> None:
        if operation == "list_tasks" and rig.ecs.count("describe_task_definition") == 1:
            rig.ecs.register("example_job_silver_host_dev", 25600, None)
            rig.ecs.call_hook = None

    rig.ecs.call_hook = register_late
    with world(rig, "silver_transform_dag", SILVER) as current:
        require(current.step("pin_bronze") == "succeeded", "the bound revision did not run")
    require(rig.ecs.sent == [checked], f"the task did not run the checked revision: {rig.ecs.sent}")
    require(rig.ecs.count("describe_task_definition") == 1, "the revision was not resolved exactly once")
    require(rig.ecs.revisions["example_job_silver_host_dev"]["taskDefinitionArn"] != checked, "the case did not register a later revision")


def unavailable_is_bounded() -> None:
    """A staged input that is not ready is waited for within a bound. A launch the library cannot finish is not repeated by the step."""
    rig = Rig()
    rig.ecs.faults["run_task"] = [client_error("ThrottlingException", "RunTask")]
    with world(rig, "silver_transform_dag", SILVER) as current:
        require(current.step("pin_bronze") == "succeeded" and rig.tasks_started() == 2, "a throttled start was not retried by the library to success")
    rig = Rig()
    started = rig.time.now

    def never_ends(now: float) -> None:
        if now - started > 7200:
            raise AssertionError("the wait for a staged input never ended")

    rig.time.on_sleep = never_ends
    del rig.stage.objects[RUN_KEY.format(run=SILVER_RUN, name="code.sha256")]
    with world(rig, "silver_transform_dag", SILVER) as current:
        error = refuses(InputNotReady, lambda: current.step("pin_bronze"))
    require(0 < rig.time.now - started <= 700, f"the wait for the input did not end within its bound: {rig.time.now - started} s")
    require("still not ready" in str(error) and not rig.ecs.calls and not rig.records.calls, f"the cause is not named, or the cloud was called: {error}")
    rig = Rig()
    rig.records.faults["put_object"] = [client_error("SlowDown", "PutObject")] * 500
    with world(rig, "silver_transform_dag", SILVER) as current:
        error = refuses(LaunchUnavailable, lambda: current.step("pin_bronze"))
    require(not isinstance(error, InputNotReady) and "SlowDown" in str(error), f"the library's unavailable signal was changed or lost: {error}")
    require(
        rig.time.now == START_TIME and rig.records.count("put_object") == 1 and rig.ecs.count("run_task") == 0,
        "the step repeated a launch the library could not finish (the family gate's ECS listing comes before the claim; no RunTask may follow)",
    )


def reserve_training(rig: Rig, run: str, training: Mapping[str, Any], drift: str) -> None:
    """Reserve the training run ``run`` of a drift training group model for the training settings ``training``, as the drift run ``drift`` of its base
    reserves it before its trigger (``promotion_chain.reservation_record``), unless the launch store holds a reservation of it already. The base run is the
    one the features run's ID names. A model outside the group is not reserved."""
    from orchestration import promotion_chain

    model, features = str(training["model"]), str(training["features_run"])
    if model not in training_contract.RESEARCH_MODELS:
        return
    base = None if features == "latest" else training_contract.base_run_of(features)
    family = training_contract.training_family(rig.preflight.host["jobs"], model)
    scope = training_contract.reservation_scope(training_contract.parameters_for("training_dag", training, training_contract.LAUNCH_LANES), base)
    rig.preflight.store.put_once(promotion_chain.reservation_record(run, family, scope, drift, "2026-12-10T00:00:00+00:00"))


def request_context(template: str) -> Any:
    return SimpleNamespace(dag_id="research_dag", task_id=template, run_id="manual__test", map_index=-1, try_number=1)


def launch_spec(rig: Rig, spec: Any, template: str) -> None:
    """Launch one job spec through the rig's operator and wait for it, as a task of the DAG does."""
    rig.services.operator_class(
        task_id=template,
        job=spec,
        launcher=lambda: rig.launcher,
        task_definition=rig.services.definition(spec.job),
        cluster=rig.services.cluster,
        overrides={},
    ).execute({"ti": request_context(template)})


def published(rig: Rig, model: str, base: str) -> str:
    """The features run of ``model``'s set on ``base``, launched through the real preflight and launcher over the rig and passed, so its launch claim records
    ``base`` as the base run it read. The features job of the base run itself is taken as passed: the base DAG's gate has cases of its own. A run that has a
    launch already is left as it is. Return the features run."""
    run = training_contract.model_features_run_id(base, model)
    if rig.preflight.store.run_record(run, f"features_{model}", "claim") is not None:
        return run
    rig.stage_runs(run)
    request = SubmissionRequest("pin_gold", run, "real", 1, f"features_{model}_dag", "pin_gold", "manual__test", base)
    with mock.patch.object(rig.preflight, "require_passed"):
        spec = rig.preflight.prepare(request)
    launch_spec(rig, spec, "pin_gold")
    return run


def training_settings(params: Mapping[str, Any]) -> dict[str, Any]:
    """The training settings of the training DAG's parameters ``params``."""
    return {name: params[name] for name in ("features_run", "population", "hai_types", "trigger", "mlflow", "model")}


def five_dags_run_end_to_end() -> None:
    """The chain's three layers, one model's features DAG, its drift check and its training run, each launched once and each run bound to the bronze code."""
    rig = Rig()
    layers = derived_run_id
    silver = layers(BRONZE_RUN, "silver")
    gold = layers(silver, "gold")
    features = layers(gold, "features")
    model_features = model_run(features, "m1")
    drift = drift_run_of(model_features)
    training = training_run_of(drift, "m1")
    with world(rig, PIPELINE_DAG, {"run_id": PIPELINE_RUN, "mode": "real"}) as current:
        require(current.step("bind_code") == "succeeded", "the binding gate failed")
    plan = (
        ("silver_transform_dag.py", "silver_transform_dag", {"run_id": silver, "mode": "real"}, "silver", silver),
        ("gold_transform_dag.py", "gold_transform_dag", {"run_id": gold, "mode": "real", "silver_snapshot_run": silver}, "gold", gold),
        ("features_base_dag.py", "features_base_dag", {"run_id": features, "mode": "real", "gold_snapshot_run": gold}, "features", features),
        ("features_m1_dag.py", "features_m1_dag", {"run_id": model_features, "mode": "real", "base_snapshot_run": features}, "features_m1", model_features),
    )
    for file, dag_id, params, job, run in plan:
        with world(rig, dag_id, params) as current:
            states = current.run_dag(file)
            failed = {name: state for name, state in states.items() if state != "success"}
            last = ("gate", "accepted") if file in COLLAPSED_FILES else ("release_run", "released")
            require(not failed and current.results[last[0]] == last[1], f"{dag_id} did not finish: {failed} {current.results}")
        end = rig.end(run, job)
        require(end is not None and end["outcome"] == "succeeded", f"{job} has no success record")
    with world(rig, "drift_monitoring_dag", {"run_id": drift, "mode": "real", "mlflow": "aws", "model": "m1", "features_run": model_features}) as current:
        require(current.step("drift_run") == "succeeded", "the drift job did not pass")
    started: dict[str, Any] = {**TRAIN_PARAMS, "run_id": training, "features_run": model_features, "trigger": f"drift:{drift}", "model": "m1"}
    reserve_training(rig, training, training_settings(started), drift)
    with world(rig, "training_dag", started) as current:
        states = current.run_dag("training_dag.py")
        require(states.pop("start_metadata") == "skipped", "a hand-started training run with no base run started the catalog")
        pop_other_launches(states, "m1")
        failed = {name: state for name, state in states.items() if state != "success"}
        require(not failed and current.results["release_run"] == "released", f"training_dag did not finish: {failed} {current.results}")
    require(rig.tasks_started() == 6, f"one task per job was expected: {rig.tasks_started()} tasks")
    require(
        all((rig.end(run, job) or {}).get("outcome") == "succeeded" for run, job in ((drift, "drift"), (training, TRAINING_FAMILIES["m1"]))),
        "drift or training has no success record",
    )
    again = rig.tasks_started()
    with world(rig, "gold_transform_dag", {"run_id": gold, "mode": "real", "silver_snapshot_run": silver}) as current:
        current.run_dag("gold_transform_dag.py")
    require(rig.tasks_started() == again, "a second run of the same DAG run launched again")


def pop_other_launches(states: dict[str, str], model: str) -> None:
    """Take the launch tasks of the other training slots out of a training run's states; each of them must have ended skipped."""
    others = {name: states.pop(name, None) for name in TRAINING_LAUNCHES if name != LAUNCH_OF[model]}
    require(set(others.values()) == {"skipped"}, f"{model}: the other slots' launch tasks ended {others}")


def form_mode_defaults() -> dict[str, Any]:
    """The default of the ``mode`` parameter in each shipped DAG file's trigger form, read from the file's ``Param`` call."""
    found: dict[str, Any] = {}
    for path in sorted((ROOT / "dags").glob("*.py")):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Dict):
                for key, value in zip(node.keys, node.values, strict=True):
                    if isinstance(key, ast.Constant) and key.value == "mode" and isinstance(value, ast.Call) and value.args:
                        found[path.stem] = static_value(value.args[0])
    return found


# Values of every JSON type but string, for a parameter the form declares as a string.
NON_STRINGS: tuple[Any, ...] = (None, 20261104, 1.5, True, [GOLD_RUN], {"run": GOLD_RUN})
PRODUCER_RUNS = (
    ("gold_transform_dag.py", "silver_snapshot_run", "gold_0f0f0f0f", SILVER_RUN),
    ("features_base_dag.py", "gold_snapshot_run", "features_0f0f0f0f", GOLD_RUN),
)


def dags_run_with_their_form_defaults() -> None:
    """Each DAG triggered with only its required inputs runs to success on the direct path (failure mode 3): no form default is a mode the preflight
    refuses, and a DAG whose job publishes from a producer run requires that run as a run ID in its form, so a trigger without it is refused at the form
    before any launch instead of failing its preflight."""
    defaults = form_mode_defaults()
    accepted = {"model_promotion_dag": "promote"}  # the promotion form's mode is the operation; the step maps it to real
    wrong = {dag: mode for dag, mode in defaults.items() if mode != accepted.get(dag, "real")}
    require(len(defaults) >= 10 and not wrong, f"DAG forms default to a mode the direct path refuses: {wrong}")
    for dag_file, name, _, sample in PRODUCER_RUNS:
        declared = form_parameter(dag_file, name)
        arguments, settings = declared or ([], {})
        pattern = str(settings.get("pattern", ""))
        require(declared is not None and not arguments, f"{dag_file} does not require {name}: {declared}")
        require(
            bool(pattern) and re.search(pattern, sample) is not None and not any(re.search(pattern, bad) for bad in ("latest", "", "x" + sample)),
            f"{dag_file}'s {name} pattern does not accept exactly a run ID: {pattern}",
        )
    rig = Rig()
    layers = derived_run_id
    silver = layers(BRONZE_RUN, "silver")
    gold = layers(silver, "gold")
    features = layers(gold, "features")
    training = str(TRAIN_PARAMS["run_id"])
    with world(rig, PIPELINE_DAG, {"run_id": PIPELINE_RUN, "mode": "real"}) as current:
        require(current.step("bind_code") == "succeeded", "the binding gate failed")
    plan = (
        ("silver_transform_dag", {"run_id": silver}, "silver", silver),
        ("gold_transform_dag", {"run_id": gold, "silver_snapshot_run": silver}, "gold", gold),
        ("features_base_dag", {"run_id": features, "gold_snapshot_run": gold}, "features", features),
        ("training_dag", {"run_id": training, "model": "m1"}, TRAINING_FAMILIES["m1"], training),
    )
    for dag_id, params, job, run in plan:
        rig.stage_runs(run)
        before = rig.tasks_started()
        with world(rig, dag_id, dict(params)) as current:
            states = current.run_dag(f"{dag_id}.py")
            if dag_id == "training_dag":
                require(states.pop("start_metadata") == "skipped", "a training run with no base run started the catalog")
                pop_other_launches(states, "m1")
            failed = {name: current.results[name] for name, state in states.items() if state != "success"}
            require(bool(states) and not failed, f"{dag_id} with only its required inputs did not finish: {failed}")
        require(rig.tasks_started() == before + 1, f"{dag_id} started {rig.tasks_started() - before} tasks, not one")
        require((rig.end(run, job) or {}).get("outcome") == "succeeded", f"{dag_id}: {job} has no success record")
    for dag_file, name, own_run, _ in PRODUCER_RUNS:
        dag_id = dag_file.removesuffix(".py")
        # Omitted, latest, and values of another JSON type than the declared string: each is refused at the form.
        triggers: list[dict[str, Any]] = [
            {"run_id": own_run},
            {"run_id": own_run, name: "latest"},
            *({"run_id": own_run, name: value} for value in NON_STRINGS),
        ]
        for params in triggers:
            rig = Rig()
            rig.stage_runs(own_run)
            with world(rig, dag_id, params) as current:
                error = refuses(FormRefused, partial(current.run_dag, dag_file))
                require(name in str(error) and not current.states, f"{dag_id} with {params} was not refused at the form: {error}")
            require(
                not rig.ecs.calls and not rig.records.calls and not rig.stage.reads and not rig.stage.puts,
                f"{dag_id} with {params} reached ECS, the launch records or the staged inputs",
            )


COLLAPSED_FILES = (
    "silver_transform_dag.py",
    "gold_transform_dag.py",
    "features_base_dag.py",
    *(f"features_m{index}_dag.py" for index in range(1, 7)),
    "model_promotion_dag.py",
    "serving_deploy_dag.py",
)
COLLAPSED_TASKS = ["preflight", "job", "evidence", "gate"]
PROMOTION_TASKS = ["preflight", "job", "evidence", "stable_deploy", "gate"]  # the serve job that puts the version of the alias in front of the API
PROMOTE_PARAMS = {"run_id": PROMOTE_RUN, "mode": "promote", "hai_type": "HAI_1", "model_version": "3", "mlflow": "aws"}


def task_graph(world_: World) -> dict[str, Any]:
    """The graph rules' view of the tasks the last ``run_dag`` built."""
    graph = importlib.import_module("orchestration.graph")
    return {
        node.task_id: graph.TaskNode(frozenset(before.task_id for before in node.upstream), str(node.settings.get("trigger_rule", graph.ALL_SUCCESS)))
        for node in world_.built
    }


def collapsed_job_dags_are_one_chain() -> None:
    """The silver, gold, promotion and serving DAGs are one task per job: preflight (the gates, no launch), job (the one ECS task, in the pool),
    evidence (the launch record says the job passed) and gate (runs after a failure, fails the DAG run unless the three passed, carries the asset). The
    promotion DAG has one more job before its gate (``the_promotion_dag_deploys_what_the_alias_names``)."""
    graph = importlib.import_module("orchestration.graph")
    job_task = importlib.import_module("orchestration.airflow_steps").JOB_TASK
    require(COLLAPSED_TASKS[1] == job_task, f"the evidence step names the job task {job_task!r}, not {COLLAPSED_TASKS[1]!r} of the chain")
    rig = Rig()
    plan: tuple[tuple[str, dict[str, Any], str, str, list[str]], ...] = (
        ("silver_transform_dag", SILVER, "silver", SILVER_RUN, []),
        ("gold_transform_dag", GOLD, "gold", GOLD_RUN, ["gold"]),
        ("model_promotion_dag", PROMOTE_PARAMS, "promote", PROMOTE_RUN, []),
        ("serving_deploy_dag", SERVE_FORM, "serve", SERVE_RUN, []),
    )
    for dag_id, params, job, run, assets in plan:
        before, tasks = rig.tasks_started(), PROMOTION_TASKS if job == "promote" else COLLAPSED_TASKS
        with world(rig, dag_id, dict(params)) as current:
            states = current.run_dag(f"{dag_id}.py")
            nodes = {node.task_id: node for node in current.built}
            require(list(nodes) == tasks, f"{dag_id} is not {', '.join(tasks)}: {list(nodes)}")
            violations = graph.validate_transform_graph(task_graph(current), dag_id)
            require(not violations, f"{dag_id} breaks the graph rules: {violations}")
            require(nodes["gate"].settings.get("outlets") == assets, f"{dag_id}'s gate carries {nodes['gate'].settings.get('outlets')}, not {assets}")
            require(all(not nodes[name].settings.get("outlets") for name in tasks[:-1]), f"{dag_id}: only the gate carries the asset")
            failed = {name: current.results[name] for name, state in states.items() if state != "success"}
            require(not failed and current.results["gate"] == "accepted", f"{dag_id} did not pass: {failed}")
            require(current.results["preflight"] == job, f"{dag_id}'s preflight named {current.results['preflight']}, not {job}")
            evidence = current.results["evidence"]
            require(evidence["job"] == job and evidence["run_id"] == run and evidence["task_arn"], f"{dag_id}'s evidence is {evidence}")
        require(rig.tasks_started() == before + len(tasks) - 3, f"{dag_id} started {rig.tasks_started() - before} tasks, not one for each job")
        require((rig.end(run, job) or {}).get("outcome") == "succeeded", f"{job} has no success record")
    rig = Rig()
    with world(rig, "silver_transform_dag", {**SILVER, "mode": "publish_fixture"}) as current:
        states = current.run_dag("silver_transform_dag.py")
        expected = {"preflight": "failed", "job": "upstream_failed", "evidence": "upstream_failed", "gate": "failed"}
        require(states == expected, f"a refused preflight did not stop the job and fail the gate: {states}")
        require("real mode only" in current.results["preflight"] and "preflight failed" in current.results["gate"], f"causes: {current.results}")
    require(not rig.ecs.calls and not rig.records.calls, "a refused preflight reached ECS or the launch records")
    rig = Rig()
    rig.ecs.plan = {"validate": 3}
    with world(rig, "silver_transform_dag", SILVER) as current:
        states = current.run_dag("silver_transform_dag.py")
        expected = {"preflight": "success", "job": "failed", "evidence": "upstream_failed", "gate": "failed"}
        require(states == expected and "job failed" in current.results["gate"], f"a failed job did not fail the gate: {states} {current.results}")
    require(rig.tasks_started() == 1, "a failed job was launched again")
    rig = Rig()
    with world(rig, "silver_transform_dag", SILVER) as current:
        current.enter("evidence")
        error = refuses(LaunchRefused, lambda: current.runtime.collapsed_step("evidence", "pin_bronze"))
    require("no successful launch" in str(error) and not rig.ecs.calls, f"evidence without a launch was not refused: {error}")


BASE_DAG_RUN = "features_5a5a5a5a"
GOLD_RUN_PARAMETER = "gold_snapshot_run"


def training_form_requires_a_model() -> None:
    """The training DAG's form requires the model a run fits, with no default and exactly the contract's models: the launch step reads params["model"],
    so a form trigger without it raised KeyError and launched nothing."""
    models = list(importlib.import_module("orchestration.training_contract").MODELS)
    declared = form_parameter("training_dag.py", "model")
    require(declared is not None, "training_dag declares no model parameter")
    arguments, settings = declared or ([], {})
    require(not arguments and "default" not in settings, f"the training form gives the model a default: {declared}")
    require(settings.get("enum") == models, f"the training form's models differ from the contract's: {settings.get('enum')} {models}")


def form_parameter(dag_file: str, name: str) -> tuple[list[Any], dict[str, Any]] | None:
    """The positional and keyword arguments of the ``Param`` call that declares ``name`` in a shipped DAG file's trigger form."""
    for node in ast.walk(ast.parse((ROOT / "dags" / dag_file).read_text())):
        if isinstance(node, ast.Dict):
            for key, value in zip(node.keys, node.values, strict=True):
                if isinstance(key, ast.Constant) and key.value == name and isinstance(value, ast.Call):
                    return [static_value(item) for item in value.args], keyword_settings(value)
    return None


def keyword_settings(call: ast.Call) -> dict[str, Any]:
    """The keyword arguments of a ``Param`` call: its literals, and the keys that ``**model_param_schema()`` spreads in. Any other spread is refused, so that
    a key a case reads is never silently missing."""
    settings: dict[str, Any] = {}
    for item in call.keywords:
        if item.arg:
            settings[item.arg] = static_value(item.value)
        elif isinstance(item.value, ast.Call) and isinstance(item.value.func, ast.Name) and item.value.func.id == "model_param_schema":
            settings.update(model_param_schema())
        else:
            raise ValueError(f"a Param call spreads keys that the case cannot read: {ast.unparse(item.value)}")
    return settings


def base_dag_takes_its_gold_run() -> None:
    """The features base DAG launches the features job, whose preflight needs the passed gold run it publishes from. The form requires that run
    (a run ID, not latest), the run reaches the launch, and a trigger without it is refused before any launch record or ECS call."""
    declared = form_parameter("features_base_dag.py", GOLD_RUN_PARAMETER)
    require(declared is not None, f"features_base_dag declares no {GOLD_RUN_PARAMETER} parameter")
    arguments, settings = declared or ([], {})
    pattern = str(settings.get("pattern", ""))
    require(not arguments and settings.get("type") == "string", f"the gold run must be required, with no default: {declared}")
    require(
        bool(pattern)
        and re.fullmatch(pattern.strip("^$"), GOLD_RUN) is not None
        and not any(re.search(pattern, bad) for bad in ("latest", "", "x" + GOLD_RUN)),
        f"the form's pattern does not accept exactly a run ID: {pattern}",
    )
    rig = Rig()
    rig.stage_runs(BASE_DAG_RUN)
    layers = derived_run_id
    silver = layers(BRONZE_RUN, "silver")
    gold = layers(silver, "gold")
    with world(rig, PIPELINE_DAG, {"run_id": PIPELINE_RUN, "mode": "real"}) as current:
        require(current.step("bind_code") == "succeeded", "the binding gate failed")
    for dag_id, params in (("silver_transform_dag", {"run_id": silver}), ("gold_transform_dag", {"run_id": gold, "silver_snapshot_run": silver})):
        with world(rig, dag_id, params) as current:
            current.run_dag(f"{dag_id}.py")
            require(current.results.get("gate") == "accepted", f"{dag_id} did not pass: {current.results}")
    before = rig.tasks_started()
    with world(rig, "features_base_dag", {"run_id": BASE_DAG_RUN, GOLD_RUN_PARAMETER: gold}) as current:
        states = current.run_dag("features_base_dag.py")
        failed = {name: current.results[name] for name, state in states.items() if state != "success"}
        require(bool(states) and not failed, f"features_base_dag with a passed gold run did not finish: {failed}")
    require(rig.tasks_started() == before + 1, f"features_base_dag started {rig.tasks_started() - before} tasks, not one")
    claim = rig.launcher.store.run_record(BASE_DAG_RUN, "features", "claim")
    require((rig.end(BASE_DAG_RUN, "features") or {}).get("outcome") == "succeeded" and claim is not None, "the features job of the base run has no success")
    rig = Rig()
    rig.stage_runs(BASE_DAG_RUN)
    with world(rig, "features_base_dag", {"run_id": BASE_DAG_RUN}) as current:
        error = refuses(FormRefused, lambda: current.run_dag("features_base_dag.py"))
        require(GOLD_RUN_PARAMETER in str(error) and not current.states, f"features_base_dag without a gold run was not refused at the form: {error}")
    with world(rig, "features_base_dag", {"run_id": BASE_DAG_RUN, GOLD_RUN_PARAMETER: BASE_DAG_RUN}) as current:
        error = refuses(FormRefused, lambda: current.run_dag("features_base_dag.py"))
        require(GOLD_RUN_PARAMETER in str(error) and not current.states, f"a features run as the gold run was not refused at the form: {error}")
    rig.stage_runs("gold_5a5a5a5a")
    with world(rig, "features_base_dag", {"run_id": BASE_DAG_RUN, GOLD_RUN_PARAMETER: "gold_5a5a5a5a"}) as current:
        states = current.run_dag("features_base_dag.py")
        refused = [str(result) for result in current.results.values() if "needs the gold job" in str(result)]
        require(states.get("gate") == "failed" and bool(refused), f"a gold run that never passed was not refused by the preflight: {current.results}")
    require(
        rig.ecs.count("run_task") == 0 and rig.records.count("put_object") == 0,
        "a features base run without a passed gold run started a task or wrote a launch record",
    )


def features_job_names_its_feature_set() -> None:
    """The features job's containers read FEATURE_SET, and the launch library names it from the DAG that starts the job: the base DAG launches base. A DAG
    that names no feature set cannot launch the features job, so a job never runs the single path by default."""
    layers = derived_run_id
    gold = layers(layers(BRONZE_RUN, "silver"), "gold")
    rig = Rig()
    rig.stage_runs(BASE_DAG_RUN)
    with world(rig, PIPELINE_DAG, {"run_id": PIPELINE_RUN, "mode": "real"}) as current:
        require(current.step("bind_code") == "succeeded", "the binding gate failed")
    for dag_id, params in (
        ("silver_transform_dag", {"run_id": layers(BRONZE_RUN, "silver")}),
        ("gold_transform_dag", {"run_id": gold, "silver_snapshot_run": layers(BRONZE_RUN, "silver")}),
    ):
        with world(rig, dag_id, params) as current:
            current.run_dag(f"{dag_id}.py")
    before = rig.tasks_started()
    with world(rig, "features_base_dag", {"run_id": BASE_DAG_RUN, GOLD_RUN_PARAMETER: gold}) as current:
        current.run_dag("features_base_dag.py")
    sent = rig.environment(before)
    named = {container: values["FEATURE_SET"] for container, values in sent.items() if "FEATURE_SET" in values}
    require(
        set(named) == {"pin", "build", "validate", "export", "publish", "upload", "feast"} and set(named.values()) == {"base"},
        f"the features containers did not all get FEATURE_SET=base: {named}",
    )
    phases = {container: values["LAYER_PHASE"] for container, values in sent.items() if "LAYER_PHASE" in values}
    require(
        set(phases) == {"pin", "build", "validate", "export", "publish", "upload", "feast"} and set(phases.values()) == {""},
        f"a features build was told to run one phase only: {phases}",
    )
    require(
        "release" not in sent and sent["feast"]["RELEASE_MODEL"] == "" and sent["feast"]["FEATURES_RUN"] == "",
        f"a features build was told to release a model set's online load: {sent}",
    )
    rig.stage_runs("gold_0f0f0f0f")
    started = rig.tasks_started()
    with world(rig, "gold_transform_dag", {"run_id": "gold_0f0f0f0f", "mode": "real", GOLD_RUN_PARAMETER: gold}) as current:
        error = refuses(LaunchRefused, lambda: current.step("pin_gold"))
    require("feature set" in str(error) and rig.tasks_started() == started, f"a DAG that names no feature set launched the features job: {error}")


BASE_RUN_PARAMETER = "base_snapshot_run"
MODEL_DAGS = {f"features_{model}_dag": model for model in ("m1", "m2", "m3", "m4", "m5", "m6")}
FEATURE_CONTAINERS = {"pin", "build", "validate", "export", "publish", "upload", "feast"}


def base_run_passed(rig: Rig, base_fails: bool = False) -> tuple[str, str]:
    """Run the binding gate, silver, gold and the features base DAG over the rig and return the gold run and the base run that its features job published.
    With ``base_fails`` the base DAG's job fails instead, and the base DAG is left to the caller to run again for its states."""
    layers = derived_run_id
    silver = layers(BRONZE_RUN, "silver")
    gold = layers(silver, "gold")
    base = layers(gold, "features")
    with world(rig, PIPELINE_DAG, {"run_id": PIPELINE_RUN, "mode": "real"}) as current:
        require(current.step("bind_code") == "succeeded", "the binding gate failed")
    for dag_id, params in (
        ("silver_transform_dag", {"run_id": silver}),
        ("gold_transform_dag", {"run_id": gold, "silver_snapshot_run": silver}),
        ("features_base_dag", {"run_id": base, GOLD_RUN_PARAMETER: gold}),
    ):
        if base_fails and dag_id == "features_base_dag":
            return gold, base
        with world(rig, dag_id, params) as current:
            current.run_dag(f"{dag_id}.py")
            require(current.results.get("gate") == "accepted", f"{dag_id} did not pass: {current.results}")
    return gold, base


def model_run(base: str, model: str) -> str:
    return str(importlib.import_module("orchestration.training_contract").model_features_run_id(base, model))


def drift_run_of(features_run: str) -> str:
    """The drift run that checks one model run's set: derived from that run."""
    return str(importlib.import_module("orchestration.training_contract").model_drift_run_id(features_run))


def training_run_of(drift_run: str, model: str) -> str:
    """The training run that a drift run starts for its model."""
    return str(importlib.import_module("orchestration.training_contract").model_training_run_id(drift_run, model))


def model_chain_passed(rig: Rig, model: str) -> tuple[str, str]:
    """Run the chain through the base DAG and one model's features DAG over the rig, and return the base run and the model run that passed."""
    _, base = base_run_passed(rig)
    run = model_run(base, model)
    with world(rig, f"features_{model}_dag", {"run_id": run, "mode": "real", BASE_RUN_PARAMETER: base}) as current:
        current.run_dag(f"features_{model}_dag.py")
        require(current.results.get("gate") == "accepted", f"features_{model}_dag did not pass: {current.results}")
    return base, run


def model_dags_are_one_chain_each() -> None:
    """Each model DAG is the one-job features chain for its set: one ECS task, every features container told FEATURE_SET=<model> and the base run as the
    producer run, the graph rules accepted, and no asset carried (the base DAG's gate carries the features asset)."""
    graph = importlib.import_module("orchestration.graph")
    rig = Rig()
    _, base = base_run_passed(rig)
    for dag_id, model in MODEL_DAGS.items():
        run = model_run(base, model)
        before = rig.tasks_started()
        with world(rig, dag_id, {"run_id": run, "mode": "real", BASE_RUN_PARAMETER: base}) as current:
            states = current.run_dag(f"{dag_id}.py")
            nodes = {node.task_id: node for node in current.built}
            require(list(nodes) == [*COLLAPSED_TASKS, "trigger_drift"], f"{dag_id} is not preflight, job, evidence, gate and the drift trigger: {list(nodes)}")
            violations = graph.validate_transform_graph(task_graph(current), dag_id)
            require(not violations, f"{dag_id} breaks the graph rules: {violations}")
            require(not any(node.settings.get("outlets") for node in nodes.values()), f"{dag_id} carries an asset: the base DAG's gate carries it")
            failed = {name: current.results[name] for name, state in states.items() if state != "success"}
            require(not failed and current.results["gate"] == "accepted", f"{dag_id} did not pass: {failed}")
        require(rig.tasks_started() == before + 1, f"{dag_id} started {rig.tasks_started() - before} tasks, not one")
        named = {container: values["FEATURE_SET"] for container, values in rig.environment(before).items() if "FEATURE_SET" in values}
        require(set(named) == FEATURE_CONTAINERS and set(named.values()) == {model}, f"{dag_id}'s containers did not all get FEATURE_SET={model}: {named}")
        require(rig.environment(before)["pin"]["INPUT_RUN_ID"] == base, f"{dag_id}'s pin container did not get the base run as its input run")
        require((rig.end(run, f"features_{model}") or {}).get("outcome") == "succeeded", f"{dag_id} left no success record for its run in its own family")
        require(rig.end(run, "features") is None, f"{dag_id} left a record under the base family")
    require((rig.end(base, "features") or {}).get("outcome") == "succeeded", "a model run changed the base run's record")


def model_dag_takes_its_base_run() -> None:
    """A model DAG's form requires the base run it builds from (a run ID, never latest) and a trigger without it is refused before any launch."""
    for dag_id in MODEL_DAGS:
        declared = form_parameter(f"{dag_id}.py", BASE_RUN_PARAMETER)
        require(declared is not None, f"{dag_id} declares no {BASE_RUN_PARAMETER} parameter")
        arguments, settings = declared or ([], {})
        pattern = str(settings.get("pattern", ""))
        require(not arguments and settings.get("type") == "string", f"{dag_id}: the base run must be required, with no default: {declared}")
        require(
            bool(pattern)
            and re.fullmatch(pattern.strip("^$"), FEATURES_RUN) is not None
            and not any(re.search(pattern, bad) for bad in ("latest", "", "x" + FEATURES_RUN)),
            f"{dag_id}: the form's pattern does not accept exactly a run ID: {pattern}",
        )
        rig = Rig()
        with world(rig, dag_id, {"run_id": model_run(OTHER_BASE, MODEL_DAGS[dag_id]), "mode": "real"}) as current:
            error = refuses(FormRefused, partial(current.run_dag, f"{dag_id}.py"))
            require(BASE_RUN_PARAMETER in str(error) and not current.states, f"{dag_id} without a base run was not refused at the form: {error}")
        require(not rig.ecs.calls and not rig.records.calls, f"{dag_id} reached ECS or the launch records without a base run")


def model_dag_needs_the_base_job_to_pass() -> None:
    """A model run launches only when the features job of its base run passed. The gold run passing is not enough, and a run that never ran is refused
    before any ECS call or launch record."""
    rig = Rig()
    gold, base = base_run_passed(rig)
    started = rig.tasks_started()
    run = model_run(base, "m1")
    with world(rig, "features_m1_dag", {"run_id": run, "mode": "real", BASE_RUN_PARAMETER: gold}) as current:
        error = refuses(FormRefused, lambda: current.run_dag("features_m1_dag.py"))
        require(BASE_RUN_PARAMETER in str(error) and not current.states, f"a gold run as the base run was not refused at the form: {error}")
    refused_runs = {"a base run that never ran": OTHER_BASE}
    for label, producer in refused_runs.items():
        with world(rig, "features_m1_dag", {"run_id": run, "mode": "real", BASE_RUN_PARAMETER: producer}) as current:
            states = current.run_dag("features_m1_dag.py")
            refused = [str(result) for result in current.results.values() if "needs the features job" in str(result)]
            require(states.get("gate") == "failed" and bool(refused), f"{label} as the base run was not refused by the preflight: {current.results}")
    require(rig.tasks_started() == started, "a model run with a base run that never passed started a task")


def a_model_run_named_for_another_base_is_refused_before_launch() -> None:
    """A model set's run ID names the base run it builds from. A model run whose ID names one base run while its form names another passed base run as
    ``base_snapshot_run`` is refused by name before any task or launch record, whether the model DAG sends it or it comes as a direct request, so no
    publication can record another base than its run ID names. The same run named for the base it reads still launches."""
    rig = Rig()
    _, base = base_run_passed(rig)
    run = model_run(OTHER_BASE, "m6")
    rig.stage_runs(run)
    named = f"names the base run {OTHER_BASE}"
    started, claims = rig.tasks_started(), len(rig.records.objects)
    with world(rig, "features_m6_dag", {"run_id": run, "mode": "real", BASE_RUN_PARAMETER: base}) as current:
        states = current.run_dag("features_m6_dag.py")
        refused = [str(result) for result in current.results.values() if named in str(result) and base in str(result)]
    require(states.get("gate") == "failed" and bool(refused), f"a model run named for another base was not refused by name: {states} {current.results}")
    request = SubmissionRequest("pin_gold", run, "real", 1, "features_m6_dag", "job", "manual__test", base)
    error = refuses(LaunchRefused, partial(rig.preflight.prepare, request))
    require(named in str(error), f"the direct request of a model run named for another base was refused for another reason: {error}")
    require(rig.tasks_started() == started and len(rig.records.objects) == claims, "a model run named for another base launched or recorded something")
    with world(rig, "features_m6_dag", {"run_id": model_run(base, "m6"), "mode": "real", BASE_RUN_PARAMETER: base}) as current:
        current.run_dag("features_m6_dag.py")
    require(current.results.get("gate") == "accepted" and rig.tasks_started() == started + 1, f"the model run of its own base did not pass: {current.results}")


def model_run_code_is_bound() -> None:
    """The binding gate binds every model run of the chain to the bronze run's staged code, so a model launch fetches that code. A model run no binding gate
    bound has no staged code of its own and is refused before any ECS call."""
    rig = Rig()
    _, base = base_run_passed(rig)
    for model in MODEL_DAGS.values():
        key = RUN_KEY.format(run=model_run(base, model), name="code_run.json")
        require(key in rig.stage.objects and json.loads(rig.stage.objects[key]) == {"code_run": BRONZE_RUN}, f"the {model} run is not bound to the bronze code")
        drift = drift_run_of(model_run(base, model))
        for name, run in (("drift", drift), ("training", training_run_of(drift, model))):
            bound = rig.stage.objects.get(RUN_KEY.format(run=run, name="code_run.json"))
            require(bound is not None and json.loads(bound) == {"code_run": BRONZE_RUN}, f"the {model} {name} run is not bound to the bronze code")
    before = rig.tasks_started()
    with world(rig, "features_m2_dag", {"run_id": model_run(base, "m2"), "mode": "real", BASE_RUN_PARAMETER: base}) as current:
        current.run_dag("features_m2_dag.py")
    require(rig.environment(before)["fetch"]["CODE_RUN_ID"] == BRONZE_RUN, "the model run fetches its own code, not its bronze run's")
    unbound = Rig()
    _, other_base = base_run_passed(unbound)
    started = unbound.tasks_started()
    with world(unbound, "features_m2_dag", {"run_id": model_run(OTHER_BASE, "m2"), "mode": "real", BASE_RUN_PARAMETER: other_base}) as current:
        states = current.run_dag("features_m2_dag.py")
        require(states.get("preflight") == "failed" and states.get("gate") == "failed", f"an unbound model run was not refused: {states} {current.results}")
    require(unbound.tasks_started() == started, "an unbound model run started a task")


def rendered(settings: dict[str, Any], dag_settings: dict[str, Any], base: str) -> dict[str, Any]:
    """The templated fields of a trigger as Airflow renders them: the base DAG's macros and its ``params``."""
    environment = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=True)
    context = {"params": SimpleNamespace(run_id=base, mode="real"), **dag_settings["user_defined_macros"]}
    return {
        "trigger_run_id": environment.from_string(settings["trigger_run_id"]).render(**context),
        "conf": {name: environment.from_string(value).render(**context) for name, value in settings["conf"].items()},
    }


def base_dag_triggers_six_model_dags() -> None:
    """A published base run starts the six model DAGs and none waits: the triggers follow only the gate, name each model's DAG and derived run, pass the
    base run, skip a run that exists and never reset one. A failed base job starts none."""
    rig = Rig()
    gold, base = base_run_passed(rig)
    with world(rig, "features_base_dag", {"run_id": base, GOLD_RUN_PARAMETER: gold}) as current:
        states = current.run_dag("features_base_dag.py")
        nodes = {node.task_id: node for node in current.built}
        triggers = {name: node for name, node in nodes.items() if name.startswith("trigger_")}
        require(set(triggers) == {f"trigger_{model}" for model in MODEL_DAGS.values()}, f"the base DAG's triggers are {sorted(triggers)}")
        for model in MODEL_DAGS.values():
            node = triggers[f"trigger_{model}"]
            require([before.task_id for before in node.upstream] == ["gate"], f"trigger_{model} does not follow only the gate")
            require(node.settings["trigger_dag_id"] == f"features_{model}_dag", f"trigger_{model} starts {node.settings['trigger_dag_id']}")
            require(node.settings["wait_for_completion"] is False, f"trigger_{model} waits for its DAG: one model's failure must not stop the base DAG")
            require(node.settings["skip_when_already_exists"] is True and node.settings["reset_dag_run"] is False, f"trigger_{model} may restart a run")
            sent = rendered(node.settings, current.dag_settings, base)
            require(
                sent["conf"] == {"run_id": model_run(base, model), "mode": "real", BASE_RUN_PARAMETER: base},
                f"trigger_{model} sends {sent['conf']}",
            )
            require(
                sent["trigger_run_id"] == model_run(base, model) == sent["conf"]["run_id"],
                f"trigger_{model}'s run id is {sent['trigger_run_id']}",
            )
            require(states[f"trigger_{model}"] == "success", f"trigger_{model} did not run after a passed base run: {states}")
    failed = Rig()
    gold, base = base_run_passed(failed, base_fails=True)
    failed.ecs.plan = {"validate": 3}
    with world(failed, "features_base_dag", {"run_id": base, GOLD_RUN_PARAMETER: gold}) as current:
        states = current.run_dag("features_base_dag.py")
        require(states.get("gate") == "failed", f"the base DAG did not fail with its job: {states}")
        started = [name for name, state in states.items() if name.startswith("trigger_") and state != "upstream_failed"]
        require(not started, f"a failed base run still started model DAGs: {started}")


def one_model_failure_stops_only_its_dag() -> None:
    """A model DAG that fails fails only its own run: its gate fails and its job is not launched again, while the other five model runs and the base run
    keep their success records."""
    rig = Rig()
    _, base = base_run_passed(rig)
    outcomes: dict[str, str] = {}
    drift_checks: dict[str, str] = {}
    for dag_id, model in MODEL_DAGS.items():
        run = model_run(base, model)
        rig.ecs.plan = {"validate": 3} if model == "m3" else {}
        with world(rig, dag_id, {"run_id": run, "mode": "real", BASE_RUN_PARAMETER: base}) as current:
            states = current.run_dag(f"{dag_id}.py")
            outcomes[model], drift_checks[model] = states["gate"], states["trigger_drift"]
    require(outcomes == {model: ("failed" if model == "m3" else "success") for model in MODEL_DAGS.values()}, f"the gates ended {outcomes}")
    require(
        drift_checks == {model: ("upstream_failed" if model == "m3" else "success") for model in MODEL_DAGS.values()},
        f"a failed model run still started its drift check, or a passed one did not: {drift_checks}",
    )
    ends = {model: (rig.end(model_run(base, model), f"features_{model}") or {}).get("outcome") for model in MODEL_DAGS.values()}
    require(ends == {model: ("failed" if model == "m3" else "succeeded") for model in MODEL_DAGS.values()}, f"the launch records are {ends}")
    require((rig.end(base, "features") or {}).get("outcome") == "succeeded", "a failed model run changed the base run's record")
    streams = {call["logStreamName"] for call in rig.logs.calls}
    require(
        bool(streams) and all(name.startswith("features/") for name in streams),
        f"a failed set reads the log streams {sorted(streams)}: the containers log under the stream prefix features, the family's layer",
    )


def model_dags_share_the_host_pool() -> None:
    """Every model DAG's job task takes the host jobs pool where the deployment names it, with the slots of its share of the host; no other
    task of the DAG takes it."""
    rig = Rig()
    _, base = base_run_passed(rig)
    for dag_id in MODEL_DAGS:
        with (
            world(rig, dag_id, {"run_id": model_run(base, MODEL_DAGS[dag_id]), "mode": "real", BASE_RUN_PARAMETER: base}) as current,
            mock.patch.dict("os.environ", {"HAI_LAUNCH_POOL": "host_jobs"}),
        ):
            current.run_dag(f"{dag_id}.py")
            pools = {node.task_id: node.settings.get("pool") for node in current.built}
            require(
                pools == {"preflight": None, "job": "host_jobs", "evidence": None, "gate": None, "trigger_drift": None},
                f"{dag_id}'s tasks take the pools {pools}",
            )


# The model sets' reservations (at least the measured peak / 0.80, rounded up to 64 MiB; peaks of the Nov 13 and Nov 28 runs, scratch
# peaked at 413 MiB). m2 and m4 peaked at 8976 MiB in the feast phase. The others keep 4096 MiB: the margin alone gives less than the 3328 MiB that the
# engine floor of a features phase beside its guard needs (``every_reservation_leaves_its_engines_room``).
SET_SIZES = {
    "m1": {"cpu_units": 512, "memory_mib": 4096, "scratch_gib": 2},
    "m2": {"cpu_units": 1024, "memory_mib": 11264, "scratch_gib": 2},
    "m3": {"cpu_units": 512, "memory_mib": 4096, "scratch_gib": 2},
    "m4": {"cpu_units": 1024, "memory_mib": 11264, "scratch_gib": 2},
    "m5": {"cpu_units": 512, "memory_mib": 4096, "scratch_gib": 2},
    "m6": {"cpu_units": 512, "memory_mib": 4096, "scratch_gib": 2},
}
# The six trainings are host families of their own: m3 (Mixed effects) keeps the family ``train`` and the others are like it. m4 (Gradient boosting) takes
# 2048 of the 3072 job CPU units, so that one of the others (1024 units) runs beside it. m1 takes the training slot of 6528 MiB: its own peak / 0.80
# (2752 MiB) is below the engine floor of a training phase, and in the queue slot a larger reservation costs no pool slots.
TRAINING_SIZES = {
    "m1": {"cpu_units": 1024, "memory_mib": 6528, "scratch_gib": 50},
    "m2": {"cpu_units": 1024, "memory_mib": 6528, "scratch_gib": 50},
    "m3": {"cpu_units": 3072, "memory_mib": 21120, "scratch_gib": 50},
    "m4": {"cpu_units": 2048, "memory_mib": 6528, "scratch_gib": 50},
    "m5": {"cpu_units": 1024, "memory_mib": 6528, "scratch_gib": 50},
    "m6": {"cpu_units": 1024, "memory_mib": 6528, "scratch_gib": 50},
}
TRAINING_FAMILIES = {model: "train" if model == "m3" else f"train_{model}" for model in TRAINING_SIZES}
# The smaller jobs keep their own sizes, so they share the host with the model sets: the Nov 28 peaks / 0.80 for drift, serve and
# metadata; promote keeps 4096 MiB (its phases derive their limits, and the engine floor needs 3072 MiB); the publisher, the bronze stage job and the
# source_objects job have no measured host peak, so they keep their sizes.
OWN_SIZES = {
    "drift": {"cpu_units": 2048, "memory_mib": 3072, "scratch_gib": 30},
    "promote": {"cpu_units": 1024, "memory_mib": 4096, "scratch_gib": 21},
    "serve": {"cpu_units": 1024, "memory_mib": 192, "scratch_gib": 21},
    "metadata": {"cpu_units": 1024, "memory_mib": 1472, "scratch_gib": 1},
    "publisher": {"cpu_units": 2048, "memory_mib": 8192, "scratch_gib": 30},
    "bronze_stage": {"cpu_units": 512, "memory_mib": 2048, "scratch_gib": 4},
    "source_objects": {"cpu_units": 1024, "memory_mib": 4096, "scratch_gib": 4},
}
# The largest measured memory peak of each family, MiB: the features sets (Nov 13 and Nov 28), each training's largest step (Nov 28) and the Nov 28 peaks of
# drift (check), metadata, promote and serve.
SET_PEAKS_MIB = {"m1": 1348, "m2": 8976, "m3": 1844, "m4": 8969, "m5": 1613, "m6": 2215}
TRAINING_PEAKS_MIB = {"m1": 2169, "m2": 5074, "m3": 16849, "m4": 5083, "m5": 5144, "m6": 5205}
MEASURED_PEAKS_MIB = {
    **{f"features_{model}": peak for model, peak in SET_PEAKS_MIB.items()},
    **{TRAINING_FAMILIES[model]: peak for model, peak in TRAINING_PEAKS_MIB.items()},
    "drift": 896,
    "metadata": 1133,
    "promote": 187,
    "serve": 132,
}
# The capacity of the r7g.xlarge host as the services stack computes it: 4096 CPU units less the services' 1024 leave 3072 for jobs; 32768 MiB usable less
# the 2048 system reserve and the 9104 service reservations (every service on, the optional ones included) leave the 21616 MiB job cap (22144 with only
# the default services). A pool slot is 64 CPU units, so the pool has 48 slots.
POOL_SLOTS = 48
POOL_ENVIRONMENT = {
    "HAI_LAUNCH_POOL": "host_jobs",
    "HAI_LAUNCH_POOL_SLOTS": str(POOL_SLOTS),
    "HAI_LAUNCH_POOL_SLOT_CPU_UNITS": "64",
    "HAI_LAUNCH_HOST_JOB_CAP_MIB": "21616",
}
JOB_CAPS_MIB = (21616, 22144)
# The pool weights of a large and a small model set at each job cap: the larger of their CPU slots and their memory slots, rounded up.
SET_POOL_WEIGHTS = {21616: (26, 10), 22144: (25, 9)}
JOB_ROOM_CPU = 3072
JOB_ROOM_MIB = 21616


def margin_reservation(peak_mib: int) -> int:
    """The smallest reservation the 80% rule allows for a measured peak: the peak / 0.80, rounded up to 64 MiB."""
    return -(-peak_mib * 5 // 4 // 64) * 64


def every_reservation_keeps_the_80_percent_margin() -> None:
    """Every family with a measured host peak reserves at least its peak / 0.80, rounded up to 64 MiB, and the table states that rule."""
    _, host = importlib.import_module("orchestration.ecs_preflight").load_tables(ROOT)
    for family, peak in MEASURED_PEAKS_MIB.items():
        need = host["jobs"][family]["memory_mib"]
        require(need >= margin_reservation(peak), f"{family} memory_mib is below its measured peak / 0.80")
    note = str(host.get("reserve_note", ""))
    require("owner B, Nov 30 2026" in note and "0.80" in note, "the host table does not state the 80% rule of Nov 30 2026")
    require("Nov 13 2026): a reservation is at least the peak divided by 0.7" not in note, "the host table still states the 70% rule")


def every_reservation_leaves_its_engines_room() -> None:
    """Each job phase that derives its engine limits (``task_capacity``) must pass the engine floor with its family's reservation: the layer phases run
    beside their guard, the training and promotion phases alone. A training also gets one thread for each of its CPUs, as its CPU split assumes."""
    capacity = importlib.import_module("scripts.lakehouse.task_capacity")
    _, host = importlib.import_module("orchestration.ecs_preflight").load_tables(ROOT)

    def derived(family: str, siblings: int, profile: str) -> Any:
        need = host["jobs"][family]
        found = capacity.Capacity(need["memory_mib"] * 2**20, "table", max(1, need["cpu_units"] // 1024), "table", siblings, "table", None)
        try:
            return capacity.derive(found, profile)
        except capacity.CapacityError:
            raise AssertionError(f"{family} memory_mib is refused under the {profile} profile") from None

    for family in ("silver", "gold", "features", *(f"features_{model}" for model in SET_SIZES)):
        derived(family, 1, "default")
    for family in ("features", *(f"features_{model}" for model in SET_SIZES)):
        derived(family, 1, "features_build")
    derived("bronze", 0, "default")
    derived("promote", 0, "default")
    derived("drift", 0, "default")
    for model, family in TRAINING_FAMILIES.items():
        threads = derived(family, 0, "training").threads
        require(threads == host["jobs"][family]["cpu_units"] // 1024, f"{model} does not get one training thread for each CPU of {family} cpu_units")


def host_table_refuses_a_row_below_the_engine_floor() -> None:
    """The loader refuses a family whose phases derive their engine limits (``task_capacity``) when its reservation leaves the engines less than the floor,
    so a row like the drift row of Dec 4 2026 (1,152 MiB, every drift phase refused in the live run) never reaches a task definition. A family whose phases
    derive no limits (serve, metadata, the publisher and the bronze stage job) keeps its small size. A layer family (silver, gold, features and the model
    sets) also leaves room for its guard container, so 3,072 MiB is refused there and 3,328 MiB is the smallest size accepted."""
    preflight = importlib.import_module("orchestration.ecs_preflight")
    capacity = importlib.import_module("scripts.lakehouse.task_capacity")
    copied = (preflight.ENGINE_FLOOR_MIB, preflight.HEADROOM_FLOOR_MIB, preflight.HEADROOM_PERCENT, preflight.SIBLING_RESERVE_MIB)
    require(
        copied
        == (
            capacity.ENGINE_FLOOR // capacity.MIB,
            capacity.HEADROOM_FLOOR // capacity.MIB,
            capacity.HEADROOM_PERCENT,
            capacity.SIBLING_RESERVE // capacity.MIB,
        ),
        f"the engine floor that ecs_preflight copies {copied} differs from task_capacity",
    )
    floor_mib = (capacity.ENGINE_FLOOR + capacity.HEADROOM_FLOOR) // capacity.MIB
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        shutil.copytree(ROOT / "config" / "orchestration", root / "config" / "orchestration")
        host_file = root / preflight.HOST_FILE
        original = json.loads(host_file.read_text())
        guarded_mib = floor_mib + capacity.SIBLING_RESERVE // capacity.MIB
        refused = (("drift", 1152), ("promote", floor_mib - 64), ("source_objects", 2048), ("train_m1", floor_mib - 64), ("features_m1", guarded_mib - 64))
        for family, mib in refused:
            changed = json.loads(json.dumps(original))
            changed["jobs"][family]["memory_mib"] = mib
            host_file.write_text(json.dumps(changed))
            try:
                preflight.load_tables(root)
            except preflight.LaunchRefused as refusal:
                require(
                    family in str(refusal) and "engine" in str(refusal),
                    f"the refusal of the {family} row does not name the family and the engine floor: {refusal}",
                )
            else:
                raise AssertionError(f"the loader accepted {mib} MiB for {family}, which leaves its engines less than the floor")
        for family, mib in (("drift", floor_mib), ("promote", floor_mib), ("source_objects", floor_mib), ("features_m1", guarded_mib)):
            changed = json.loads(json.dumps(original))
            changed["jobs"][family]["memory_mib"] = mib
            host_file.write_text(json.dumps(changed))
            preflight.load_tables(root)
        host_file.write_text(json.dumps(original))
        preflight.load_tables(root)


# How long one set's job ran on the host, in minutes: the gaps between the task start times of the one-at-a-time run 20261113T192848Z-* (describe.json of
# evidence_run_m<n>_20261113T195509Z), which include the launch. The run of m6 has no recorded start of a successor, so m6 takes the small-set value.
SET_MINUTES = {"m1": 3.4, "m2": 4.9, "m3": 3.6, "m4": 4.9, "m5": 3.5, "m6": 3.5}
# The six sets must finish within the two large runs end to end: the 9.8 minutes of m2 then m4 (owner, Nov 13 2026: "finished in about 10 minutes").
TWO_WAVE_MINUTES = 9.8


def model_sets_have_their_own_families() -> None:
    """Each model set is a host family of its own, like the features job, so its launch records, scratch folder and task definition are its own and the family
    gate lets the six run beside each other. The set families reserve their measured size; the base and every other family reserve the whole job room."""
    table, host = importlib.import_module("orchestration.ecs_preflight").load_tables(ROOT)
    require(host["dags"]["features_base_dag"] == "features", f"the base DAG names {host['dags']['features_base_dag']}")
    for dag_id, model in MODEL_DAGS.items():
        family = f"features_{model}"
        require(host["dags"][dag_id] == family, f"{dag_id} names the family {host['dags'][dag_id]}, not {family}")
        require(table["jobs"][family] == table["jobs"]["features"], f"the {family} row is not the features row")
        require(
            re.search(r"max_active_runs\s*=\s*1\b", (ROOT / "dags" / f"{dag_id}.py").read_text()) is not None,
            f"{dag_id} may run twice at once: the pool no longer keeps two runs of one set apart, so the DAG allows one active run",
        )
        need = host["jobs"][family]
        size = SET_SIZES[model]
        require({key: need.get(key) for key in size} == size and need.get("reserve") is True, f"{family} does not reserve its own size: {need}")
    require(
        {name for name, need in host["jobs"].items() if need.get("reserve")}
        == {f"features_{model}" for model in SET_SIZES} | set(OWN_SIZES) | set(TRAINING_FAMILIES.values()),
        "the families that reserve less than the job room are not the model sets, the trainings and the smaller jobs",
    )
    for name, size in OWN_SIZES.items():
        require({key: host["jobs"][name].get(key) for key in size} == size, f"{name} does not keep its own size: {host['jobs'][name]}")
    require(table["steps"]["pin_gold"] == "features", "the step table must keep naming the base family; the DAG picks the set family")
    note = str(host.get("reserve_note", ""))
    require(
        "waves" in note and "expected, not a failure" in note,
        "the host table does not say that the six model sets run in bounded waves and that this is expected (owner A, Nov 13 2026)",
    )
    require(
        "host_jobs.json" in (ROOT / "infra/jobs/host_sets.tf").read_text() and 'variable "' not in (ROOT / "infra/jobs/host_sets.tf").read_text(),
        "infra/jobs/host_sets.tf must read the model set sizes from the host table, with no copy of them",
    )


def model_sets_launch_in_their_own_task_definitions() -> None:
    """Each model run sends RunTask for the host definition of its own family and starts exactly one task there."""
    rig = Rig()
    _, base = base_run_passed(rig)
    for dag_id, model in MODEL_DAGS.items():
        before = len(rig.ecs.sent)
        with world(rig, dag_id, {"run_id": model_run(base, model), "mode": "real", BASE_RUN_PARAMETER: base}) as current:
            current.run_dag(f"{dag_id}.py")
        sent = rig.ecs.sent[before:]
        require(len(sent) == 1 and sent[0].rsplit("/", 1)[-1].rsplit(":", 1)[0] == f"example_job_features_{model}_host_dev", f"{dag_id} sent {sent}")
        claim = rig.launcher.store.run_record(model_run(base, model), f"features_{model}", "claim")
        need = (claim or {}).get("need")
        size = SET_SIZES[model]
        require(
            need == {"cpu_units": size["cpu_units"], "memory_mib": size["memory_mib"], "scratch_bytes": size["scratch_gib"] * 2**30},
            f"the claim of {dag_id} asks the host for {need}, not its own reservation",
        )
    base_need = ((rig.launcher.store.run_record(base, "features", "claim") or {}).get("need")) or {}
    require(
        base_need.get("cpu_units") == 3072 and base_need.get("memory_mib") == JOB_MEMORY,
        f"the features base claim asks the host for {base_need}, not the whole job room (3072 units and {JOB_MEMORY} MiB)",
    )


def pool_makespan(order: tuple[str, ...], weights: dict[str, int], priorities: dict[str, int]) -> float:
    """The minutes the six sets take in a pool of ``POOL_SLOTS`` slots when their job tasks arrive in ``order``: the scheduler walks the waiting tasks by
    descending priority weight, then by arrival, and starts each one that fits; a task that does not fit is skipped and a smaller one behind it can start
    (scheduler_job_runner.py of apache-airflow-core 3.4.1, ``_executable_task_instances_to_queued``)."""
    waiting = sorted(order, key=lambda model: (-priorities[model], order.index(model)))
    running: dict[str, float] = {}
    now = 0.0
    while waiting or running:
        used = sum(weights[model] for model in running)
        for model in list(waiting):
            if used + weights[model] <= POOL_SLOTS:
                running[model] = now + SET_MINUTES[model]
                used += weights[model]
                waiting.remove(model)
        first = min(running, key=lambda model: running[model])
        now = running.pop(first)
    return now


def six_model_sets_fit_the_host_in_two_waves() -> None:
    """The set reservations in waves: all six together do not fit the job room (the large m2 and m4 hold 11264 MiB each), but at each job cap the pool lets one
    large and two small sets run together and never two large ones, and the large sets have the higher priority weight, so the six finish in two waves
    whatever order their tasks arrive in; a full-size job takes every slot so it waits for the sets and they wait for it."""
    with world(Rig(), "silver_transform_dag", SILVER) as current:
        runtime = current.runtime
    _, host = importlib.import_module("orchestration.ecs_preflight").load_tables(ROOT)
    sets = {model: host["jobs"][f"features_{model}"] for model in MODEL_DAGS.values()}
    for cap in JOB_CAPS_MIB:
        with mock.patch.dict("os.environ", {**POOL_ENVIRONMENT, "HAI_LAUNCH_HOST_JOB_CAP_MIB": str(cap)}, clear=True):
            weights = {model: runtime.pool_slots_of(f"features_{model}") for model in sets}
            priorities = {model: runtime.pool_settings(f"features_{model}")["priority_weight"] for model in sets}
            full = runtime.pool_slots_of(None)
        large, small = SET_POOL_WEIGHTS[cap]
        require(
            weights == {model: large if model in ("m2", "m4") else small for model in sets},
            f"at {cap} MiB the pool weights are {weights} and {full}",
        )
        require(full == POOL_SLOTS, f"at {cap} MiB a whole-room job takes {full} slots")
        require(
            sum(weights.values()) > POOL_SLOTS and full + min(weights.values()) > POOL_SLOTS,
            f"at {cap} MiB the pool lets a full-size job run beside a set, or all six sets at once",
        )
        require(weights["m2"] + weights["m1"] + weights["m3"] <= POOL_SLOTS, f"at {cap} MiB one large and two small sets do not fit the pool: {weights}")
        require(weights["m2"] + weights["m4"] > POOL_SLOTS, f"at {cap} MiB the two large sets fit the pool together: {weights}")
        for model, need in sets.items():
            require(weights[model] * cap // POOL_SLOTS >= need["memory_mib"], f"at {cap} MiB the {model} weight covers less memory than the set reserves")
            require(weights[model] * JOB_ROOM_CPU // POOL_SLOTS >= need["cpu_units"], f"the {model} weight covers less CPU than the set reserves")
        require(
            max(priorities[model] for model in ("m1", "m3", "m5", "m6")) < min(priorities["m2"], priorities["m4"]),
            f"the large sets do not outrank the small ones: {priorities}",
        )
        slowest = max(pool_makespan(order, weights, priorities) for order in itertools.permutations(sets))
        require(
            slowest <= TWO_WAVE_MINUTES + 0.05,
            f"at {cap} MiB some arrival order takes {slowest:.1f} minutes, above the two waves of {TWO_WAVE_MINUTES} minutes",
        )
        no_priority = {model: 0 for model in sets}
        require(
            max(pool_makespan(order, weights, no_priority) for order in itertools.permutations(sets)) > TWO_WAVE_MINUTES + 0.05,
            f"at {cap} MiB the arrival order alone already gives two waves, so the priority weight proves nothing",
        )
    with mock.patch.dict("os.environ", {"HAI_LAUNCH_POOL": "host_jobs"}, clear=True):
        require(runtime.pool_slots_of("features_m1") == 1, "a deployment with no slot setting must keep the one-slot pool")
        require("priority_weight" not in runtime.pool_settings("features_m1"), "a deployment with no slot setting gives no priority weight")


WEIGHTS = {
    **{f"features_{model}_dag.py": (26 if model in ("m2", "m4") else 10) for model in ("m1", "m2", "m3", "m4", "m5", "m6")},
    "model_promotion_dag.py": 16,  # 1,024 units: 16 slots of 64
    "serving_deploy_dag.py": 16,
}


def model_jobs_weigh_their_pool_slots() -> None:
    """With the deployment's slot settings, the job task of a model DAG takes the slots of its set (ten, or twenty-six for m2 and m4) and the same number
    as its priority weight, so the large sets come first. The job task of every other host DAG takes the slots of its share and no priority weight, and no
    other task takes slots. Without the settings no task names slots."""
    rig = Rig()
    with world(rig, "silver_transform_dag", SILVER) as current:
        runtime = current.runtime
        built: list[Operator] = []

        def task(**settings: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
            def decorate(function: Callable[..., Any]) -> Callable[..., Any]:
                def call() -> SimpleNamespace:
                    node = Operator(**settings)
                    built.append(node)
                    return SimpleNamespace(operator=node)

                return call

            return decorate

        for environment, expected in ((POOL_ENVIRONMENT, True), ({"HAI_LAUNCH_POOL": "host_jobs"}, False)):
            for dag_file in (*COLLAPSED_FILES, *(f"{dag_id}.py" for dag_id in MODEL_DAGS)):
                built.clear()
                with (
                    mock.patch.dict("os.environ", environment, clear=True),
                    mock.patch.object(sys.modules["airflow.sdk"], "task", task),
                    mock.patch.object(runtime, "task", task),
                ):
                    runpy.run_path(str(ROOT / "dags" / dag_file))
                slots = {node.task_id: node.settings.get("pool_slots") for node in built}
                want = {"job": (WEIGHTS.get(dag_file, POOL_SLOTS))} if expected else {}
                if expected and dag_file == "model_promotion_dag.py":
                    want["stable_deploy"] = WEIGHTS["serving_deploy_dag.py"]  # the second job of the DAG is the serve job
                require(
                    {name: value for name, value in slots.items() if value is not None} == want,
                    f"{dag_file} with {'' if expected else 'no '}slot settings has the pool slots {slots}, expected {want}",
                )
                priorities = {node.task_id: node.settings.get("priority_weight") for node in built if node.settings.get("priority_weight") is not None}
                wanted = {"job": WEIGHTS[dag_file]} if expected and dag_file.startswith("features_m") else {}
                require(
                    priorities == wanted,
                    f"{dag_file} has the priority weights {priorities}, expected {wanted}: only a model set takes its slots as its priority",
                )


# The launch task of each training slot: m3 alone with the whole room, m4 in the long slot and the other four one after another in the queue slot. A launch
# task takes the pool slots of its slot's family (the same number as its priority weight, so m3 starts first and then m4) and runs once at a time.
TRAINING_LAUNCHES = {"launch_alone": ("m3",), "launch_long": ("m4",), "launch_queue": ("m1", "m2", "m5", "m6")}
LAUNCH_OF = {model: name for name, models in TRAINING_LAUNCHES.items() for model in models}
LAUNCH_WEIGHTS = {"launch_alone": 48, "launch_long": 32, "launch_queue": 16}
# The minutes of each training run on Nov 28 2026 (chain 4367119d, Airflow DagRun lines) less its wait before prepare: m1 36.3 - 14.7, m2 30.8 - 0.3,
# m3 26.9 - 0.3, m4 136.0 - 0.3, m5 18.1 - 0.4 and m6 15.5 - 2.4. The chain ran them one after another in 265.3 minutes. The times were measured with
# three CPUs for each training, so they are not a measurement of the CPU split.
TRAINING_MINUTES = {"m1": 21.6, "m2": 30.5, "m3": 26.6, "m4": 135.7, "m5": 17.7, "m6": 13.1}
SERIAL_CHAIN_MINUTES = 265.3
TWO_SLOT_MINUTES = TRAINING_MINUTES["m3"] + TRAINING_MINUTES["m4"]  # m3 alone, then m4, with the other four beside it one after another


def training_params(model: str, run: str | None = None) -> dict[str, Any]:
    return {**TRAIN_PARAMS, "model": model, **({} if run is None else {"run_id": run})}


def trainings_launch_in_their_own_families() -> None:
    """Each training run chooses the launch task of its model's slot and skips the other two, sends one task for the host definition of its model's own family
    (m3 keeps the family train) with that family's reservation, and its later steps join that launch; the graph rules accept the DAG."""
    for model, family in TRAINING_FAMILIES.items():
        rig = Rig()
        run = str(TRAIN_PARAMS["run_id"])
        with world(rig, "training_dag", training_params(model)) as current:
            states = current.run_dag("training_dag.py")
            require(states.pop("start_metadata") == "skipped", f"{model}: a run with no base run started the catalog")
            skipped = {name for name, state in states.items() if state == "skipped"}
            require(skipped == set(TRAINING_LAUNCHES) - {LAUNCH_OF[model]}, f"{model} skipped {sorted(skipped)}")
            failed = {name: current.results.get(name) for name, state in states.items() if state not in ("success", "skipped")}
            require(not failed and current.results["release_run"] == "released", f"{model} did not finish: {failed}")
            violations = graph.validate_transform_graph(task_graph(current), "training_dag")
            require(not violations, f"training_dag breaks the graph rules: {violations}")
        require(len(rig.ecs.sent) == 1, f"{model} sent {len(rig.ecs.sent)} tasks, not one")
        sent = rig.ecs.sent[0].rsplit("/", 1)[-1].rsplit(":", 1)[0]
        require(sent == f"example_job_{family}_host_dev", f"{model} sent {sent}, not the definition of {family}")
        claim = rig.launcher.store.run_record(run, family, "claim") or {}
        size = TRAINING_SIZES[model]
        want = {"cpu_units": size["cpu_units"], "memory_mib": size["memory_mib"], "scratch_bytes": size["scratch_gib"] * 2**30}
        require(claim.get("need") == want, f"{model}'s claim does not ask the host for the cpu_units, memory_mib and scratch of {family}")
        require((rig.end(run, family) or {}).get("outcome") == "succeeded", f"{model} left no success record in {family}")
        require(family == "train" or rig.end(run, "train") is None, f"{model} left a record under the train family")


def a_failed_training_launch_fails_the_run() -> None:
    """A launch whose job fails leaves the join step upstream_failed, so the gate rejects the run, and no other launch task or step starts a second task."""
    rig = Rig()
    rig.ecs.plan = {"train": 1}
    with world(rig, "training_dag", training_params("m5")) as current:
        states = current.run_dag("training_dag.py")
    require(states["launch_queue"] == "failed" and states["guard"] == "upstream_failed", f"the failed launch did not stop the chain: {states}")
    require(states["final_gate"] == "success" and current.results["final_gate"] == "rejected", f"the gate did not reject: {current.results}")
    require(states["release_run"] == "failed" and states["extract"] == "upstream_failed", f"a later step ran: {states}")
    require(rig.tasks_started() == 1, f"a failed training started {rig.tasks_started()} tasks")


def training_launches_take_the_pool() -> None:
    """With the deployment's slot settings only the three launch tasks take the host pool, with their slot's weight as pool slots and priority weight, and each
    runs one at a time across runs; every other training task stays out of the pool, so a finished launch's later steps never wait behind another training.
    Sixteen training runs may be active at once. Without slot settings the launch tasks still take the pool and run one at a time."""
    for environment, weighted in ((POOL_ENVIRONMENT, True), ({"HAI_LAUNCH_POOL": "host_jobs"}, False)):
        rig = Rig()
        with world(rig, "training_dag", training_params("m4")) as current, mock.patch.dict("os.environ", environment, clear=True):
            current.run_dag("training_dag.py")
            pooled = {node.task_id: node.settings.get("pool") for node in current.built if node.settings.get("pool") is not None}
            require(pooled == dict.fromkeys(TRAINING_LAUNCHES, "host_jobs"), f"the training tasks in the pool are {pooled}")
            for key in ("pool_slots", "priority_weight"):
                found = {node.task_id: node.settings.get(key) for node in current.built if node.settings.get(key) is not None}
                require(found == (LAUNCH_WEIGHTS if weighted else {}), f"the {key} of the training tasks are {found}")
            once = {node.task_id: node.settings.get("max_active_tis_per_dag") for node in current.built if "max_active_tis_per_dag" in node.settings}
            require(once == dict.fromkeys(TRAINING_LAUNCHES, 1), f"the launch tasks do not run one at a time: {once}")
            require(
                current.dag_settings.get("max_active_runs") == 16,
                "training_dag does not admit 16 runs: the waits of two bases' runs must not keep one base's m3 (Mixed effects) run queued",
            )


# The wait task of a training run and the base run of the simulated model set, with m3 (Mixed effects)'s own route on it.
WAIT_TASK = "await_alone"
SIM_BASE = "features_b45e0007"
Eligible = Callable[[str, Mapping[str, tuple[float, float]], float], bool]


def training_schedule(arrivals: Mapping[str, float], limits: Mapping[str, int], eligible: Eligible) -> dict[str, tuple[float, float]]:
    """The start and end minute of each training in a pool of ``POOL_SLOTS`` slots: at every arrival or end the scheduler walks the waiting launch tasks that
    ``eligible`` lets go (the wait of the run) by descending priority weight, then by arrival, and starts each one that fits the free slots and whose launch
    task is not at its ``max_active_tis_per_dag`` limit; a task that does not fit is skipped and one behind it can start (scheduler_job_runner.py of
    apache-airflow-core 3.4.1, ``_executable_task_instances_to_queued``)."""
    waiting = dict(arrivals)
    running: dict[str, float] = {}
    found: dict[str, tuple[float, float]] = {}
    now = min(arrivals.values())
    while waiting or running:
        ready = sorted(
            (model for model, at in waiting.items() if at <= now and eligible(model, found, now)),
            key=lambda item: (-LAUNCH_WEIGHTS[LAUNCH_OF[item]], waiting[item]),
        )
        for model in ready:
            used = sum(LAUNCH_WEIGHTS[LAUNCH_OF[other]] for other in running)
            same = sum(LAUNCH_OF[other] == LAUNCH_OF[model] for other in running)
            if used + LAUNCH_WEIGHTS[LAUNCH_OF[model]] <= POOL_SLOTS and same < limits[LAUNCH_OF[model]]:
                running[model] = now + TRAINING_MINUTES[model]
                found[model] = (now, running[model])
                del waiting[model]
        events = [*running.values(), *(at for at in waiting.values() if at > now)]
        if not events:
            break
        now = min(events)
        for model in [model for model, end in running.items() if end <= now]:
            del running[model]
    require(set(found) == set(arrivals), f"some trainings never started: {sorted(set(arrivals) - set(found))}")
    return found


def sim_run_ids(model: str) -> tuple[str, str, str]:
    """The features, drift and training run IDs of ``model``'s route on the simulated base."""
    features = training_contract.model_features_run_id(SIM_BASE, model)
    drift = training_contract.model_drift_run_id(features)
    return features, drift, training_contract.model_training_run_id(drift, model)


def sim_params(model: str, trigger: str | None = None) -> dict[str, Any]:
    """The settings of the training run that the drift route of ``model`` starts on the simulated base."""
    features, drift, training = sim_run_ids(model)
    return {**training_params(model, training), "features_run": features, "base_run": SIM_BASE, "trigger": trigger or f"drift:{drift}"}


def m3_route_api(arrival: float | None, skipped: bool, now: float, finished: bool, appears: float = 0.0, by_another: bool = False) -> dict[str, Any]:
    """The Airflow reads of m3's route at minute ``now``, by the name of the reader: no run at all when m3 is not selected, else the features base run with its
    m3 trigger task open until m3's features run appears at minute ``appears``, that features run passed, its drift run deciding until m3's training run arrives
    (or deciding for no training when ``skipped``) and its training run's launch task running until m3 finished. With ``by_another`` m3's drift run waited for
    the check of m2, whose drift run decides until its trigger starts m3's training run."""
    features, drift, training = sim_run_ids("m3")
    asker = sim_run_ids("m2")[1]
    selected = skipped or arrival is not None
    arrived = arrival is not None and now >= arrival
    visible = selected and now >= appears

    def dag_run(dag_id: str, run_id: str) -> dict[str, Any] | None:
        if selected and (dag_id, run_id) == ("features_base_dag", SIM_BASE):
            return {"state": "running"}
        if visible and (dag_id, run_id) == ("features_m3_dag", features):
            return {"state": "success"}
        if selected and (dag_id, run_id) == ("drift_monitoring_dag", drift):
            return {"state": "success" if skipped or arrived or by_another else "running"}
        if by_another and (dag_id, run_id) == ("drift_monitoring_dag", asker):
            return {"state": "success" if arrived else "running"}
        if arrived and (dag_id, run_id) == ("training_dag", training):
            return {"state": "success" if finished else "running"}
        return None

    def task_outcome(dag_id: str, run_id: str, task_id: str) -> str | None:
        if selected and (dag_id, run_id, task_id) == ("features_base_dag", SIM_BASE, "trigger_m3"):
            return "success" if visible else "running"
        if (dag_id, run_id, task_id) == ("drift_monitoring_dag", drift, "trigger_training"):
            return "skipped" if skipped or by_another else "success" if arrived else "running"
        if by_another and (dag_id, run_id, task_id) == ("drift_monitoring_dag", asker, "trigger_training"):
            return "success" if arrived else "running"
        if (dag_id, run_id, task_id) == ("training_dag", training, "launch_alone") and arrived:
            return "success" if finished else "running"
        return None

    def drift_decision(drift_run: str) -> dict[str, Any]:
        require(drift_run == drift and (skipped or by_another), f"the decision of {drift_run} was read although its trigger was not skipped")
        return {"outcome": "waited" if by_another else "decided", "requests": 0, "quiet": not by_another}

    return {"dag_run": dag_run, "task_outcome": task_outcome, "drift_decision": drift_decision}


def dag_wait(current: World, arrival: float | None, skipped: bool = False, appears: float = 0.0, by_another: bool = False) -> Eligible:
    """Whether the training DAG's wait lets ``model``'s run go on at a minute, as its sensor callable answers over m3's route at that minute. A DAG that has no
    wait task lets every run go on."""
    current.build_dag("training_dag.py")
    node = next((item for item in current.built if item.task_id == WAIT_TASK), None)

    def eligible(model: str, found: Mapping[str, tuple[float, float]], now: float) -> bool:
        if node is None:
            return True
        reads = m3_route_api(arrival, skipped, now, "m3" in found and found["m3"][1] <= now, appears, by_another)
        current.context = {"params": sim_params(model)}
        with mock.patch.multiple(current.runtime, **reads):
            return bool(node.settings["python_callable"]())

    return eligible


def overlapping(found: Mapping[str, tuple[float, float]]) -> list[set[str]]:
    """The sets of trainings that run at the same time, one for each start."""
    return [{other for other, (start, end) in found.items() if start <= at < end} for at, _ in found.values()]


def m3_went_first(found: Mapping[str, tuple[float, float]]) -> bool:
    """Whether every other training started at or after m3's end."""
    return all(start >= found["m3"][1] - 1e-9 for model, (start, _) in found.items() if model != "m3")


def m3_runs_first_when_its_run_arrives_later() -> None:
    """Five trainings arrive at minute 0 and m3's run at minute 3, as the model routes of one base can arrive: every other run waits, so m3 runs first and then
    the two slots. So it is when m3's drift run waited for the check of another model, whose drift run then starts m3's training. When the base trains nothing,
    and when no m3 route exists on the base, the five start at once; m3 alone starts at once."""
    limits = dict.fromkeys(TRAINING_LAUNCHES, 1)
    five = dict.fromkeys((model for model in TRAINING_MINUTES if model != "m3"), 0.0)
    for by_another in (False, True):
        with world(Rig(), "training_dag", sim_params("m1")) as current:
            found = training_schedule({**five, "m3": 3.0}, limits, dag_wait(current, 3.0, by_another=by_another))
        starter = "the drift run of m2" if by_another else "its own drift run"
        require(m3_went_first(found) and found["m3"][0] == 3.0, f"m3, started by {starter}, did not run first and at its own arrival")
        require(abs(max(end for _, end in found.values()) - (3.0 + TWO_SLOT_MINUTES)) < 0.05, "the six did not run in the two slots after m3")
    for label, skipped in (("a base that trains no type", True), ("a base with no m3 route", False)):
        with world(Rig(), "training_dag", sim_params("m1")) as current:
            found = training_schedule(five, limits, dag_wait(current, None, skipped))
        require(min(start for start, _ in found.values()) == 0.0, f"{label}: the five did not start at once")
    with world(Rig(), "training_dag", sim_params("m3")) as current:
        alone = training_schedule({"m3": 0.0}, limits, dag_wait(current, 0.0))
    require(alone["m3"][0] == 0.0, "m3 waited for itself")


def m3_runs_first_while_its_features_run_is_still_being_created() -> None:
    """The features base starts each model's features run with its own trigger task, so m3's features run can be created after the other models' runs reached
    the training DAG. Five trainings arrive at minute 0, m3's trigger task is still open and its features run is visible at minute 2, and m3's training run
    arrives at minute 3: every other run waits for m3's launch, so m3 runs first and then the two slots."""
    limits = dict.fromkeys(TRAINING_LAUNCHES, 1)
    five = dict.fromkeys((model for model in TRAINING_MINUTES if model != "m3"), 0.0)
    with world(Rig(), "training_dag", sim_params("m1")) as current:
        found = training_schedule({**five, "m3": 3.0}, limits, dag_wait(current, 3.0, appears=2.0))
    require(m3_went_first(found) and found["m3"][0] == 3.0, "m3 did not run first while its features run was being created")
    require(abs(max(end for _, end in found.values()) - (3.0 + TWO_SLOT_MINUTES)) < 0.05, "the six did not run in the two slots after m3")


def the_wait_for_m3_follows_its_route() -> None:
    """A training run that a drift run started waits exactly while m3 of its base may still launch: until m3's route ends without training (a failed
    features run, a drift run that trains nothing or was never started) or m3's training launch task ended in any way. While m3's features run is not
    created yet, the run follows the m3 trigger task of the features base run: it waits while that task is open or done with its run not visible yet,
    and goes on when the base holds no run or no such task, or the task failed or was skipped. When m3's drift run waited for another model's check, the
    drift run of any other model can start m3's training: the run waits while one of them has not ended, and then for that training as for any other, also
    when it appears while the wait reads the runs. So it does when somebody cleared the ``decide`` of m3 alone, which then asked for a training that its
    trigger, not cleared, did not start. A hand-started run, a run with no base run and m3's own run never wait."""
    features, drift, training = sim_run_ids("m3")
    asker = sim_run_ids("m2")[1]
    # (label, features state, drift state, trigger_training, training state, launch_alone, waits)
    states: tuple[tuple[str, str | None, str | None, str | None, str | None, str | None, bool], ...] = (
        ("no m3 features run", None, None, None, None, None, False),
        ("m3's features run running", "running", None, None, None, None, True),
        ("m3's features run queued", "queued", None, None, None, None, True),
        ("m3's features run failed", "failed", None, None, None, None, False),
        ("passed features with no drift run", "success", None, None, None, None, False),
        ("m3's drift deciding", "success", "running", None, None, None, True),
        ("the trigger running", "success", "running", "running", None, None, True),
        ("a failed drift run with no training run", "success", "failed", "failed", None, None, False),
        ("a training run not yet visible", "success", "success", "success", None, None, True),
        ("the training run queued", "success", "success", "success", "queued", None, True),
        ("the launch running", "success", "success", "success", "running", "running", True),
        ("a training run another trigger made", "success", "success", "duplicate", "running", "running", True),
        ("the launch passed", "success", "success", "success", "running", "success", False),
        ("the launch failed", "success", "success", "success", "running", "failed", False),
        ("the launch skipped", "success", "success", "success", "running", "skipped", False),
        ("a training run that ended without a launch", "success", "success", "success", "failed", None, False),
        ("a failed trigger whose training run launches", "success", "failed", "failed", "running", "running", True),
    )
    # m3's drift run started nothing. (label, its outcome or quiet, m2's drift state, m2's trigger_training, training state, launch_alone, waits)
    asked_nothing: tuple[tuple[str, str | None, str | None, str | None, str | None, str | None, bool], ...] = (
        ("a base that trains no type", "quiet", "running", "running", None, None, False),
        ("a judge whose check failed", "over", "running", "running", None, None, False),
        ("no decision of an earlier version", None, "running", "running", None, None, False),
        ("m3's decide cleared alone, m2 not decided", "decided", "running", None, None, None, True),
        ("m3 waited, no other drift run", "waited", None, None, None, None, False),
        ("m3 waited, m2 not decided", "waited", "running", None, None, None, True),
        ("m3 waited, m2 triggering", "waited", "running", "running", None, None, True),
        ("m3 waited, m2 asked for nothing", "waited", "success", "skipped", None, None, False),
        ("m3 waited, m2 failed", "waited", "failed", "failed", None, None, False),
        ("m3 waited, m2 ended with no trigger task", "waited", "failed", None, None, None, False),
        ("m3 waited, m2 started its training", "waited", "success", "success", "queued", None, True),
        ("m3 waited, its training launching", "waited", "success", "success", "running", "running", True),
        ("m3 waited, its training launched", "waited", "success", "success", "running", "success", False),
        ("m3 waited, its launch failed while m2 triggers", "waited", "running", "running", "running", "failed", False),
    )
    worlds = [(label, (*found, None, None, None), waits) for label, *found, waits in states]
    for label, outcome, asker_state, asker_trigger, training_state, launch, waits in asked_nothing:
        worlds.append((label, ("success", "success", "skipped", training_state, launch, outcome, asker_state, asker_trigger), waits))
    with world(Rig(), "training_dag", sim_params("m1")) as current:
        current.build_dag("training_dag.py")
        node = next((item for item in current.built if item.task_id == WAIT_TASK), None)
        require(node is not None, "training_dag has no wait for m3")
        poke = cast(Operator, node).settings["python_callable"]
        for label, (features_state, drift_state, trigger, training_state, launch, outcome, asker_state, asker_trigger), waits in worlds:
            records = {
                ("features_m3_dag", features): features_state,
                ("drift_monitoring_dag", drift): drift_state,
                ("drift_monitoring_dag", asker): asker_state,
                ("training_dag", training): training_state,
            }
            outcomes = {
                ("drift_monitoring_dag", drift, "trigger_training"): trigger,
                ("drift_monitoring_dag", asker, "trigger_training"): asker_trigger,
                ("training_dag", training, "launch_alone"): launch,
            }

            def dag_run(dag_id: str, run_id: str, found: dict[Any, str | None] = records) -> dict[str, Any] | None:
                state = found.get((dag_id, run_id))
                return None if state is None else {"state": state}

            def task_outcome(dag_id: str, run_id: str, task_id: str, found: dict[Any, str | None] = outcomes) -> str | None:
                return found.get((dag_id, run_id, task_id))

            def drift_decision(drift_run: str, left: str | None = outcome) -> dict[str, Any] | None:
                require(drift_run == drift, f"the decision of {drift_run} was read, which is not m3's")
                quiet = left == "quiet"
                return None if left is None else {"outcome": "decided" if quiet else left, "requests": int(left == "decided"), "quiet": quiet}

            current.context = {"params": sim_params("m1")}
            with mock.patch.multiple(current.runtime, dag_run=dag_run, task_outcome=task_outcome, drift_decision=drift_decision):
                require(poke() is (not waits), f"{label}: the run {'did not wait' if waits else 'waited'}")
        ended = {("features_m3_dag", features): "success", ("drift_monitoring_dag", drift): "success"}
        for other in (model for model in training_contract.MODELS if model != "m3"):
            deciding = ("drift_monitoring_dag", sim_run_ids(other)[1])
            runs = {**ended, deciding: "running"}

            def dag_run_then_trigger(dag_id: str, run_id: str, found: dict[Any, str] = runs, other: tuple[str, str] = deciding) -> dict[str, Any] | None:
                """The first read of m3's training run finds none, and the other drift run then starts it and ends."""
                state = found.get((dag_id, run_id))
                if dag_id == "training_dag":
                    found |= {other: "success", (dag_id, run_id): "queued"}
                return None if state is None else {"state": state}

            reads: dict[str, Any] = {
                "dag_run": dag_run_then_trigger,
                "task_outcome": lambda dag_id, run_id, task_id: "skipped" if (run_id, task_id) == (drift, "trigger_training") else None,
                "drift_decision": lambda _: {"outcome": "waited", "requests": 0, "quiet": False},
            }
            with mock.patch.multiple(current.runtime, **reads):
                answers = [poke(), poke()]
            require(answers == [False, False], f"m3 waited, {other} starts its training between two reads: the run did not wait: {answers}")
        # (label, base features run, its trigger_m3 task, waits): m3's features run is not visible, so the fan-out of the base says whether it is coming
        fan_out: tuple[tuple[str, str | None, str | None, bool], ...] = (
            ("no base features run", None, None, False),
            ("a base with no m3 trigger task", "running", None, False),
            ("the m3 trigger task open", "running", "running", True),
            ("the m3 trigger task done and its run not visible yet", "running", "success", True),
            ("the m3 trigger task that found its run there", "running", "duplicate", True),
            ("the m3 trigger task failed", "running", "failed", False),
            ("the m3 trigger task skipped", "running", "skipped", False),
        )
        for label, base_state, trigger_state, waits in fan_out:
            tasks = {("features_base_dag", SIM_BASE, "trigger_m3"): trigger_state}

            def base_run(dag_id: str, run_id: str, state: str | None = base_state) -> dict[str, Any] | None:
                return {"state": state} if state is not None and (dag_id, run_id) == ("features_base_dag", SIM_BASE) else None

            def base_task(dag_id: str, run_id: str, task_id: str, found: dict[Any, str | None] = tasks, state: str | None = base_state) -> str | None:
                if state is None:
                    raise AssertionError("the trigger task of a base run that Airflow does not hold was read")
                return found.get((dag_id, run_id, task_id))

            current.context = {"params": sim_params("m1")}
            with mock.patch.object(current.runtime, "dag_run", base_run), mock.patch.object(current.runtime, "task_outcome", base_task):
                require(poke() is (not waits), f"{label}: the run {'did not wait' if waits else 'waited'} with no m3 features run")
        for label, params in (
            ("a hand-started run", sim_params("m4", "manual")),
            ("a run with no base run", {**sim_params("m4"), "base_run": ""}),
            ("m3's own run", sim_params("m3")),
        ):

            def unread(*_: Any, kind: str = label) -> Any:
                raise AssertionError(f"{kind} read m3's route")

            current.context = {"params": params}
            with mock.patch.object(current.runtime, "dag_run", unread), mock.patch.object(current.runtime, "task_outcome", unread):
                require(poke() is True, f"{label} waited for m3")


def the_wait_for_m3_frees_its_slot_and_ends() -> None:
    """The wait is a reschedule-mode sensor outside the host pool, so waiting runs hold no executor slot (the scheduler runs 4 tasks at once) or pool slot while
    m3 needs one, and it fails at a bounded timeout: then no launch task runs and nothing is launched."""
    with world(Rig(), "training_dag", sim_params("m5")) as current, mock.patch.dict("os.environ", POOL_ENVIRONMENT, clear=True):
        current.build_dag("training_dag.py")
        node = next((item for item in current.built if item.task_id == WAIT_TASK), None)
        require(node is not None, "training_dag has no wait for m3")
        settings = cast(Operator, node).settings
        require(settings.get("mode") == "reschedule", "the wait holds an executor slot while it waits (its mode is not reschedule)")
        require(0 < settings.get("poke_interval", 0) <= 300, "the wait does not poke at least every five minutes")
        require(0 < settings.get("timeout", 0) <= 12 * 3600, "the wait has no bounded timeout")
        require(not any(key in settings for key in ("pool", "pool_slots", "priority_weight")), "the wait takes host pool slots")
    parallelism = re.search(r'variable "airflow_parallelism" \{.*?default\s*=\s*(\d+)', (ROOT / "infra/services/variables.tf").read_text(), re.DOTALL)
    require(parallelism is not None and int(parallelism[1]) < 5, "the case states the slot count of the scheduler: update it with the default")
    rig = Rig()
    clock = [0.0]
    reads = m3_route_api(10_000.0, False, 0.0, False)
    with world(rig, "training_dag", sim_params("m2")) as current:
        rig.stage_runs(sim_run_ids("m2")[2])
        with (
            mock.patch.multiple(current.runtime, **reads),
            mock.patch.object(current.runtime, "CLOCK", lambda: clock[0]),
            mock.patch.object(current.runtime, "SLEEP", lambda seconds: clock.__setitem__(0, clock[0] + seconds)),
        ):
            states = current.run_dag("training_dag.py")
    require(states.get(WAIT_TASK) == "failed" and "timed out" in str(current.results.get(WAIT_TASK)), "the wait did not fail at its timeout")
    require(all(states.get(name) == "upstream_failed" for name in TRAINING_LAUNCHES), "a launch task ran after the wait failed")
    require(rig.tasks_started() == 0, "a run whose wait failed launched a task")


def six_trainings_run_in_two_slots() -> None:
    """The six trainings with their measured minutes and the DAG's wait: m3 runs alone with the room it needs, then m4 in one slot and the other four one after
    another in the other, whatever order the six launch tasks arrive in: about 162 minutes against the 265 of the serial chain. For staggered arrivals as the
    chain can give them (the four trainings of the drift training group start together) m3 never shares the host, at most two trainings run, never two of the
    queue slot, and the running reservations fit the job room. Without the one-at-a-time limit of the queue launch two queue trainings run together, so the
    limit is what holds."""
    _, host = importlib.import_module("orchestration.ecs_preflight").load_tables(ROOT)
    limits = dict.fromkeys(TRAINING_LAUNCHES, 1)

    def check_room(found: Mapping[str, tuple[float, float]], arrivals: Mapping[str, float]) -> None:
        for together in overlapping(found):
            require(len(together) <= 2, "more than two trainings run together")
            require("m3" not in together or together == {"m3"}, "m3 shares the host with another training")
            require(sum(LAUNCH_OF[model] == "launch_queue" for model in together) <= 1, "two queue trainings run together")
            rows = [host["jobs"][TRAINING_FAMILIES[model]] for model in together]
            require(
                sum(row["memory_mib"] for row in rows) <= JOB_ROOM_MIB and sum(row["cpu_units"] for row in rows) <= JOB_ROOM_CPU,
                f"{sorted(together)} reserve more than the job room",
            )

    for order in itertools.permutations(TRAINING_MINUTES):
        arrivals = {model: index * 0.001 for index, model in enumerate(order)}
        with world(Rig(), "training_dag", sim_params("m1")) as current:
            found = training_schedule(arrivals, limits, dag_wait(current, arrivals["m3"]))
        check_room(found, arrivals)
        require(m3_went_first(found), "m3 did not run first for one arrival order")
    together = dict.fromkeys(TRAINING_MINUTES, 0.0)
    with world(Rig(), "training_dag", sim_params("m1")) as current:
        found = training_schedule(together, limits, dag_wait(current, 0.0))
    require(found["m3"] == (0.0, TRAINING_MINUTES["m3"]) and found["m4"][0] == TRAINING_MINUTES["m3"], "m3 then m4 did not start first")
    makespan = max(end for _, end in found.values())
    require(abs(makespan - TWO_SLOT_MINUTES) < 0.05, "the six do not take the two-slot makespan")
    require(makespan < SERIAL_CHAIN_MINUTES - 100, "two slots save less than 100 minutes over the serial chain")
    for early in itertools.product((0.0, 3.0, 12.0), repeat=2):
        for group in (0.0, 6.0, 15.0):
            arrivals = {**dict(zip(("m3", "m5"), early, strict=True)), **dict.fromkeys(("m1", "m2", "m4", "m6"), group)}
            with world(Rig(), "training_dag", sim_params("m1")) as current:
                found = training_schedule(arrivals, limits, dag_wait(current, arrivals["m3"]))
            check_room(found, arrivals)
            require(m3_went_first(found), "m3 did not run first for one arrival pattern")
    loose = {**limits, "launch_queue": len(TRAINING_MINUTES)}
    # No m3 route, so the wait holds nothing back. m4 outranks the queue and fills the pool beside one queue training, so two queue trainings meet only when
    # they arrive before it: m5 and a hand-started m6 training (trigger_dag, another base) ahead of the drift training group's trainings.
    arrivals = {"m5": 0.0, "m6": 0.0, "m1": 5.0, "m2": 5.0, "m4": 5.0}
    with world(Rig(), "training_dag", sim_params("m1")) as current:
        loose_found = training_schedule(arrivals, loose, dag_wait(current, None))
    require(
        any(sum(LAUNCH_OF[model] == "launch_queue" for model in group) > 1 for group in overlapping(loose_found)),
        "without the one-at-a-time limit no two queue trainings run together, so the limit proves nothing",
    )


def a_training_runs_beside_a_training_of_another_family() -> None:
    """While m4's training task runs, m2's training run launches and passes in its own family, and a second m4 training is refused by the family gate: each
    family keeps its own scratch folder, which the next task of the family empties."""
    contract = importlib.import_module("orchestration.training_contract")
    rig = Rig()
    runs = {name: contract.trained_run_id(base, model) for name, base, model in (("m4", OTHER_BASE, "m4"), ("m2", OTHER_BASE, "m2"))}
    again = contract.trained_run_id(FEATURES_RUN, "m4")
    rig.stage_runs(*runs.values(), again)

    def spec_of(run: str, model: str) -> Any:
        training = {**TRAIN_LAUNCH, "model": model}
        return rig.preflight.prepare(SubmissionRequest("guard", run, "real", 1, "training_dag", "launch_long", "manual__test", None, training=training))

    rig.ecs.hold = True
    rig.launcher.start(rig.launcher.attach(spec_of(runs["m4"], "m4")))
    running = list(rig.ecs.tasks)
    rig.ecs.hold = False
    with world(rig, "training_dag", training_params("m2", runs["m2"])) as current:
        states = current.run_dag("training_dag.py")
    require(states["release_run"] == "success", "m2 did not train while m4 ran")
    require(rig.ecs.tasks[running[0]]["lastStatus"] != "STOPPED", "m4's task stopped, so m2 did not run beside it")
    error = refuses(LaunchError, lambda: rig.launcher.start(rig.launcher.attach(spec_of(again, "m4"))))
    require("train_m4" in str(error) and "has not stopped" in str(error), "a second m4 training was not refused by the family gate")
    require(rig.tasks_started() == 2, "the second m4 training started a task")


def an_unresolved_queue_training_keeps_the_queue_slot() -> None:
    """A queue training whose task cannot be read until its launch task fails keeps the queue slot: while ECS shows its task running, the next queue training is
    refused before any claim or RunTask, naming its family, while m4 (Gradient boosting) in the long slot still launches. Once ECS shows the task stopped, the
    next queue training's gate settles the old launch and launches."""
    contract = importlib.import_module("orchestration.training_contract")
    rig = Rig()
    first, second, third = (
        contract.trained_run_id(OTHER_BASE, "m1"),
        contract.trained_run_id(OTHER_BASE, "m2"),
        contract.trained_run_id(FEATURES_RUN, "m5"),
    )
    long_run = contract.trained_run_id(OTHER_BASE, "m4")
    rig.stage_runs(first, second, third, long_run)
    rig.ecs.hold = True

    def unreadable(_arn: str) -> Any:
        raise TaskUnavailable("DescribeTasks does not answer")

    with mock.patch.object(rig.adapter, "poll", unreadable), world(rig, "training_dag", training_params("m1", first)) as current:
        states = current.run_dag("training_dag.py")
    require(states.get("launch_queue") == "failed", "the unreadable m1 training did not fail its launch task")
    require(rig.launcher.store.run_record(first, "train_m1", "claim") is not None and rig.end(first, "train_m1") is None, "m1 left no unresolved claim")
    (running,) = rig.ecs.tasks
    rig.ecs.tasks[running]["lastStatus"] = "RUNNING"
    rig.ecs.hold = False
    rig.ecs.instance_free = {"CPU": JOB_ROOM_CPU - 1024, "MEMORY": JOB_ROOM_MIB - 6528}
    with world(rig, "training_dag", training_params("m2", second)) as current:
        states = current.run_dag("training_dag.py")
        reason = str(current.results.get("launch_queue"))
    require(rig.tasks_started() == 1, "a second queue training reached RunTask beside the unresolved m1 task")
    require(
        states.get("launch_queue") == "failed" and "FamilyBusy" in reason and "train_m1" in reason,
        "m2 was not refused by the family gate with the m1 family named",
    )
    require(rig.launcher.store.run_record(second, "train_m2", "claim") is None, "the refused m2 run claimed a launch")
    require(rig.ecs.tasks[running]["lastStatus"] == "RUNNING", "the gate of another family stopped m1's running task")
    rig.ecs.instance_free = {"CPU": 4096, "MEMORY": 31000}
    with world(rig, "training_dag", training_params("m4", long_run)) as current:
        states = current.run_dag("training_dag.py")
    require(states.get("release_run") == "success" and rig.tasks_started() == 2, "m4 in the long slot did not run beside the unresolved queue launch")
    rig.ecs.finish(running)
    with world(rig, "training_dag", training_params("m5", third)) as current:
        states = current.run_dag("training_dag.py")
    require(states.get("release_run") == "success" and rig.tasks_started() == 3, "m5 did not run once m1's task stopped")
    require(rig.end(first, "train_m1") is not None, "the gate did not settle m1's launch")


def a_stopped_peer_launch_is_judged_and_not_cancelled() -> None:
    """A queue training whose launch task failed on an unreadable task leaves a launch with no end record. When ECS then shows its task stopped, the gate of
    the next queue training judges the task with the acceptance judge and records its real outcome: a passed task is recorded as succeeded, so the research
    DAG counts it as a passed training, and a failed task as failed. Neither is recorded as cancelled, and the next training launches in both cases. A passed
    task never reads the old launch's cancel record, so a read failure of that record neither blocks the success nor fails the next training's launch."""
    contract = importlib.import_module("orchestration.training_contract")
    promotion = importlib.import_module("orchestration.promotion_chain")
    for label, failing, outcome, unreadable_cancel in (
        ("a passed task", False, "succeeded", False),
        ("a failed task", True, "failed", False),
        ("a passed task whose cancel record cannot be read", False, "succeeded", True),
    ):
        rig = Rig()
        first, later = contract.trained_run_id(OTHER_BASE, "m1"), contract.trained_run_id(FEATURES_RUN, "m5")
        rig.stage_runs(first, later)
        rig.ecs.hold = True

        def unreadable(_arn: str) -> Any:
            raise TaskUnavailable("DescribeTasks does not answer")

        with mock.patch.object(rig.adapter, "poll", unreadable), world(rig, "training_dag", training_params("m1", first)) as current:
            current.run_dag("training_dag.py")
        (running,) = rig.ecs.tasks
        rig.ecs.hold = False
        containers = [item["name"] for item in rig.ecs.tasks[running]["containers"]]
        rig.ecs.finish(running, {containers[0]: 1} if failing else None)

        def cancel_record_times_out(key: str, run: str = first) -> None:
            if run in key and key.endswith("cancel.json"):
                raise ReadTimeoutError(endpoint_url="https://s3.invalid")

        if unreadable_cancel:
            rig.records.read_hook = cancel_record_times_out
        with world(rig, "training_dag", training_params("m5", later)) as current:
            states = current.run_dag("training_dag.py")
        rig.records.read_hook = None
        end = rig.end(first, "train_m1")
        require(end is not None and end["outcome"] == outcome, f"{label} was not recorded as {outcome}")
        require(states.get("release_run") == "success", f"m5 did not launch after the gate judged {label}")
        require(promotion.trained(rig.launcher.store, first, "train_m1") is (outcome == "succeeded"), f"the research evidence of {label} is wrong")


def training_graph_rules_hold_the_slots() -> None:
    """The graph rules accept the training DAG only with one choose task, the three launch tasks behind it and the join step behind all three under
    none_failed_min_one_success."""
    reference = graph.reference_graph("training_dag")
    require(not graph.validate_transform_graph(reference, "training_dag"), "the rules refuse their own training graph")
    require(set(TRAINING_LAUNCHES) <= set(reference), f"the training graph lacks the launch tasks: {sorted(reference)}")
    planted = {
        "a missing launch": {name: node for name, node in reference.items() if name != "launch_long"},
        "an all_success join": {**reference, "guard": replace(reference["guard"], trigger_rule=graph.ALL_SUCCESS)},
        "a launch beside the choice": {**reference, "launch_queue": replace(reference["launch_queue"], upstream=frozenset({"snapshot_training"}))},
        "a join that skips a launch": {**reference, "guard": replace(reference["guard"], upstream=frozenset({"launch_alone", "launch_queue"}))},
        "no wait before the choice": {
            **{name: node for name, node in reference.items() if name != WAIT_TASK},
            "choose_slot": replace(reference["choose_slot"], upstream=frozenset({"snapshot_training"})),
        },
    }
    require(WAIT_TASK in reference, "the training graph has no wait before the choice")
    for name, nodes in planted.items():
        require(bool(graph.validate_transform_graph(nodes, "training_dag")), f"the graph rules accept {name}")


def graph_rules_cover_the_feature_dags() -> None:
    """The graph rules accept the six model DAGs as one-job chains and the base DAG as a one-job chain with its six triggers behind the gate, and refuse a
    base DAG with a missing, extra or misplaced trigger."""
    graph = importlib.import_module("orchestration.graph")
    triggers = [f"trigger_{model}" for model in MODEL_DAGS.values()]
    for dag_id in (*MODEL_DAGS, "features_base_dag"):
        require(dag_id in graph.COLLAPSED_DAGS and dag_id in graph.GRAPH_DAGS, f"{dag_id} is not a graph-checked one-job DAG")
        require(graph.validate_transform_graph(graph.reference_graph(dag_id), dag_id) == [], f"the reference graph of {dag_id} is refused")
    reference = graph.reference_graph("features_base_dag")
    require(
        set(triggers) <= set(reference) and all(reference[name].upstream == frozenset({"gate"}) for name in triggers), "the base reference has no six triggers"
    )

    def rules(broken: dict[str, Any]) -> set[str]:
        return {violation.rule for violation in graph.validate_transform_graph(broken, "features_base_dag")}

    require("missing_task" in rules({name: node for name, node in reference.items() if name != "trigger_m4"}), "a base DAG without trigger_m4 was accepted")
    require("unexpected_task" in rules({**reference, "trigger_m7": graph.TaskNode(frozenset({"gate"}))}), "a base DAG with a seventh trigger was accepted")
    require(
        "upstream" in rules({**reference, "trigger_m2": graph.TaskNode(frozenset({"job"}))}), "a trigger that follows the job instead of the gate was accepted"
    )
    require(
        "leaf" in rules({**reference, "trigger_m1": graph.TaskNode(frozenset({"gate"})), "tail": graph.TaskNode(frozenset({"trigger_m1"}))}),
        "a tail task after a trigger was accepted",
    )
    rig = Rig()
    gold, base = base_run_passed(rig)
    with world(rig, "features_base_dag", {"run_id": base, GOLD_RUN_PARAMETER: gold}) as current:
        current.run_dag("features_base_dag.py")
        require(graph.validate_transform_graph(task_graph(current), "features_base_dag") == [], "the shipped base DAG breaks the graph rules")


def model_dags_trigger_their_drift_check() -> None:
    """Each model DAG starts its own model's drift check once its set is published and its acceptance checks passed: one trigger behind the gate only, no
    wait, a run derived from the model run (a retry names the run that exists), the model run as the features run and the aws MLflow lane."""
    rig = Rig()
    _, base = base_run_passed(rig)
    named: set[str] = set()
    for dag_id, model in MODEL_DAGS.items():
        run = model_run(base, model)
        with world(rig, dag_id, {"run_id": run, "mode": "real", BASE_RUN_PARAMETER: base}) as current:
            states = current.run_dag(f"{dag_id}.py")
            node = {item.task_id: item for item in current.built}["trigger_drift"]
            settings = node.settings
            require([before.task_id for before in node.upstream] == ["gate"], f"{dag_id}'s drift trigger does not follow only the gate")
            require(settings["trigger_dag_id"] == "drift_monitoring_dag", f"{dag_id} starts {settings['trigger_dag_id']}, not the drift DAG")
            require(settings["wait_for_completion"] is False, f"{dag_id} waits for its drift check")
            require(settings["skip_when_already_exists"] is True and settings["reset_dag_run"] is False, f"{dag_id} may restart a drift run")
            sent = rendered(settings, current.dag_settings, run)
            expected = {"run_id": drift_run_of(run), "mode": "real", "mlflow": "aws", "model": model, "features_run": run}
            require(sent["conf"] == expected, f"{dag_id} sends {sent['conf']}, expected {expected}")
            require(sent["trigger_run_id"].endswith(drift_run_of(run)), f"{dag_id}'s drift trigger run id is {sent['trigger_run_id']}")
            require(states["trigger_drift"] == "success", f"{dag_id}'s drift trigger did not run after a passed set: {states}")
            named.add(sent["trigger_run_id"])
    require(len(named) == len(MODEL_DAGS), "two model DAGs name the same drift trigger run")


def drift_dag_takes_its_model_and_features_run() -> None:
    """The drift DAG's form requires the model it checks and the model run whose set it reads (a run ID, never latest): the drift job is a check of one
    published set, not of whatever is newest."""
    model = form_parameter("drift_monitoring_dag.py", "model")
    require(model is not None and not model[0], f"the drift form gives the model a default: {model}")
    require(
        (model or ([], {}))[1].get("enum") == list(importlib.import_module("orchestration.training_contract").MODELS),
        f"the drift form's models differ: {model}",
    )
    declared = form_parameter("drift_monitoring_dag.py", "features_run")
    require(declared is not None, "the drift DAG declares no features_run parameter")
    arguments, settings = declared or ([], {})
    pattern = str(settings.get("pattern", ""))
    require(not arguments and settings.get("type") == "string", f"the features run must be required, with no default: {declared}")
    require(
        bool(pattern)
        and re.fullmatch(pattern.strip("^$"), SET_FEATURES_RUN) is not None
        and not any(re.search(pattern, bad) for bad in ("latest", "", "x" + SET_FEATURES_RUN)),
        f"the form's pattern does not accept exactly a run ID: {pattern}",
    )


def drift_job_takes_its_model_and_features_run() -> None:
    """The drift job checks one model's published set: the baseline container is told the model (FEATURE_SET) and the current-window container the model
    run (INPUT_RUN_ID). The run's code was bound by the binding gate, so the drift launch binds nothing."""
    rig = Rig()
    _, run = model_chain_passed(rig, "m2")
    puts, started = len(rig.stage.puts), rig.tasks_started()
    params = {"run_id": drift_run_of(run), "mode": "real", "mlflow": "aws", "model": "m2", "features_run": run}
    with world(rig, "drift_monitoring_dag", params) as current:
        require(current.step("drift_run") == "succeeded", "the drift job did not pass")
    values = rig.environment(started)
    require(values["baseline"]["FEATURE_SET"] == "m2", f"the baseline container was not told the model: {values['baseline']}")
    require(values["current"]["INPUT_RUN_ID"] == run, f"the current-window container was not told the model run: {values['current']}")
    require(values["fetch"]["CODE_RUN_ID"] == BRONZE_RUN, "the drift run fetches its own code, not its bronze run's")
    require(len(rig.stage.puts) == puts, "the drift launch bound a run: the binding gate binds every run of the pipeline")
    require(rig.tasks_started() == started + 1, "the drift check did not start exactly one task")


def drift_job_needs_its_model_run_to_pass() -> None:
    """A drift run starts only for a model run whose features job passed, with a drift run derived from that model run and a model of the contract. Each
    refusal comes before any ECS call."""
    rig = Rig()
    _, run = model_chain_passed(rig, "m2")
    rig.stage_runs(OTHER_SET_RUN, drift_run_of(OTHER_SET_RUN))
    started = rig.tasks_started()
    params = {"mode": "real", "mlflow": "aws", "model": "m2"}
    with world(rig, "drift_monitoring_dag", {**params, "run_id": drift_run_of(OTHER_SET_RUN), "features_run": OTHER_SET_RUN}) as current:
        error = refuses(LaunchRefused, lambda: current.step("drift_run"))
    require("needs the features_m2 job" in str(error), f"a model run that never passed was not refused by the job of its set's family: {error}")
    with world(rig, "drift_monitoring_dag", {**params, "run_id": "drift_elastic_net_0f0f0f0f", "features_run": run}) as current:
        error = refuses(LaunchRefused, lambda: current.step("drift_run"))
    require("derive" in str(error), f"a drift run that does not derive from its model run was not refused by name: {error}")
    with world(rig, "drift_monitoring_dag", {**params, "run_id": drift_run_of(run), "features_run": run, "model": "m7"}) as current:
        error = refuses(LaunchRefused, lambda: current.step("drift_run"))
    require("m7" in str(error), f"a model outside the contract was not refused by name: {error}")
    require(rig.tasks_started() == started, "a refused drift run started a task")


def drift_attempt_ids_and_form() -> None:
    """The drift run ID of attempt 1 is the ID every model run has, the ID of a later attempt derives from the attempt too, and an attempt the contract refuses
    raises by name. The form takes the attempt as an integer from 1 to 99 that defaults to 1."""
    contract = importlib.import_module("orchestration.training_contract")
    features = model_run(base_run_passed(Rig())[1], "m2")
    unchanged = features.replace("features_", "drift_", 1)
    require(contract.model_drift_run_id(features) == unchanged == contract.model_drift_run_id(features, 1), "attempt 1 changed the drift run ID")
    later = {attempt: contract.model_drift_run_id(features, attempt) for attempt in (2, 3, 99)}
    require(
        len({unchanged, *later.values()}) == 4 and all(run == f"{unchanged}_{attempt}" for attempt, run in later.items()), f"the attempts share a run: {later}"
    )
    require(contract.model_drift_run_id(features, 2) == later[2], "an attempt derives another run for every call")
    for bad in (0, 100, -1, True, "2", 2.0):
        try:
            contract.model_drift_run_id(features, bad)
        except ValueError as error:
            require("drift attempt" in str(error), f"{bad!r} was refused for another cause: {error}")
        else:
            raise AssertionError(f"the drift attempt {bad!r} was accepted")
    declared = form_parameter("drift_monitoring_dag.py", "drift_attempt")
    arguments, settings = declared or ([], {})
    require(
        declared is not None and arguments == [1] and settings == {"type": "integer", "minimum": 1, "maximum": 99},
        f"the form does not take the attempt as 1 to 99, default 1: {declared}",
    )


def drift_attempt_runs_the_code_staged_for_its_own_run() -> None:
    """The first drift run is bound to the bronze code by the binding gate. A later attempt exists to run fixed code, so it runs the code staged for its own
    run. Attempt 1 and its training run stay as they were."""
    contract = importlib.import_module("orchestration.training_contract")
    model = "m3"
    rig = Rig()
    _, run = model_chain_passed(rig, model)
    second = contract.model_drift_run_id(run, 2)
    rig.stage_runs(second)
    params = {"run_id": second, "mode": "real", "mlflow": "aws", "model": model, "features_run": run, "drift_attempt": 2}
    first_training = RUN_KEY.format(run=training_run_of(drift_run_of(run), model), name="code_run.json")
    started = rig.tasks_started()
    with world(rig, "drift_monitoring_dag", params) as current:
        require(current.step("drift_run") == "succeeded", f"the drift job of attempt 2 of {model} did not pass")
    values = rig.environment(started)
    require(values["fetch"]["CODE_RUN_ID"] == second, f"attempt 2 ran the code of {values['fetch']['CODE_RUN_ID']}, not its own staged code")
    require(values["baseline"]["FEATURE_SET"] == model and values["current"]["INPUT_RUN_ID"] == run, f"attempt 2 checks another set: {values}")
    require(RUN_KEY.format(run=second, name="code_run.json") not in rig.stage.objects, "attempt 2 was bound to another run's code")
    require(json.loads(rig.stage.objects[first_training]) == {"code_run": BRONZE_RUN}, "the training run of attempt 1 was rebound")
    first = Rig()
    _, run = model_chain_passed(first, model)
    started = first.tasks_started()
    with world(first, "drift_monitoring_dag", {**params, "run_id": drift_run_of(run), "features_run": run, "drift_attempt": 1}) as current:
        require(current.step("drift_run") == "succeeded", f"the drift job of attempt 1 of {model} did not pass")
    require(first.environment(started)["fetch"]["CODE_RUN_ID"] == BRONZE_RUN, "attempt 1 did not run the bronze run's code")


def a_later_drift_attempt_assigns_no_training_code() -> None:
    """A later drift attempt starts no training of any model, so it assigns code to no training run. Attempt 2 on one base derives the training run ID of the
    first training on the base's second attempt, so that ID stays free for the second attempt's binding gate, which binds it to its own bronze code."""
    contract = importlib.import_module("orchestration.training_contract")
    for model in contract.MODELS:
        rig = Rig()
        base, run = model_chain_passed(rig, model)
        second = contract.model_drift_run_id(run, 2)
        next_training = training_run_of(drift_run_of(model_run(f"{base}_2", model)), model)
        require(training_run_of(second, model) == next_training, f"the two training runs of {model} no longer share an ID: {next_training}")
        rig.stage_runs(second)
        params = {"run_id": second, "mode": "real", "mlflow": "aws", "model": model, "features_run": run, "drift_attempt": 2}
        started = rig.tasks_started()
        with world(rig, "drift_monitoring_dag", params) as current:
            require(current.step("drift_run") == "succeeded", f"the drift job of attempt 2 of {model} did not pass")
        require(rig.environment(started)["fetch"]["CODE_RUN_ID"] == second, f"attempt 2 of {model} did not run its own staged code")
        key = RUN_KEY.format(run=next_training, name="code_run.json")
        require(key not in rig.stage.objects, f"attempt 2 of {model} assigned code to {next_training}: {rig.stage.objects.get(key)!r}")
        bronze = f"{BRONZE_RUN}_2"
        rig.stage_runs(bronze)
        with world(rig, PIPELINE_DAG, {"run_id": f"{PIPELINE_RUN}_2", "mode": "real"}) as current:
            require(current.step("bind_code") == "succeeded", f"the binding gate of the second base attempt failed after attempt 2 of {model}")
        require(json.loads(rig.stage.objects[key]) == {"code_run": bronze}, f"{next_training} does not run its own base's code: {rig.stage.objects[key]!r}")


def drift_attempt_without_staged_code_is_refused_by_name() -> None:
    """A later attempt with nothing staged for its own run is refused naming the run and the missing object, even with the bronze code staged: it never falls
    back to that code. The refusal comes before any binding, launch record or task."""
    contract = importlib.import_module("orchestration.training_contract")
    rig = Rig()
    _, run = model_chain_passed(rig, "m2")
    second = contract.model_drift_run_id(run, 2)
    params = {"run_id": second, "mode": "real", "mlflow": "aws", "model": "m2", "features_run": run, "drift_attempt": 2}
    puts, started, records = len(rig.stage.puts), rig.tasks_started(), len(rig.records.calls)
    with world(rig, "drift_monitoring_dag", params) as current:
        error = refuses(LaunchRefused, lambda: current.step("drift_run"))
    require(second in str(error) and "code.sha256" in str(error) and "attempt 2" in str(error), f"the refusal does not name the run and the object: {error}")
    written = [call for call in rig.records.calls[records:] if call[0] != "get_object"]
    after = (len(rig.stage.puts), rig.tasks_started())
    require(after == (puts, started) and not written, f"a refused attempt wrote or launched: puts and tasks {after}, record writes {written}")


def drift_attempt_and_run_must_agree() -> None:
    """The drift run derives from the features run and the attempt the request names: the first attempt's ID with attempt 2 and a later attempt's ID with no
    attempt are both refused, attempt 1 is never spelled out, and an attempt outside 1 to 99 is refused before any launch."""
    contract = importlib.import_module("orchestration.training_contract")
    rig = Rig()
    _, run = model_chain_passed(rig, "m2")
    second = contract.model_drift_run_id(run, 2)
    rig.stage_runs(second)
    base = {"mode": "real", "mlflow": "aws", "model": "m2", "features_run": run}
    started = rig.tasks_started()
    for given, attempt in ((drift_run_of(run), 2), (second, None)):
        extra = {} if attempt is None else {"drift_attempt": attempt}
        with world(rig, "drift_monitoring_dag", {**base, "run_id": given, **extra}) as current:
            error = refuses(LaunchRefused, lambda: current.step("drift_run"))
        require("derive" in str(error), f"run {given} with attempt {attempt} was not refused as not derived: {error}")
    request = SubmissionRequest(
        "drift_run", drift_run_of(run), "real", 1, "drift_monitoring_dag", "drift_run", "manual__test", run, training={"model": "m2", "drift_attempt": 1}
    )
    error = refuses(LaunchRefused, partial(rig.preflight.prepare, request))
    require("drift_attempt" in str(error), f"the preflight took the attempt 1 spelled out: {error}")
    for attempt in (0, 100):
        with world(rig, "drift_monitoring_dag", {**base, "run_id": second, "drift_attempt": attempt}) as current:
            error = refuses(ValueError, lambda: current.step("drift_run"))
        require("drift attempt" in str(error), f"attempt {attempt} was refused for another cause: {error}")
    require(rig.tasks_started() == started, "a refused drift run started a task")


def drift_attempt_under_a_first_check_id_is_refused() -> None:
    """On a base's second attempt, an explicit drift attempt 2 (a hand start in Airflow) derives the first check's run ID. The preflight refuses it before
    any record, binding or task, so it never runs as the first check. The unnamed first check and attempt 3, a retry of its own, pass the same gate. The
    features job of that base is taken as passed: the gate before this one is not under test."""
    contract = importlib.import_module("orchestration.training_contract")
    preflight = importlib.import_module("orchestration.ecs_preflight")
    rig = Rig()
    base, _ = model_chain_passed(rig, "m2")
    run = model_run(f"{base}_2", "m2")
    taken = contract.model_drift_run_id(run, 2)
    require(taken == drift_run_of(run), f"attempt 2 no longer takes the first check's run ID: {taken}")
    rig.stage_runs(taken)
    before = (len(rig.stage.puts), rig.tasks_started(), sorted(rig.stage.objects))

    def request(drift: str, **named: int) -> SubmissionRequest:
        training = {"model": "m2", **named}
        return SubmissionRequest("drift_run", drift, "real", 1, "drift_monitoring_dag", "drift_run", "manual__test", run, training=training)

    with mock.patch.object(rig.preflight, "require_passed"):
        error = refuses(LaunchRefused, partial(rig.preflight.prepare, request(taken, drift_attempt=2)))
    require("first drift check" in str(error) and taken in str(error), f"the preflight refused for another cause: {error}")
    require((len(rig.stage.puts), rig.tasks_started(), sorted(rig.stage.objects)) == before, "the refused attempt wrote or launched")
    for allowed in (request(taken), request(contract.model_drift_run_id(run, 3), drift_attempt=3)):
        require(preflight.drift_model(allowed) == "m2", f"{allowed.run_id} did not pass the drift gate")


LIVE_RUN = "drift_elastic_net_1ee70001"
LIVE_PARAMS = {"run_id": LIVE_RUN, "mode": "real", "model": "m2", "hai_type": "HAI_3"}


def live_drift_job_takes_its_model_and_type() -> None:
    """The on-demand live check launches the drift family's one task for a model and a type, with no model run: the baseline container is told the model and
    the type, the check and publish containers the type, the current-window container the type and no model run. It runs the code staged for its own run,
    binds no run and starts exactly one task, and the DAG has no task that starts another DAG."""
    rig = Rig()
    rig.stage_runs(LIVE_RUN)
    puts, started = len(rig.stage.puts), rig.tasks_started()
    with world(rig, "drift_live_check_dag", LIVE_PARAMS) as current:
        states = current.run_dag("drift_live_check_dag.py")
        failed = {name: state for name, state in states.items() if state != "success"}
        require(bool(states) and not failed and current.results["gate"] == "accepted", f"the live check did not finish: {failed} {current.results}")
    values = rig.environment(started)
    require(values["baseline"]["FEATURE_SET"] == "m2", f"the baseline container was not told the model: {values['baseline']}")
    require(
        {name: values[name]["LIVE_HAI_TYPE"] for name in ("baseline", "current", "check", "publish")}
        == dict.fromkeys(("baseline", "current", "check", "publish"), "HAI_3"),
        f"a phase container was not told the type: {values}",
    )
    require(values["current"]["INPUT_RUN_ID"] == "latest", f"the live check named a model run: {values['current']}")
    require(values["fetch"]["CODE_RUN_ID"] == LIVE_RUN, f"the live check ran the code of {values['fetch']['CODE_RUN_ID']}, not its own staged code")
    require(len(rig.stage.puts) == puts, "the live check bound a run")
    require(rig.tasks_started() == started + 1, "the live check did not start exactly one task")
    gate = Rig()
    gate.stage_runs(OTHER_RUN)
    with world(gate, "drift_monitoring_dag", {"run_id": OTHER_RUN, "mode": "real", "mlflow": "aws", "model": "m2", "features_run": OTHER_RUN}) as current:
        error = refuses(LaunchRefused, lambda: current.step("drift_run"))
    require("derive" in str(error) or "features" in str(error), f"the gate DAG no longer refuses a run that derives from nothing: {error}")


def live_drift_job_is_refused_by_name_before_any_launch() -> None:
    """A live check with nothing staged for its own run, a model or a type outside the contract, or a request with another key is refused by name before any
    binding, launch record or task. The gate runs of the drift DAG keep the reason they had."""
    rig = Rig()
    started, records = rig.tasks_started(), len(rig.records.calls)
    with world(rig, "drift_live_check_dag", LIVE_PARAMS) as current:
        error = refuses(LaunchRefused, lambda: current.step("drift_live_run"))
    require(
        LIVE_RUN in str(error) and "code.sha256" in str(error) and "live drift check" in str(error),
        f"the refusal does not name the run and the object: {error}",
    )
    rig.stage_runs(LIVE_RUN)
    for name, value in (("model", "m7"), ("hai_type", "HAI_9")):
        with world(rig, "drift_live_check_dag", {**LIVE_PARAMS, name: value}) as current:
            error = refuses(LaunchRefused, lambda: current.step("drift_live_run"))
        require(value in str(error), f"{name}={value} was not refused by name: {error}")
    request = SubmissionRequest("drift_live_run", LIVE_RUN, "real", 1, "drift_live_check_dag", "job", "manual__test", None, training={"model": "m2"})
    error = refuses(LaunchRefused, partial(rig.preflight.prepare, request))
    require("exactly" in str(error), f"a request without the type was not refused as not closed: {error}")
    written = [call for call in rig.records.calls[records:] if call[0] != "get_object"]
    require(rig.tasks_started() == started and not written, f"a refused live check wrote or launched: tasks {rig.tasks_started()}, record writes {written}")


def training_run_fits_its_model_only() -> None:
    """A drift-started training run names one model and that model's own run: m5 trains with m5's set and m6 with m6's, each bound to the bronze code,
    so the run fits only that model and its own tests (the research tests of m5 and m6)."""
    rig = Rig()
    _, base = base_run_passed(rig)
    for model in ("m5", "m6"):
        features = model_run(base, model)
        with world(rig, f"features_{model}_dag", {"run_id": features, "mode": "real", BASE_RUN_PARAMETER: base}) as current:
            current.run_dag(f"features_{model}_dag.py")
        require(current.results.get("gate") == "accepted", f"the {model} features run did not pass: {current.results}")
        drift = drift_run_of(features)
        started = rig.tasks_started()
        params: dict[str, Any] = {
            **TRAIN_PARAMS,
            "run_id": training_run_of(drift, model),
            "features_run": features,
            "trigger": f"drift:{drift}",
            "model": model,
        }
        reserve_training(rig, str(params["run_id"]), training_settings(params), drift)
        with world(rig, "training_dag", params) as current:
            require(current.step("guard") == "succeeded", f"the {model} training run did not launch")
        values = rig.environment(started)
        sent = json.loads(values["prepare"]["TRAINING_PARAMETERS"])
        require(sent["model"] == model and sent["features_run"] == features and sent["trigger"] == f"drift:{drift}", f"the {model} run sends {sent}")
        require(values["fetch"]["CODE_RUN_ID"] == BRONZE_RUN, f"the {model} training run fetches its own code, not its bronze run's")


def the_pipeline_runs_no_model_less_drift_layer() -> None:
    """The pipeline runs ingestion, bronze, silver, gold and the features base only: each model's own DAG starts its drift check. The binding gate binds no
    drift layer run and no training run of one, and the bronze DAG's text names no drift DAG. The first DAG waits for each model's route, which starts with that
    model's own drift check."""
    preflight = importlib.import_module("orchestration.ecs_preflight")
    contract = importlib.import_module("orchestration.training_contract")
    require(preflight.CHAIN_LAYERS == ("silver", "gold", "features"), f"the chain layers are {preflight.CHAIN_LAYERS}")
    require("drift" not in (ROOT / "dags/bronze_dag.py").read_text(), "the bronze DAG file names a drift layer")
    rig = Rig()
    with world(rig, PIPELINE_DAG, {"run_id": PIPELINE_RUN, "mode": "real"}) as current:
        require(current.step("bind_code") == "succeeded", "the binding gate failed")
    old_drift = f"drift_{BRONZE_RUN.removeprefix('bronze_')}"
    require(RUN_KEY.format(run=old_drift, name="code_run.json") not in rig.stage.objects, "the binding gate still binds the model-less drift layer's runs")
    require(re.fullmatch(contract.RUN_ID, old_drift) is None, "a drift run without a model is a run ID")


def graph_rules_cover_the_model_drift_trigger() -> None:
    """A model DAG is the one-job chain with one drift trigger behind the gate: the graph rules refuse a model DAG without it, with a second trigger, with a
    trigger behind the job instead of the gate, or with a task after it."""
    graph = importlib.import_module("orchestration.graph")
    for dag_id in MODEL_DAGS:
        reference = graph.reference_graph(dag_id)
        require("trigger_drift" in reference and reference["trigger_drift"].upstream == frozenset({"gate"}), f"{dag_id}'s reference has no drift trigger")

        def rules(broken: dict[str, Any], dag_id: str = dag_id) -> set[str]:
            return {violation.rule for violation in graph.validate_transform_graph(broken, dag_id)}

        require(
            "missing_task" in rules({name: node for name, node in reference.items() if name != "trigger_drift"}), f"{dag_id} without its trigger was accepted"
        )
        require("unexpected_task" in rules({**reference, "trigger_extra": graph.TaskNode(frozenset({"gate"}))}), f"{dag_id} with a second trigger was accepted")
        require("upstream" in rules({**reference, "trigger_drift": graph.TaskNode(frozenset({"job"}))}), f"{dag_id} with a trigger behind the job was accepted")
        require("leaf" in rules({**reference, "tail": graph.TaskNode(frozenset({"trigger_drift"}))}), f"{dag_id} with a task after the trigger was accepted")
    rig = Rig()
    _, base = base_run_passed(rig)
    with world(rig, "features_m1_dag", {"run_id": model_run(base, "m1"), "mode": "real", BASE_RUN_PARAMETER: base}) as current:
        current.run_dag("features_m1_dag.py")
        require(graph.validate_transform_graph(task_graph(current), "features_m1_dag") == [], "the shipped m1 DAG breaks the graph rules")


def the_promotion_dag_deploys_what_the_alias_names() -> None:
    """A promotion and a rollback each end with the serve job: a closed stable request under the DAG run's own run ID, so the API serves the version that the
    alias names. A deployment that fails fails the DAG run by name, a promotion that fails deploys nothing, and a second run of the DAG run joins both jobs."""
    for mode in ("promote", "rollback"):
        rig = Rig()
        for _ in range(2):
            with world(rig, "model_promotion_dag", {**PROMOTE_PARAMS, "mode": mode}) as current:
                states = current.run_dag("model_promotion_dag.py")
            require(set(states.values()) == {"success"} and list(states) == PROMOTION_TASKS, f"{mode}: {states} {current.results}")
            require(rig.tasks_started() == 2, f"{mode}: {rig.tasks_started()} tasks, not the promotion and the deployment")
        moved, deployed = rig.environment(0), rig.environment(1)
        require(json.loads(moved["promote"]["TRAINING_PARAMETERS"])["promotion_mode"] == mode, f"{mode}: the first job is {moved}")
        request = json.loads(deployed["serve"]["SERVING_REQUEST"])
        require(
            request["hai_type"] == PROMOTE_PARAMS["hai_type"] and request["deploy_mode"] == "stable" and request["candidate_version"] is None,
            f"{mode}: the deployment is {request}",
        )
        require((rig.end(PROMOTE_RUN, "serve") or {}).get("outcome") == "succeeded", f"{mode}: the deployment has no success record")
        require(current.results["stable_deploy"]["job"] == "serve", f"{mode}: the evidence is of {current.results['stable_deploy']}")
    rig = Rig()
    rig.ecs.plan = {"serve": 1}
    with world(rig, "model_promotion_dag", {**PROMOTE_PARAMS, "mode": "rollback"}) as current:
        states = current.run_dag("model_promotion_dag.py")
    require(states["evidence"] == "success" and states["stable_deploy"] == "failed" and states["gate"] == "failed", f"a failed deployment: {states}")
    require("stable_deploy failed" in current.results["gate"], f"the gate does not name the deployment: {current.results['gate']}")
    rig = Rig()
    rig.ecs.plan = {"promote": 1}
    with world(rig, "model_promotion_dag", dict(PROMOTE_PARAMS)) as current:
        states = current.run_dag("model_promotion_dag.py")
    require(states["stable_deploy"] == "upstream_failed" and states["gate"] == "failed", f"a failed promotion: {states}")
    require(rig.tasks_started() == 1, "a promotion that failed deployed something")


def promotion_and_serving_dags_run_end_to_end() -> None:
    rig = Rig()
    plan = (
        (
            "model_promotion_dag.py",
            "model_promotion_dag",
            {"run_id": PROMOTE_RUN, "mode": "promote", "hai_type": "HAI_1", "model_version": "3", "mlflow": "aws"},
        ),
        ("serving_deploy_dag.py", "serving_deploy_dag", SERVE_FORM),
    )
    for file, dag_id, params in plan:
        with world(rig, dag_id, params) as current:
            states = current.run_dag(file)
            failed = {name: state for name, state in states.items() if state != "success"}
            require(bool(states) and not failed and current.results["gate"] == "accepted", f"{dag_id} did not finish: {failed} {current.results}")
    require(rig.tasks_started() == 3, f"one task per job was expected: {rig.tasks_started()} tasks")
    for run, job in ((PROMOTE_RUN, "promote"), (SERVE_RUN, "serve")):
        require((rig.end(run, job) or {}).get("outcome") == "succeeded", f"{job} has no success record")
    with world(rig, "serving_deploy_dag", SERVE_FORM) as current:
        current.run_dag("serving_deploy_dag.py")
    require(rig.tasks_started() == 3, "a second run of the same serving DAG run launched again")


def orchestration_imports(name: str) -> set[str]:
    """The orchestration modules that ``orchestration/<name>.py`` imports, at the top or inside a function."""
    found: set[str] = set()
    for node in ast.walk(ast.parse((ROOT / "orchestration" / f"{name}.py").read_text())):
        if isinstance(node, ast.ImportFrom) and node.module == "orchestration":
            found |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("orchestration."):
            found.add(node.module.split(".")[1])
    return found


def script_imports(path: Path) -> set[str]:
    """The files below ``scripts/`` that a module imports, at the top or inside a function: ``from scripts.a import b`` names ``scripts/a/b.py`` when that
    file exists, else ``scripts/a.py``."""
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.ImportFrom) and node.module and (node.module == "scripts" or node.module.startswith("scripts.")):
            base = node.module.replace(".", "/")
            for alias in node.names:
                found.add(f"{base}/{alias.name}.py" if (ROOT / base / f"{alias.name}.py").is_file() else f"{base}.py")
    return found


def launch_modules_are_in_the_mount_list() -> None:
    text = (ROOT / "infra/services/airflow.tf").read_text()
    mounted = set(MOUNT.findall(text)) | set(LAUNCH_MOUNT.findall(text))
    needed, queue = set(), ["airflow_steps", "dag_runtime"]
    while queue:
        name = queue.pop()
        if name not in needed:
            needed.add(name)
            queue.extend(orchestration_imports(name))
    lacking = sorted(f"{name}.py" for name in needed if f"{name}.py" not in mounted)
    require(not lacking, f"the launch modules {lacking} are not in the Airflow mount list")
    wanted, queue_ = set(), [f"orchestration/{name}.py" for name in needed]
    while queue_:
        path = queue_.pop()
        for imported in script_imports(ROOT / path):
            if imported not in wanted and (ROOT / imported).is_file() and not imported.endswith("__init__.py"):
                wanted.add(imported)
                queue_.append(imported)
    unmounted = sorted(path for path in wanted if f"/opt/hai/{path}" not in text and path not in text)
    require(not unmounted, f"the scripts {unmounted} that the launch modules import are not in the Airflow mount list")
    for path in (
        "config/orchestration/ecs_broker_jobs.json",
        "config/orchestration/ecs_broker_jobs.schema.json",
        "config/orchestration/host_jobs.json",
        "config/orchestration/direct_jobs.json",
        "config/orchestration/ecs_launch.json",
        "config/lakehouse/bronze_tables.json",
        "scripts/lakehouse/bronze_dispatch.py",
    ):
        require(path in text, f"{path} is not in the Airflow mount list")


def host_table_matches_the_job_table() -> None:
    preflight = importlib.import_module("orchestration.ecs_preflight")
    table, host = preflight.load_tables(ROOT)
    require(set(host["jobs"]) == set(table["jobs"]), f"the host table and the job table name other jobs: {set(host['jobs']) ^ set(table['jobs'])}")
    for name, need in host["jobs"].items():
        require(
            all(isinstance(need[key], int) and need[key] >= 0 for key in ("cpu_units", "memory_mib", "scratch_gib")) and need["cpu_units"] <= 3072,
            f"{name}: {need}",
        )
    shipped = {found.group(1) for path in (ROOT / "dags").glob("*.py") if "dag_runtime" in path.read_text() and (found := DAG_ID.search(path.read_text()))}
    require(shipped <= set(host["dags"]), f"DAG files with no family in the host table: {shipped - set(host['dags'])}")
    require(set(host["dags"].values()) <= set(table["jobs"]) | {"chain"}, "a DAG names a family that is not a job")


def host_table_agrees_with_the_reservations() -> None:
    """The launcher's fit check must ask for what ECS reserves. A family without ``reserve`` reserves the whole job room, so its row says 3072 units and
    the services default job cap; a family with ``reserve`` reserves the row's own size, which infra/jobs/host_sets.tf reads from this same file. A row that
    disagrees (CPU below the room, a reserve above the room, a missing size) is refused when the table loads."""
    preflight = importlib.import_module("orchestration.ecs_preflight")
    _, host = preflight.load_tables(ROOT)
    cap_found = re.search(r'variable "host_job_cap_mib" \{.*?default\s*=\s*(\d+)', (ROOT / "infra/services/variables.tf").read_text(), re.DOTALL)
    room_found = re.search(r'variable "job_cpu_units" \{.*?default\s*=\s*(\d+)', (ROOT / "infra/services/host_capacity.tf").read_text(), re.DOTALL)
    require(cap_found is not None and room_found is not None, "the services job cap or job CPU default was not found")
    cap, room = int((cap_found or ["", "0"])[1]), int((room_found or ["", "0"])[1])
    require(
        room == JOB_ROOM_CPU and cap == JOB_ROOM_MIB,
        f"the services defaults are {room} units and {cap} MiB, not the job room {JOB_ROOM_CPU} and {JOB_ROOM_MIB}",
    )
    for name, need in host["jobs"].items():
        if not need.get("reserve"):
            require(
                (need["cpu_units"], need["memory_mib"]) == (room, cap), f"{name} reserves the whole job room ({room} units, {cap} MiB) but its row says {need}"
            )
    mutations: dict[str, Callable[[dict[str, Any]], object]] = {
        "a whole-room family below the room's CPU": lambda jobs: jobs["features"].update(cpu_units=2048),
        "a whole-room family with another memory": lambda jobs: jobs["silver"].update(memory_mib=8192),
        "a reserve above the room's CPU": lambda jobs: jobs["features_m1"].update(cpu_units=4096),
        "a reserve above the job cap": lambda jobs: jobs["features_m2"].update(memory_mib=30000),
        "a reserve with no memory": lambda jobs: jobs["features_m3"].pop("memory_mib"),
        "a container variable that is not a name": lambda jobs: jobs["metadata"]["containers"]["ingest"].append({"name": "RUN_ID"}),
    }
    for label, mutate in mutations.items():
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            shutil.copytree(ROOT / "config/orchestration", root / "config/orchestration")
            path = root / "config/orchestration/host_jobs.json"
            document = json.loads(path.read_text())
            mutate(document["jobs"])
            path.write_text(json.dumps(document))
            error = refuses(LaunchRefused, partial(preflight.load_tables, root))
            require("host_jobs.json" in str(error), f"{label} was not named by the table check")
    slot_mutations: dict[str, Callable[[dict[str, Any]], object]] = {
        "no training slots": lambda table: table.pop("training_slots"),
        "a model in no slot": lambda table: table["training_slots"]["queue"].remove("m5"),
        "a model in two slots": lambda table: table["training_slots"]["long"].append("m1"),
        "an unknown slot": lambda table: table["training_slots"].update(spare=table["training_slots"].pop("long")),
        "an empty slot": lambda table: table["training_slots"].update(long=[], queue=[*table["training_slots"]["queue"], "m4"]),
        "a model that is not a name": lambda table: table["training_slots"]["queue"].__setitem__(0, 1),
    }
    for label, mutate in slot_mutations.items():
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            shutil.copytree(ROOT / "config/orchestration", root / "config/orchestration")
            path = root / "config/orchestration/host_jobs.json"
            document = json.loads(path.read_text())
            mutate(document)
            path.write_text(json.dumps(document))
            error = refuses(LaunchRefused, partial(preflight.load_tables, root))
            require("training_slots" in str(error), f"{label} was not named by the table check")
    # Values of the wrong JSON type where the check reads names: each is refused with the table check's own message, never with a type error.
    shape_mutations: dict[str, Callable[[dict[str, Any]], object]] = {
        "a like that is not a name": lambda table: table["jobs"]["train_m1"].update(like=["train"]),
        "a DAG's family that is not a name": lambda table: table["dags"].update(training_dag=["train"]),
        "a log container that is not a name": lambda table: table["jobs"]["metadata"].update(log_container=["ingest"]),
    }
    for label, mutate in shape_mutations.items():
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            shutil.copytree(ROOT / "config/orchestration", root / "config/orchestration")
            path = root / "config/orchestration/host_jobs.json"
            document = json.loads(path.read_text())
            mutate(document)
            path.write_text(json.dumps(document))
            error = refuses(LaunchRefused, partial(preflight.load_tables, root))
            require("host_jobs.json" in str(error), f"{label} was not named by the table check")


# The host scratch volume: scratch_volume_gb of infra/platform (60 GiB, PR 83, owner decision of Oct 30 to Nov 3 2026). The filesystem keeps about 5 GiB, so
# a job may ask for at most 55 GiB of free space, or its launch can never fit and ends failed_closed after the fit window.
HOST_SCRATCH_GIB = 60
SCRATCH_RESERVE_GIB = 5


def every_family_fits_the_host_scratch_volume() -> None:
    preflight = importlib.import_module("orchestration.ecs_preflight")
    _, host = preflight.load_tables(ROOT)
    too_big = {name: need["scratch_gib"] for name, need in host["jobs"].items() if need["scratch_gib"] > HOST_SCRATCH_GIB - SCRATCH_RESERVE_GIB}
    require(not too_big, f"these families ask for more scratch than the {HOST_SCRATCH_GIB} GiB host volume can free: {too_big}")
    note = str(host.get("scratch_note", ""))
    require("measured" in note and str(HOST_SCRATCH_GIB) in note, f"the host table does not say that a measured host layer run sets the final sizes: {note!r}")


def missing_launch_module_is_named() -> None:
    rig = Rig()

    def without_the_module(name: str) -> ModuleType:
        raise ImportError(f"No module named {name!r}")

    with (
        world(rig, "silver_transform_dag", SILVER) as current,
        mock.patch.object(current.runtime, "importlib", SimpleNamespace(import_module=without_the_module)),
    ):
        error = refuses(RuntimeError, lambda: current.step("pin_bronze"))
    require("not in this container's mounts" in str(error) and not rig.ecs.calls, f"a container without the module did not say so: {error}")


def services_come_from_named_environment() -> None:
    steps = importlib.import_module("orchestration.airflow_steps")
    with mock.patch.dict("os.environ", {}, clear=True):
        error = refuses(Exception, steps.services)
    require("is not set" in str(error) and "AWS_REGION" in str(error), f"a missing setting is not named: {error}")


def scratch_usage_counts_only_what_it_can_read() -> None:
    """Admission credits the bytes in the launching family's own scratch folder, measured through Airflow's read-only
    mount. A folder the reader cannot open counts as zero (never more than it can see), a link is not followed, and a family without a folder holds 0."""
    steps = importlib.import_module("orchestration.airflow_steps")
    with tempfile.TemporaryDirectory() as folder, tempfile.TemporaryDirectory() as outside:
        root = Path(folder)
        (root / "train" / "work").mkdir(parents=True)
        (root / "train" / "work" / "model.bin").write_bytes(b"x" * 2**20)
        (root / "train" / "tmp" / "private").mkdir(parents=True)
        (root / "train" / "tmp" / "private" / "hidden.bin").write_bytes(b"x" * 4 * 2**20)
        (Path(outside) / "big.bin").write_bytes(b"x" * 8 * 2**20)
        (root / "train" / "work" / "link").symlink_to(Path(outside) / "big.bin")
        (root / "silver").mkdir()
        (root / "train" / "tmp" / "private").chmod(0)
        try:
            usage = steps.scratch_usage(root, ["train", "silver", "gold"])
        finally:
            (root / "train" / "tmp" / "private").chmod(0o700)
    require(set(usage) == {"train", "silver", "gold"} and usage["silver"] == 0 and usage["gold"] == 0, f"the families are not all measured: {usage}")
    ceiling = 7 * 2**20 if os.geteuid() == 0 else 3 * 2**20  # root reads the private folder too; the link's 8 MiB never counts
    require(2**20 <= usage["train"] < ceiling, f"the train folder is not its readable bytes (a private folder or a link was counted): {usage['train']}")


def scratch_usage_needs_search_permission_on_the_root() -> None:
    """The live host failure: Airflow (uid 50000) reads the scratch root through a read-only mount. With the root at 0700 for another owner, ``is_dir``
    on a family folder raises PermissionError, so the fit probe fails closed. With the root at 0711 (traverse without listing) the sizes come back."""
    if os.geteuid() == 0:
        return  # root passes every permission check, so the failure cannot be reproduced
    steps = importlib.import_module("orchestration.airflow_steps")
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder) / "job_scratch"
        (root / "train" / "work").mkdir(parents=True)
        (root / "train" / "work" / "model.bin").write_bytes(b"x" * 2**20)
        (root / "silver").mkdir()
        try:
            root.chmod(0o600)  # no search bit: the family folders cannot be reached
            refuses(PermissionError, lambda: steps.scratch_usage(root, ["train", "silver"]))
            root.chmod(0o711)  # the search bit that other users get on the host root
            usage = steps.scratch_usage(root, ["train", "silver", "gold"])
        finally:
            root.chmod(0o700)
    require(set(usage) == {"train", "silver", "gold"} and usage["silver"] == 0 and usage["gold"] == 0, f"the families are not all measured: {usage}")
    require(usage["train"] >= 2**20, f"the train folder's bytes are not counted through a 0711 root: {usage['train']}")


def services_build_the_session_adapter() -> None:
    """The Airflow image builds the adapter with ``EcsAdapter.from_session``: reads and RunTask go through two ECS clients, and no cloud call is made."""
    steps = importlib.import_module("orchestration.airflow_steps")
    asked: list[tuple[str, bool]] = []
    fake = FakeEcs()

    class Session:
        def __init__(self, region_name: str) -> None:
            self.region = region_name

        def client(self, name: str, config: Any = None) -> Any:
            asked.append((name, config is not None))
            return fake if name == "ecs" else FakeLogs() if name == "logs" else FakeS3()

    with tempfile.TemporaryDirectory() as scratch:
        environment = launch_environment(scratch)
        provider = SimpleNamespace(BrokerlessEcsRunTaskOperator=StandInLaunchOperator)
        with (
            mock.patch.dict("os.environ", environment, clear=True),
            mock.patch.dict(sys.modules, {"orchestration.ecs_launch_provider": provider}),
            mock.patch("boto3.session.Session", Session),
        ):
            built = steps.services()
    require(
        sorted(name for name, _ in asked).count("ecs") == 2 and all(configured for _, configured in asked),
        f"the clients are not made with their own configs: {asked}",
    )
    require(
        built.launcher.adapter.sender is fake and built.cluster == environment["HAI_LAUNCH_CLUSTER"] and not fake.calls,
        "the adapter or the cluster is wrong, or a cloud call was made",
    )
    require(
        built.definition("silver") == "example-hai_launch_family_prefixsilverexample-hai_launch_family_suffix",
        f"the host definition is wrong: {built.definition('silver')}",
    )
    usage = built.launcher.scratch_usage
    require(usage is not None, "the launcher has no reader of the scratch folders, so a family's own leftovers block it")


def metadata_uses_the_host_containers() -> None:
    """The host metadata definition has one client container, ``ingest``. The launch sends overrides for it alone and reads its log, and the fake ECS
    refuses an override for a container the definition lacks, as ECS does. The job table names the same one container."""
    probe = FakeEcs()
    probe.definitions = {"example_job_metadata_host_dev": frozenset({"ingest"})}
    error = refuses(
        ClientError,
        lambda: probe.run_task(
            cluster=CLUSTER,
            taskDefinition="example_job_metadata_host_dev",
            count=1,
            clientToken="stand-in-token",
            capacityProviderStrategy=[{"capacityProvider": "stand-in_host", "weight": 1}],
            overrides={"containerOverrides": [{"name": "a_container_the_definition_lacks", "environment": []}]},
        ),
    )
    require("a_container_the_definition_lacks" in str(error) and not probe.tasks, f"the fake took an override for a container its definition lacks: {error}")
    rig = Rig()
    run = "metadata_0f0f0f0f"
    features_run = "features_feed0001"
    with world(rig, "metadata_ingest_dag", {"run_id": run, "mode": "real", "features_run": features_run}) as current:
        require(current.step("metadata_run") == "succeeded", "the metadata job did not pass")
    values = rig.environment()
    require(
        values == {"ingest": {"RUN_ID": run, "POLARIS_URI": POLARIS, "FEATURES_RUN": features_run, "MLFLOW_TRACKING_URI": MLFLOW}},
        f"the metadata overrides are not the host container's, with the features run of the form: {values}",
    )
    for missing in (None, "latest", "", "20261104T120000Z-feed0001"):
        bad = SubmissionRequest("metadata_run", run, "real", 1, "metadata_ingest_dag", "metadata_run", "manual__test", missing)
        error = refuses(LaunchRefused, lambda bad=bad: Rig().preflight.prepare(bad))
        require("FEATURES_RUN" in str(error) and "latest" in str(error), f"the features run {missing!r} was not refused by name: {error}")
    request = SubmissionRequest("metadata_run", run, "real", 1, "metadata_ingest_dag", "metadata_run", "manual__test", features_run)
    spec = rig.preflight.prepare(request)
    require(spec is not None and spec.log_container == "ingest", f"the metadata log is not read from the host container: {spec}")
    table = json.loads((ROOT / "config/orchestration/ecs_broker_jobs.json").read_text())["jobs"]["metadata"]
    require(
        set(table["containers"]) == {"ingest"} and table["log_container"] == "ingest",
        "the job table's metadata containers are not the host container",
    )


RUNTIME_NAMES = ("submit_and_wait", "from_session", "hai_job_launch_mode")


def dags_hold_no_broker_client() -> None:
    """No DAG file and not the DAG runtime import a broker module or name a broker client, and ``run_step`` hands its request to the launch library alone."""
    for path in [ROOT / "orchestration/dag_runtime.py", *sorted((ROOT / "dags").glob("*.py"))]:
        text = path.read_text()
        tree = ast.parse(text)
        named = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)} | {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
        reached = sorted((named & set(RUNTIME_NAMES)) | {name for name in RUNTIME_NAMES if f'"{name}"' in text})
        require(not reached, f"{path.relative_to(ROOT)} reaches the broker: {reached}")
    rig = Rig()
    sent: list[tuple[str, str]] = []

    def recorded(request: SubmissionRequest, context: Any, selections: Any) -> str:
        sent.append((request.template, request.dag_id))
        return "succeeded"

    with (
        world(rig, "silver_transform_dag", SILVER) as current,
        mock.patch.object(importlib.import_module("orchestration.airflow_steps"), "launch_step", recorded),
    ):
        require(current.step("pin_bronze") == "succeeded", "the step did not return the launch library's state")
    require(sent == [("pin_bronze", "silver_transform_dag")] and not rig.ecs.calls, f"the step did not go to the launch library alone: {sent}")


def host_definitions_hold_the_init_step_and_the_layer_guards() -> None:
    """The containers that Terraform plans for the host definitions are the ones the job table expects: the init step first and wiping the family's scratch
    folders, then the containers of the table row (the host table's where it names them), then the guard for the three layer jobs only."""
    table, host = importlib.import_module("orchestration.ecs_preflight").load_tables(ROOT)
    planned = host_planned_containers()
    # Eleven host twins (nine jobs, the bronze stage job and the source_objects job), the six model sets and the five training families beside train planned
    # by infra/jobs/host.tf, and the publisher's own host definition (pinned from feat/run3-route-direct's plan).
    require(set(planned) == set(table["jobs"]) and len(planned) == 23, f"twenty-three host families were expected: {sorted(planned)}")
    for job, row in table["jobs"].items():
        expected = [
            "init",
            *(host["jobs"].get(job, {}).get("containers") or row["containers"]),
            *(["guard"] if host["jobs"][job].get("like", job) in LAYER_JOBS else []),
        ]
        require(planned[job]["containers"] == expected, f"the {job} host definition holds {planned[job]['containers']}, expected {expected}")
        require(
            planned[job]["start_with_scratch_wipe"] == ["init"],
            f"the {job} host definition does not start with its scratch wipe in the init step: {planned[job]}",
        )
    require(
        host_definitions()["example_job_metadata_host_dev"] == frozenset({"init", "ingest"}),
        "the metadata host definition is not the init step and its one client",
    )


def ingestion_dag_runs_the_publisher_on_the_host() -> None:
    """ingestion_dag is one chain of four tasks: the Run 3 publisher job launches once on its host definition, with the run kind and the capture root of the
    DAG run and nothing staged for it but its code. A trigger that names neither gets the bootstrap kind under raw/. The DAG starts no run after it: the first
    DAG runs the later stages."""
    for trigger, kind, root in (
        ({"run_id": PUBLISHER_RUN, "mode": "real"}, "bootstrap", "raw/"),
        ({"run_id": PUBLISHER_RUN, "mode": "real", "run_kind": "monthly", "capture_root": PUBLISHER_TEST_ROOT}, "monthly", PUBLISHER_TEST_ROOT),
    ):
        rig = Rig()
        with world(rig, "ingestion_dag", dict(trigger)) as current:
            states = current.run_dag("ingestion_dag.py")
        require(
            states == {"preflight": "success", "job": "success", "evidence": "success", "gate": "success"},
            f"the ingestion chain did not pass: {states}",
        )
        started = [(dag, run_id) for dag, run_id, _ in current.dag_runs]
        require(started == [], f"the ingestion DAG started {started} under {root}")
        sent = [arguments for name, arguments in rig.ecs.calls if name == "run_task"]
        require(len(sent) == 1 and sent[0]["taskDefinition"] == "example_job_publisher_host_dev", f"the publisher did not run once on the host: {sent}")
        run = rig.environment()["run"]
        require(
            run
            == {
                "RUN_ID": PUBLISHER_RUN,
                "CODE_SHA256": DIGEST,
                "PUBLISHER_RUN_KIND": kind,
                "HAI_CAPTURE_ROOT": root,
                "HAI_DEADLINE_UTC": run["HAI_DEADLINE_UTC"],
            },
            f"the run container did not get its code digest, the run kind and the capture root alone: {run}",
        )
        require(rig.environment()["fetch"]["CODE_SHA256"] == DIGEST, "the fetch container did not get the staged code digest")
        end = rig.end(PUBLISHER_RUN, "publisher")
        require(end is not None and end["outcome"] == "succeeded", f"the launch record does not say the publisher passed: {end}")
        require(
            not any("publisher_request" in entry or "inputs/publisher" in entry for entry in rig.stage.log),
            f"the launch read a staged publisher file: {rig.stage.log}",
        )


def ingestion_dag_form_refuses_a_capture_root_it_does_not_list() -> None:
    """Airflow refuses the trigger at the form, before any task, when the root is not raw/ or one test folder, and the form holds only the run, the mode, the
    kind and the root. The stand-in checks types and patterns; the kinds are an enum, which the real image check (real_image_dags.form_check) and the launch
    refuse."""
    base = {"run_id": PUBLISHER_RUN, "mode": "real"}
    for label, trigger in (
        ("a root without its slash", base | {"capture_root": "raw"}),
        ("another folder", base | {"capture_root": "lakehouse/"}),
        ("a test folder without a run id", base | {"capture_root": "ingestion_test/t1/"}),
        ("a test folder inside raw", base | {"capture_root": f"raw/{PUBLISHER_TEST_ROOT}"}),
        ("a root with a line break", base | {"capture_root": "raw/\n"}),
    ):
        rig = Rig()
        with world(rig, "ingestion_dag", dict(trigger)) as current:
            error = refuses(FormRefused, partial(current.run_dag, "ingestion_dag.py"))
            require(not current.states, f"{label}: a task ran after the refused form")
        require(not rig.ecs.calls and not rig.records.objects, f"{label}: the refused form reached the cloud or the launch records: {error}")
    declared = ingestion_form()
    require(
        set(declared) == {"run_id", "mode", "run_kind", "capture_root"},
        f"the form holds other fields than the run, the mode, the kind and the root: {declared}",
    )


def ingestion_form() -> dict[str, Any]:
    """The parameters of the shipped ingestion_dag form, as the stand-in reads them."""
    rig = Rig()
    with world(rig, "ingestion_dag", dict(PUBLISHER_PARAMS)) as current:
        current.run_dag("ingestion_dag.py")
    return dict(current.dag_settings["params"])


def publisher_request_is_checked_and_bound() -> None:
    """The launch step refuses a kind or root it does not list before any record or cloud call, runs a good one once and refuses another kind or root for
    a run that launched."""
    rig = Rig()
    with world(rig, "ingestion_dag", dict(PUBLISHER_PARAMS)) as current:
        for label, changes in (
            ("a retry kind", {"run_kind": "retry"}),
            ("no kind", {"run_kind": ""}),
            ("a root without its slash", {"capture_root": "raw"}),
            ("a test folder without a run id", {"capture_root": "ingestion_test/t1/"}),
            ("a root that leaves its folder", {"capture_root": "ingestion_test/../raw/"}),
        ):
            current.params.update(PUBLISHER_PARAMS | changes)
            refuses(LaunchRefused, partial(current.step, "publisher_run"))
            require(not rig.ecs.calls and not rig.records.objects, f"{label}: a refused request reached the cloud or the launch records")
        for root in ("", "ingestion_test/", "ingestion_test/x/", "raw", "lakehouse/"):
            current.params.update(PUBLISHER_PARAMS | {"capture_root": root})
            error = refuses(LaunchRefused, partial(current.step, "publisher_run"))
            require("wrong_capture_root" in str(error), f"capture root {root!r} was not refused by name: {error}")
        require(not rig.ecs.calls, "a bad publisher request reached the cloud")
        current.params.update(PUBLISHER_PARAMS)
        require(current.step("publisher_run") == "succeeded", "a good publisher request did not run")
        values = rig.environment()["run"]
        require(values["PUBLISHER_RUN_KIND"] == "bootstrap" and values["HAI_CAPTURE_ROOT"] == "raw/", f"the checked request did not reach the task: {values}")
        require(
            not any(name.startswith("PUBLISHER_") and name != "PUBLISHER_RUN_KIND" for name in values),
            f"the run container got a variable of the earlier flow: {values}",
        )
        current.params.update(PUBLISHER_PARAMS | {"run_kind": "monthly"})
        error = refuses(LaunchRefused, lambda: current.step("publisher_run", 2))
        require("bound" in str(error) and rig.tasks_started() == 1, f"another kind on a retry was not refused: {error}")
        current.params.update(PUBLISHER_PARAMS | {"capture_root": PUBLISHER_TEST_ROOT})
        error = refuses(LaunchRefused, lambda: current.step("publisher_run", 2))
        require("bound" in str(error) and rig.tasks_started() == 1, f"another root on a retry was not refused: {error}")


def publisher_request_is_refused_before_any_cloud_read() -> None:
    """A malformed publisher request ends in a refusal with no cloud call at all: no launch hold read, no host cap read, no staged-input read, no launch
    record and no ECS call, and an unreadable code binding cannot hold the refusal back for the bounded wait."""
    prior = {"inputs_sha256": "a" * 64, "prior_state": None}
    forms: tuple[tuple[str, dict[str, Any], dict[str, Any] | None], ...] = (
        ("a retry kind", {"run_kind": "retry"}, None),
        ("an empty kind", {"run_kind": ""}, None),
        ("a root without its slash", {"capture_root": "raw"}, None),
        ("a test folder without a run id", {"capture_root": "ingestion_test/t1/"}, None),
        ("a run id that is not a run id", {"run_id": "run_a"}, None),
        ("a run id with a line break", {"run_id": PUBLISHER_RUN + "\n"}, None),
        ("an inputs archive and a prior state", {}, {"kind": "bootstrap", "capture_root": "raw/", **prior}),
        ("an extra key", {}, {"kind": "bootstrap", "capture_root": "raw/", "hosts": "all"}),
        ("no root", {}, {"kind": "bootstrap"}),
    )
    for unreadable in (False, True):
        for label, changes, record in forms:
            rig = Rig()
            holds: list[str] = []

            def hold(holds: list[str] = holds) -> str:
                holds.append("the launch hold was read")
                return "clear"

            rig.preflight.host_launch_hold = hold

            def denied(**_arguments: Any) -> dict[str, Any]:
                raise client_error("AccessDenied", "GetObject")

            started = rig.time.now
            binding = mock.patch.object(rig.stage, "get_object", denied) if unreadable else nullcontext()
            with binding, world(rig, "ingestion_dag", dict(PUBLISHER_PARAMS) | changes) as current:
                if record is None:
                    refuses(LaunchRefused, partial(current.step, "publisher_run"))
                else:
                    request = replace(step_request_of(current), publisher=record)
                    refuses(LaunchRefused, partial(rig.preflight.prepare, request))
            where = f"{label}, binding {'unreadable' if unreadable else 'readable'}"
            require(not holds and rig.cap_reads == 0, f"{where}: the refusal came after a hold or cap read: {holds}, {rig.cap_reads}")
            require(not rig.aws_calls(), f"{where}: the refusal came after cloud calls: {rig.aws_calls()}")
            require(rig.time.now == started, f"{where}: the refusal waited {rig.time.now - started} virtual seconds")
            require(not rig.records.objects and not rig.ecs.calls, f"{where}: a launch record or an ECS call followed")


def step_request_of(current: World) -> SubmissionRequest:
    """The request that the current task of the publisher step would send."""
    current.enter("publisher_run")
    return current.runtime.step_request("publisher_run", current.context)


def publisher_host_definition_matches_the_job_table() -> None:
    """The host table, the job table and the pinned publisher host definition name the same containers and variables as the launch request sets."""
    table, host = importlib.import_module("orchestration.ecs_preflight").load_tables(ROOT)
    planned = json.loads(PUBLISHER_HOST_DEFINITION.read_text())["publisher"]
    job = table["jobs"]["publisher"]
    require(
        planned["containers"] == ["init", "fetch", "run"] and set(job["containers"]) == {"fetch", "run"}, f"the publisher containers differ: {planned}, {job}"
    )
    require(job["log_container"] == "run" and job["acceptance"] == ["run"] and job["deadline_seconds"] == 86_400, f"the publisher job row is wrong: {job}")
    require(table["steps"]["publisher_run"] == "publisher" and "publisher" in host["jobs"], "the publisher step or its host row is missing")
    require(
        job["containers"]["run"]
        == ["RUN_ID", "CODE_SHA256", "PUBLISHER_RUN_KIND", "HAI_CAPTURE_ROOT", "PUBLISHER_ORIGINAL_RUN", "PUBLISHER_RETRY_DAY", "HAI_DEADLINE_UTC"]
        and job.get("needs_publisher_run_request") is True,
        f"the publisher run container does not take its code digest, the run kind, the capture root and the retry variables alone: {job}",
    )


def publisher_host_definition_passes_the_launch_preflight() -> None:
    """The publisher host revision as Terraform plans it (the label of its init container and its task memory, pinned in publisher_host_definition.json)
    passes the same capacity check as every host job revision, so the preflight cannot refuse a revision the jobs stack registers. The two shapes that
    refused the first live launch are refused: a revision without the label, and one whose task memory is not the job memory of its binding."""
    planned = json.loads(PUBLISHER_HOST_DEFINITION.read_text())["publisher"]
    memory, label = planned["memory_mib"], planned["init_labels"]["hai.host_capacity"]
    family = "example_job_publisher_host_dev"
    own = OWN_SIZES["publisher"]["memory_mib"]  # the publisher keeps its own size: its row in the host table is the one source
    require(
        label == BINDING.replace(f"job_memory_mib={JOB_MEMORY}", f"job_memory_mib={own}") and memory == own,
        f"the pinned publisher revision is not bound to the rig's capacity at its own memory: {memory}, {label}",
    )
    rig = Rig()
    revision, job_memory = rig.preflight.checked_revision("publisher", JOB_MEMORY)
    require((revision, job_memory) == (rig.bound[family], memory), f"the planned publisher revision did not pass the check: {revision}, {job_memory}")
    for other_memory, other_label, named in (
        (memory, None, "carries no host capacity binding"),
        (JOB_MEMORY, label, f"{JOB_MEMORY} MiB of task memory, but its binding gives a job {memory} MiB"),
    ):
        rig = Rig()
        rig.ecs.register(family, other_memory, other_label)
        error = refuses(LaunchRefused, partial(rig.preflight.checked_revision, "publisher", JOB_MEMORY))
        require(named in str(error), f"the refusal does not say {named!r}: {error}")


HTTP_LINEAGE = {
    "OPENLINEAGE__TRANSPORT__TYPE": "hai_lineage.http_transport.UtcHttpTransport",  # as infra/services/airflow.tf sets it
    "OPENLINEAGE__TRANSPORT__URL": "http://10.0.0.5:8585",
    "OPENLINEAGE__TRANSPORT__ENDPOINT": "api/v1/openlineage/lineage",
    "OPENLINEAGE__TRANSPORT__TIMEOUT": "5",
}


def extractor_manager_facets(task: Any, state: str, instance: Any) -> Any:
    """What the OpenLineage provider's extractor manager gets from a task (apache-airflow-providers-openlineage 2.20.1, ``get_extractor_class`` and the
    default extractor): no extractor is registered for a decorated Python task's type, so the default one serves a task only when the task itself has a
    ``get_openlineage_facets_on_<state>`` method, and the facets are what that method returns. The real manager is not run: Airflow is not installed here."""
    methods = {name: getattr(task, f"get_openlineage_facets_on_{name}", None) for name in ("start", "complete", "failure")}
    method = methods[state] if any(callable(found) for found in methods.values()) else None
    return method(instance) if callable(method) else None


def job_task_hands_the_listener_its_lineage() -> None:
    """The job task that a collapsed DAG registers carries the lineage of the launch it runs, so the provider's listener gets the run facet with the state of
    the job's versions when the task succeeds or fails (no dataset: the layer's tables travel in per-table events). A task whose preflight refused gives
    none."""
    from dataclasses import replace

    from orchestration import ecs_lineage
    from scripts.lakehouse import manifest_source
    from scripts.orchestration.ecs_lineage_cases import RUN_OF, template_bucket

    run = RUN_OF["silver"]
    steps = importlib.import_module("orchestration.airflow_steps")
    params = {"run_id": run, "mode": "real"}

    def staged(_evidence: Any, _code_run: str, _digest: str) -> Any:
        """The staged archive's manifest of the run, made from the declaration files of this checkout under the revision the run's identity record names (the
        rig's launch binds a digest that no archive has; the archive's own checks are the lineage cases')."""
        return manifest_source.from_checkout(ROOT, "a" * 40)

    def run_dag(rig: Rig, mode: str = "real") -> tuple[dict[str, Any], Any]:
        rig.stage_runs(run)
        bucket = template_bucket()
        identity = {
            "run_id": run,
            "layer": "silver",
            "mode": "real",
            "code_run": "bronze_abcdef10",
            "code_sha256": DIGEST,
            "git_revision": "a" * 40,
        }
        bucket.objects[f"lakehouse/layer_runs/silver/{run}/layer_run.json"] = json.dumps(identity).encode()
        evidence = ecs_lineage.S3Evidence(bucket, BUCKET)
        rig.services = replace(rig.services, lineage=steps.lineage_factory(evidence, rig.launcher.store))
        with (
            mock.patch.object(ecs_lineage, "staged_manifest", staged),
            mock.patch.dict("os.environ", HTTP_LINEAGE),
            world(rig, "silver_transform_dag", {**params, "mode": mode}) as current,
        ):
            current.run_dag("silver_transform_dag.py")
            nodes = {node.task_id: node for node in current.built}
            instance = current.context["ti"]
            found = {state: extractor_manager_facets(nodes["job"], state, instance) for state in ("complete", "failure")}
            return found, {name: extractor_manager_facets(nodes[name], "complete", instance) for name in ("preflight", "evidence", "gate")}

    found, others = run_dag(Rig())
    complete = found["complete"]
    require(complete is not None, "the provider's extractor manager got no lineage from the job task")
    require(
        complete["inputs"] == [] and complete["outputs"] == [],
        f"a layer's task facets name no dataset, its tables travel in their own events: {complete['run_facets']}",
    )
    require(complete["run_facets"]["haiLaunch"]["snapshotState"] == "complete", f"facet {complete['run_facets']['haiLaunch']}")
    failure = found["failure"]
    require(failure is not None and failure["outputs"] == [] and failure["inputs"] == [], f"on failure: {failure}")
    require(all(value is None for value in others.values()), f"a task that launches nothing handed over lineage: {others}")
    refused, _ = run_dag(Rig(), "publish_fixture")
    require(refused["complete"] is None and refused["failure"] is None, f"a task whose preflight refused launched nothing: {refused}")
    require("airflow_lineage_http_enabled" in (ROOT / "infra/services/airflow.tf").read_text(), "the HTTP lineage setting is not in the Airflow service")


def model_set_jobs_hand_over_the_lineage_of_the_features_layer() -> None:
    """Each model set's features DAG launches in its own family (``features_m1`` to ``features_m6``) and, with the production lineage factory installed, its
    job task hands the listener a ``haiLaunch`` facet of the features layer and its evidence step reaches the per-table event dispatch under that family,
    which is the family of its launch records."""
    from dataclasses import replace

    from orchestration import ecs_lineage
    from scripts.orchestration.ecs_lineage_cases import template_bucket

    steps = importlib.import_module("orchestration.airflow_steps")
    rig = Rig()
    _, base = base_run_passed(rig)
    evidence = ecs_lineage.S3Evidence(template_bucket(), BUCKET)
    rig.services = replace(rig.services, lineage=steps.lineage_factory(evidence, rig.launcher.store), evidence=evidence)
    sent: list[str] = []
    seen: dict[str, Any] = {}

    def record(*args: Any) -> None:
        sent.append(str(args[2]))

    with mock.patch.dict("os.environ", HTTP_LINEAGE), mock.patch.object(steps, "send_job_table_events", record):
        for dag_id, model in MODEL_DAGS.items():
            run = model_run(base, model)
            with world(rig, dag_id, {"run_id": run, "mode": "real", BASE_RUN_PARAMETER: base}) as current:
                current.run_dag(f"{dag_id}.py")
                require(current.results.get("gate") == "accepted", f"{dag_id} did not pass: {current.results}")
                nodes = {node.task_id: node for node in current.built}
                seen[model] = extractor_manager_facets(nodes["job"], "complete", current.context["ti"])
    for model, facets in seen.items():
        require(facets is not None, f"the job task of model set {model} handed the listener no lineage")
        launch = facets["run_facets"]["haiLaunch"]
        require(launch["job"] == "features" and launch["attempt"] == 1, f"the facet of model set {model} names {launch}")
        require(
            "not a job" not in str(launch.get("refusal", "")) and "not a job" not in str(launch),
            f"the model set {model} is refused as an unknown job: {launch}",
        )
    require(sorted(sent) == [f"features_{model}" for model in MODEL_DAGS.values()], f"the table events were dispatched for {sent}")


def model_set_lineage_reads_the_base_pins_and_its_scoped_table() -> None:
    """A model set's features run pins a base run (``base_pins.json``, with the digest of the base row) and publishes its one scoped table. With that
    evidence each of the six model DAGs hands the listener a complete facet, its evidence step delivers the table's events and the replay of its attempt
    rebuilds them; the base features run stays on ``gold_pins.json``."""
    from dataclasses import replace

    from orchestration import ecs_lineage
    from scripts.features import feature_sets, features_input, features_publish
    from scripts.orchestration import ecs_lineage_cases as fixtures

    steps = importlib.import_module("orchestration.airflow_steps")
    domain = features_input.base_tables()
    for dag_id, model in MODEL_DAGS.items():
        rig = Rig()
        _, base = base_run_passed(rig)
        run = model_run(base, model)
        bucket = fixtures.template_bucket()
        bucket.objects.update(rig.records.objects)
        base_set = fixtures.tables_of(ecs_lineage.declared_lineage("features")["outputs"])
        base_row = {"run_id": base, "mode": "real", "snapshot_set": base_set, "committed_at": fixtures.END, "base_run": None}
        pin = {
            "schema": 1,
            "run_id": run,
            "mode": "real",
            "namespace": "features",
            "source_run_id": base,
            "snapshot_set": {name: base_set[name] for name in domain},
            "base_row_sha256": feature_sets.base_row_digest(base_row),
        }
        features_input.check_base_pin(pin, run, "real", set(domain))
        outputs = {name: 800 + index for index, name in enumerate(features_publish.publish_plan("real", feature_set=model).tables)}
        folder = f"lakehouse/layer_runs/features/{run}"
        base_record = {"schema": 1, "run_id": base, "mode": "real", "namespace": "features", "snapshot_set": base_set, "feature_set": "base"}
        fixtures.put(bucket, f"lakehouse/layer_runs/features/{base}/features_snapshot.json", base_record)
        sealed = hashlib.sha256(json.dumps(dict(sorted(base_set.items())), separators=(",", ":")).encode()).hexdigest()
        publication = {"run_id": base, "committed_at": fixtures.END, "tables": len(base_set), "snapshot_set_sha256": sealed}
        applied = {"schema": 1, "step": "apply", "run_id": base, "mode": "real", "publication": publication}
        fixtures.put(bucket, f"lakehouse/layer_runs/features/{base}/feast_apply.json", applied)
        fixtures.put(bucket, f"{folder}/base_pins.json", pin)
        record = {"schema": 1, "run_id": run, "mode": "real", "namespace": "features", "snapshot_set": outputs, "feature_set": model, "base_run": base}
        fixtures.put(bucket, f"{folder}/features_snapshot.json", record)
        reads = {name: [{"layer": "features", "table": table} for table in domain] for name in outputs}
        fixtures.put(bucket, f"metadata/dbt/features/{run}/table_inputs.json", {"schema": 1, "layer": "features", "run_id": run, "tables": reads})
        evidence = ecs_lineage.S3Evidence(bucket, BUCKET)
        rig.services = replace(rig.services, lineage=steps.lineage_factory(evidence, rig.launcher.store), evidence=evidence)
        captured: list[Any] = []
        sent: list[str] = []
        original = steps.send_table_events

        def record_source(source: Any, original: Any = original, bucket: Any = bucket, rig: Rig = rig, captured: list[Any] = captured) -> None:
            captured.append(source)
            bucket.objects.update(rig.records.objects)
            original(source)

        def deliver(lines: list[str], *args: Any, sent: list[str] = sent) -> None:
            sent.extend(lines)

        environment = {**HTTP_LINEAGE, ecs_lineage.TRANSPORT_KEY: "synthetic-test-only"}
        with (
            mock.patch.dict("os.environ", environment),
            mock.patch.object(steps, "send_table_events", record_source),
            mock.patch.object(ecs_lineage, "send_within", deliver),
            world(rig, dag_id, {"run_id": run, "mode": "real", BASE_RUN_PARAMETER: base}) as current,
        ):
            current.run_dag(f"{dag_id}.py")
            require(current.results.get("gate") == "accepted", f"{dag_id} did not pass: {current.results}")
            nodes = {node.task_id: node for node in current.built}
            facets = extractor_manager_facets(nodes["job"], "complete", current.context["ti"])
        require(facets is not None, f"the job task of model set {model} handed the listener no lineage")
        launch = facets["run_facets"]["haiLaunch"]
        require(launch["snapshotState"] == "complete", f"the facet of model set {model} is {launch}")
        require(facets["inputs"] == [] and facets["outputs"] == [], f"a layer task facet names no dataset: {facets}")
        require(len(captured) == 1 and len(sent) == 2 * len(outputs), f"model set {model} delivered {len(sent)} lines for {len(outputs)} tables")
        source = captured[0]
        arguments = ["--bucket", BUCKET, "--job", source.job, "--attempt", str(source.attempt)]
        for name in ("run_id", "template", "dag_id", "task_id", "dag_run_id"):
            arguments += ["--" + name.replace("_", "-"), str(source.invocation[name])]
        replayed = ecs_lineage.replay(bucket, arguments)
        require(len(replayed) == 2 + 2 * len(outputs), f"the replay of model set {model} rebuilt {len(replayed)} events")


# --- the launch judges a silver archive by its run manifest; service construction reads no declaration ---

SILVER_REQUEST = SubmissionRequest("pin_bronze", SILVER_RUN, "real", 1, "silver_transform_dag", "job", "manual__test")


def silver_archive(manifest: bytes | None, commit: str = "a" * 40) -> bytes:
    """A staged code archive of ``commit``: the dbt project and, when given, the run manifest."""
    import io
    import tarfile

    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": commit}) as tar:
        for name, body in {"dbt/dbt_project.yml": b"name: hai\n", **({"run_manifest.json": manifest} if manifest is not None else {})}.items():
            info = tarfile.TarInfo(name)
            info.size = len(body)
            tar.addfile(info, io.BytesIO(body))
    return stream.getvalue()


def manifest_rig(archive: bytes, digest: str | None = None) -> Rig:
    """A rig whose preflight reads the run manifest with the production reader over ``archive``, staged for the silver run with its digest."""
    preflight = importlib.import_module("orchestration.ecs_preflight")
    rig = Rig()
    rig.preflight.code_manifest = preflight.s3_manifest_reader(rig.stage, BUCKET)
    rig.stage.objects[RUN_KEY.format(run=SILVER_RUN, name="code.tar.gz")] = archive
    rig.stage.objects[RUN_KEY.format(run=SILVER_RUN, name="code.sha256")] = (digest or hashlib.sha256(archive).hexdigest()).encode() + b"\n"
    return rig


def a_silver_archive_without_a_valid_run_manifest_never_launches() -> None:
    """The preflight reads the archive that the launch binds and refuses it before any task starts or any binding is written, unless it holds a valid run
    manifest of its own revision: an archive staged before run manifests is refused with the drain instruction, not after it published."""
    from scripts.lakehouse import manifest_source

    good = manifest_source.from_checkout(ROOT, "a" * 40).to_bytes()
    other = manifest_source.from_checkout(ROOT, "b" * 40).to_bytes()
    for label, archive, wanted in (
        ("no manifest", silver_archive(None), "drain it"),
        ("a manifest that is not JSON", silver_archive(b"{"), "not JSON"),
        ("a manifest of another revision", silver_archive(other), "names revision"),
    ):
        rig = manifest_rig(archive)
        error = refuses(LaunchRefused, partial(rig.preflight.prepare, SILVER_REQUEST))
        require(wanted in str(error), f"an archive with {label} was refused for another reason: {error}")
        require(rig.tasks_started() == 0 and not rig.stage.puts, f"an archive with {label} started a task or wrote a binding")
        with world(rig, "silver_transform_dag", {"run_id": SILVER_RUN, "mode": "real"}) as current:
            refused = refuses(LaunchRefused, lambda current=current: current.step("pin_bronze"))
        require(wanted in str(refused) and rig.tasks_started() == 0, f"the DAG step of an archive with {label} did not refuse before any task: {refused}")
    archive = silver_archive(good)
    rig = manifest_rig(archive, "d" * 64)
    error = refuses(LaunchRefused, partial(rig.preflight.prepare, SILVER_REQUEST))
    require("digest that the launch bound" in str(error), f"an archive that is not the bound one was not refused by its digest: {error}")
    rig = manifest_rig(archive)
    spec = rig.preflight.prepare(SILVER_REQUEST)
    require(spec is not None and spec.bound["code_digest"] == hashlib.sha256(archive).hexdigest(), "the archive with a valid manifest does not launch")
    other_job = Rig()
    other_job.preflight.code_manifest = None
    refused = refuses(LaunchRefused, partial(other_job.preflight.prepare, SILVER_REQUEST))
    require("needs the run manifest" in str(refused), f"a preflight with no manifest reader launched a silver job: {refused}")


def production_launch_services_read_no_declaration_and_bind_the_manifest_reader() -> None:
    """Building the Airflow launch services reads no declaration file (the bronze table map is read when a bronze request is handled), and their preflight
    reads the run manifest of a silver archive with the production reader."""
    from scripts.orchestration.ecs_lineage_cases import no_declaration_reads

    stage = StageBucket()
    with tempfile.TemporaryDirectory() as scratch, no_declaration_reads() as paths:
        built = production_services(RecordingSsm(), launch_environment(scratch, str(JOB_MEMORY)), stage)
    require(paths == [], f"building the launch services read the declaration files {paths}")
    reader = built.preflight.code_manifest
    require(reader is not None and reader.__qualname__.startswith("s3_manifest_reader"), f"the production preflight reads no run manifest: {reader}")
    pair, _ = table_pair()
    stage.stage(BRONZE_RUN, "bronze_request.json", bronze_request(pair))
    values = built.preflight.bronze_request(BRONZE_RUN)
    require(values["BRONZE_TARGET"] == "real", f"the bronze request was not read against the table map when it was handled: {values}")
    archive = silver_archive(None)
    stage.objects[RUN_KEY.format(run=SILVER_RUN, name="code.tar.gz")] = archive
    preflight = importlib.import_module("orchestration.ecs_preflight")
    refused = refuses(preflight.TaskRefused, partial(reader, SILVER_RUN, hashlib.sha256(archive).hexdigest()))
    require("drain it" in str(refused), f"the production reader admitted an archive without a manifest: {refused}")


CASES: dict[str, Callable[[], None]] = {
    "a_silver_archive_without_a_valid_run_manifest_never_launches": a_silver_archive_without_a_valid_run_manifest_never_launches,
    "production_launch_services_read_no_declaration_and_bind_the_manifest_reader": production_launch_services_read_no_declaration_and_bind_the_manifest_reader,
    "model_set_lineage_reads_the_base_pins_and_its_scoped_table": model_set_lineage_reads_the_base_pins_and_its_scoped_table,
    "job_task_hands_the_listener_its_lineage": job_task_hands_the_listener_its_lineage,
    "model_set_jobs_hand_over_the_lineage_of_the_features_layer": model_set_jobs_hand_over_the_lineage_of_the_features_layer,
    "dags_hold_no_broker_client": dags_hold_no_broker_client,
    "pool_only_when_configured": pool_only_when_configured,
    "gates_refuse_before_any_cloud_call": gates_refuse_before_any_cloud_call,
    "chain_runs_without_a_signed_record": chain_runs_without_a_signed_record,
    "after_needs_the_previous_job_to_pass": after_needs_the_previous_job_to_pass,
    "training_parameters_are_checked": training_parameters_are_checked,
    "aws_mlflow_lane_reaches_the_jobs": aws_mlflow_lane_reaches_the_jobs,
    "local_mlflow_is_refused_visibly": local_mlflow_is_refused_visibly,
    "promotion_needs_no_approval": promotion_needs_no_approval,
    "fresh_run_settles_the_unfinished_launch_itself": fresh_run_settles_the_unfinished_launch_itself,
    "training_form_requires_a_model": training_form_requires_a_model,
    "bronze_request_is_checked_and_bound": bronze_request_is_checked_and_bound,
    "a_full_bronze_run_fits_the_runtask_overrides": a_full_bronze_run_fits_the_runtask_overrides,
    "a_bronze_run_runs_the_code_of_its_ingestion_run": a_bronze_run_runs_the_code_of_its_ingestion_run,
    "the_stage_job_runs_before_the_request_exists_and_the_bronze_job_after": the_stage_job_runs_before_the_request_exists_and_the_bronze_job_after,
    "the_inventory_job_runs_between_the_stage_job_and_the_bronze_job": the_inventory_job_runs_between_the_stage_job_and_the_bronze_job,
    "ingestion_dag_runs_the_publisher_on_the_host": ingestion_dag_runs_the_publisher_on_the_host,
    "ingestion_dag_form_refuses_a_capture_root_it_does_not_list": ingestion_dag_form_refuses_a_capture_root_it_does_not_list,
    "publisher_request_is_checked_and_bound": publisher_request_is_checked_and_bound,
    "publisher_request_is_refused_before_any_cloud_read": publisher_request_is_refused_before_any_cloud_read,
    "publisher_host_definition_matches_the_job_table": publisher_host_definition_matches_the_job_table,
    "publisher_host_definition_passes_the_launch_preflight": publisher_host_definition_passes_the_launch_preflight,
    "serving_request_is_closed_and_derived": serving_request_is_closed_and_derived,
    "code_digest_is_checked": code_digest_is_checked,
    "code_run_is_bound_once": code_run_is_bound_once,
    "control_step_launches_nothing": control_step_launches_nothing,
    "job_runs_once_and_steps_join": job_runs_once_and_steps_join,
    "failed_job_fails_every_step": failed_job_fails_every_step,
    "unavailable_is_bounded": unavailable_is_bounded,
    "unbound_revision_is_refused": unbound_revision_is_refused,
    "revision_bound_to_another_capacity_is_refused": revision_bound_to_another_capacity_is_refused,
    "malformed_capacity_refuses": malformed_capacity_refuses,
    "revision_above_the_host_job_cap_is_refused": revision_above_the_host_job_cap_is_refused,
    "revision_within_the_host_job_cap_runs": revision_within_the_host_job_cap_runs,
    "production_cap_comes_from_the_environment": production_cap_comes_from_the_environment,
    "cap_setting_is_rendered_by_the_services_stack": cap_setting_is_rendered_by_the_services_stack,
    "migration_states_launch_nothing_and_the_procedure_is_written": migration_states_launch_nothing_and_the_procedure_is_written,
    "a_constant_cap_reader_is_caught": a_constant_cap_reader_is_caught,
    "launch_during_the_hold_is_refused": launch_during_the_hold_is_refused,
    "a_hold_set_after_the_preflight_withholds_runtask": a_hold_set_after_the_preflight_withholds_runtask,
    "the_production_launcher_rechecks_at_send": the_production_launcher_rechecks_at_send,
    "a_hold_set_after_the_probe_withholds_runtask": a_hold_set_after_the_probe_withholds_runtask,
    "the_fit_probe_never_offers_more_than_the_cap": the_fit_probe_never_offers_more_than_the_cap,
    "a_slow_authorization_withholds_runtask": a_slow_authorization_withholds_runtask,
    "a_padded_clear_value_holds_launches": a_padded_clear_value_holds_launches,
    "a_present_or_unreadable_apply_lock_refuses_launch": a_present_or_unreadable_apply_lock_refuses_launch,
    "an_apply_lock_taken_after_the_probe_withholds_runtask": an_apply_lock_taken_after_the_probe_withholds_runtask,
    "a_cleared_hold_lets_the_launch_run": a_cleared_hold_lets_the_launch_run,
    "bound_revision_runs_by_its_exact_arn": bound_revision_runs_by_its_exact_arn,
    "five_dags_run_end_to_end": five_dags_run_end_to_end,
    "promotion_and_serving_dags_run_end_to_end": promotion_and_serving_dags_run_end_to_end,
    "dags_run_with_their_form_defaults": dags_run_with_their_form_defaults,
    "collapsed_job_dags_are_one_chain": collapsed_job_dags_are_one_chain,
    "the_promotion_dag_deploys_what_the_alias_names": the_promotion_dag_deploys_what_the_alias_names,
    "base_dag_takes_its_gold_run": base_dag_takes_its_gold_run,
    "features_job_names_its_feature_set": features_job_names_its_feature_set,
    "model_dags_are_one_chain_each": model_dags_are_one_chain_each,
    "model_dag_takes_its_base_run": model_dag_takes_its_base_run,
    "model_dag_needs_the_base_job_to_pass": model_dag_needs_the_base_job_to_pass,
    "a_model_run_named_for_another_base_is_refused_before_launch": a_model_run_named_for_another_base_is_refused_before_launch,
    "model_run_code_is_bound": model_run_code_is_bound,
    "base_dag_triggers_six_model_dags": base_dag_triggers_six_model_dags,
    "one_model_failure_stops_only_its_dag": one_model_failure_stops_only_its_dag,
    "model_dags_share_the_host_pool": model_dags_share_the_host_pool,
    "model_sets_have_their_own_families": model_sets_have_their_own_families,
    "model_sets_launch_in_their_own_task_definitions": model_sets_launch_in_their_own_task_definitions,
    "six_model_sets_fit_the_host_in_two_waves": six_model_sets_fit_the_host_in_two_waves,
    "model_jobs_weigh_their_pool_slots": model_jobs_weigh_their_pool_slots,
    "every_reservation_keeps_the_80_percent_margin": every_reservation_keeps_the_80_percent_margin,
    "every_reservation_leaves_its_engines_room": every_reservation_leaves_its_engines_room,
    "host_table_refuses_a_row_below_the_engine_floor": host_table_refuses_a_row_below_the_engine_floor,
    "trainings_launch_in_their_own_families": trainings_launch_in_their_own_families,
    "a_failed_training_launch_fails_the_run": a_failed_training_launch_fails_the_run,
    "training_launches_take_the_pool": training_launches_take_the_pool,
    "six_trainings_run_in_two_slots": six_trainings_run_in_two_slots,
    "a_training_runs_beside_a_training_of_another_family": a_training_runs_beside_a_training_of_another_family,
    "an_unresolved_queue_training_keeps_the_queue_slot": an_unresolved_queue_training_keeps_the_queue_slot,
    "a_stopped_peer_launch_is_judged_and_not_cancelled": a_stopped_peer_launch_is_judged_and_not_cancelled,
    "m3_runs_first_when_its_run_arrives_later": m3_runs_first_when_its_run_arrives_later,
    "m3_runs_first_while_its_features_run_is_still_being_created": m3_runs_first_while_its_features_run_is_still_being_created,
    "the_wait_for_m3_follows_its_route": the_wait_for_m3_follows_its_route,
    "the_wait_for_m3_frees_its_slot_and_ends": the_wait_for_m3_frees_its_slot_and_ends,
    "training_graph_rules_hold_the_slots": training_graph_rules_hold_the_slots,
    "graph_rules_cover_the_feature_dags": graph_rules_cover_the_feature_dags,
    "model_dags_trigger_their_drift_check": model_dags_trigger_their_drift_check,
    "drift_dag_takes_its_model_and_features_run": drift_dag_takes_its_model_and_features_run,
    "drift_job_takes_its_model_and_features_run": drift_job_takes_its_model_and_features_run,
    "drift_job_needs_its_model_run_to_pass": drift_job_needs_its_model_run_to_pass,
    "drift_attempt_ids_and_form": drift_attempt_ids_and_form,
    "drift_attempt_runs_the_code_staged_for_its_own_run": drift_attempt_runs_the_code_staged_for_its_own_run,
    "a_later_drift_attempt_assigns_no_training_code": a_later_drift_attempt_assigns_no_training_code,
    "drift_attempt_without_staged_code_is_refused_by_name": drift_attempt_without_staged_code_is_refused_by_name,
    "drift_attempt_and_run_must_agree": drift_attempt_and_run_must_agree,
    "drift_attempt_under_a_first_check_id_is_refused": drift_attempt_under_a_first_check_id_is_refused,
    "live_drift_job_takes_its_model_and_type": live_drift_job_takes_its_model_and_type,
    "live_drift_job_is_refused_by_name_before_any_launch": live_drift_job_is_refused_by_name_before_any_launch,
    "training_run_fits_its_model_only": training_run_fits_its_model_only,
    "the_pipeline_runs_no_model_less_drift_layer": the_pipeline_runs_no_model_less_drift_layer,
    "the_binding_gate_takes_only_a_pipeline_run": the_binding_gate_takes_only_a_pipeline_run,
    "graph_rules_cover_the_model_drift_trigger": graph_rules_cover_the_model_drift_trigger,
    "launch_modules_are_in_the_mount_list": launch_modules_are_in_the_mount_list,
    "host_table_matches_the_job_table": host_table_matches_the_job_table,
    "host_table_agrees_with_the_reservations": host_table_agrees_with_the_reservations,
    "every_family_fits_the_host_scratch_volume": every_family_fits_the_host_scratch_volume,
    "missing_launch_module_is_named": missing_launch_module_is_named,
    "services_come_from_named_environment": services_come_from_named_environment,
    "services_build_the_session_adapter": services_build_the_session_adapter,
    "scratch_usage_counts_only_what_it_can_read": scratch_usage_counts_only_what_it_can_read,
    "scratch_usage_needs_search_permission_on_the_root": scratch_usage_needs_search_permission_on_the_root,
    "metadata_uses_the_host_containers": metadata_uses_the_host_containers,
    "host_definitions_hold_the_init_step_and_the_layer_guards": host_definitions_hold_the_init_step_and_the_layer_guards,
}
