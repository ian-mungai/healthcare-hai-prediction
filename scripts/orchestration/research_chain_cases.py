"""Cases of the research DAG and the promotion chain it runs: every launching step runs in the promote family, told its phase by the PHASE variable.

The rig, the stand-in SDK and the launch services are those of ``airflow_mode_cases``: the real preflight, launcher and launch operator over a fake ECS and
fake buckets. The Airflow SDK and provider are stand-ins, so rerun the cases in the Airflow image after an upgrade.
"""

from __future__ import annotations

import io
import itertools
import json
from collections.abc import Callable, Mapping, Sequence
from datetime import timedelta
from functools import cache, partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from botocore.exceptions import ClientError

from monitoring import dag_cases
from orchestration import airflow_steps, graph, promotion_chain, training_contract
from orchestration.ecs_launch import LaunchRefused
from orchestration.ecs_launch_operator import JobFailed
from orchestration.interface import SubmissionRequest
from scripts.infrastructure import policy_evaluator
from scripts.orchestration import trigger_dag
from scripts.orchestration.airflow_mode_cases import (
    BUCKET,
    JOB_CAPS_MIB,
    POOL_ENVIRONMENT,
    RUN_KEY,
    FailedForGood,
    FormRefused,
    Rig,
    World,
    launch_spec,
    pop_other_launches,
    published,
    request_context,
    reserve_training,
    task_graph,
    world,
)
from scripts.orchestration.ecs_adapter_cases import require
from scripts.orchestration.ecs_fake import FakeS3, client_error
from scripts.orchestration.ecs_launch_cases import refuses

ROOT = Path(__file__).resolve().parents[2]
BASE = "features_b45e0001"
RESEARCH = training_contract.research_run_id(BASE)
TYPE = "HAI_1"
RESEARCH_PARAMS = {"base_run": BASE, "population": "primary", "hai_types": ["HAI_1", "HAI_2"], "mlflow": "aws"}
CHALLENGER = {"model": "m2", "version": "4", "verdict": "pass", "source_run": "mlrun4"}
FEATURES_RUNS = {
    "m1": "features_ols_0a0a0a01",
    "m2": "features_elastic_net_0a0a0a02",
    "m4": "features_gradient_boosting_0a0a0a04",
}  # the runs the models trained on: not derived
PHASES = {"research": "research", "canary_check": "canary", "promote": "promote", "owner_notice": "notify"}


def chain_parameters(template: str) -> dict[str, Any]:
    """The closed parameters of a launching step of the promotion chain."""
    return {
        "canary_check": {"research_run": RESEARCH, "hai_type": TYPE, "mlflow": "aws"},
        "owner_notice": {"research_run": RESEARCH, "hai_type": TYPE, "outcome": "promoted", "mlflow": "aws"},
        "promote": {"hai_type": TYPE, "model_version": "3", "promotion_mode": "promote", "mlflow": "aws"},
    }[template]


def release_parameters(model: str = "m2", hai_type: str = TYPE) -> dict[str, Any]:
    """The closed parameters of the release step: the type, the model of its challenger and the features run that model trained on."""
    return {"hai_type": hai_type, "model": model, "features_run": FEATURES_RUNS[model]}


def request_for(template: str, run: str, training: dict[str, Any], attempt: int = 1, input_run: str | None = None) -> SubmissionRequest:
    return SubmissionRequest(template, run, "real", attempt, "research_dag", template, "manual__test", input_run, training=training)


def launched_phase(rig: Rig, template: str, run: str, training: dict[str, Any]) -> dict[str, dict[str, str]]:
    """Launch one step of the promote family through the real preflight and launcher and return the variables its containers got."""
    rig.stage_runs(run, training_contract.trained_run_id(BASE, "m1"))
    spec = rig.preflight.prepare(request_for(template, run, training))
    require(spec is not None and spec.job == "promote", f"{template} did not name the promote job: {spec}")
    before = rig.tasks_started()
    rig.services.operator_class(
        task_id=template,
        job=spec,
        launcher=lambda: rig.launcher,
        task_definition=rig.services.definition("promote"),
        cluster=rig.services.cluster,
        overrides={},
    ).execute({"ti": request_context(template)})
    require(rig.tasks_started() == before + 1, f"{template} did not start exactly one task")
    return rig.environment(before)


def every_promote_step_gets_its_phase() -> None:
    """The one task definition of the promote family runs a different phase for each step: research, canary check, promotion and notice name theirs in PHASE."""
    rig = Rig()
    runs = {
        template: training_contract.chain_run_id(RESEARCH, TYPE, step)
        for template, step in (("canary_check", "canary"), ("promote", "promote"), ("owner_notice", "notice"))
    }
    runs["research"] = RESEARCH
    parameters = {"research": RESEARCH_PARAMS, **{template: chain_parameters(template) for template in PHASES if template != "research"}}
    for template, phase in PHASES.items():
        environment = launched_phase(rig, template, runs[template], parameters[template])
        require(environment["promote"]["PHASE"] == phase, f"{template} told the container the phase {environment['promote'].get('PHASE')!r}, not {phase!r}")
        require(environment["promote"]["RUN_ID"] == runs[template], f"{template} ran another run: {environment['promote']['RUN_ID']}")
        require(json.loads(environment["promote"]["TRAINING_PARAMETERS"]) == parameters[template], f"{template} got other parameters")
        require("PHASE" not in environment["fetch"], "the fetch container was told a phase")


def no_other_job_is_told_a_phase() -> None:
    """Only the promote family's phase container takes PHASE: the job table names it nowhere else."""
    table = json.loads((ROOT / "config/orchestration/ecs_broker_jobs.json").read_text())
    holders = {(job, container) for job, row in table["jobs"].items() for container, names in row["containers"].items() if "PHASE" in names}
    require(holders == {("promote", "promote")}, f"PHASE is held by {sorted(holders)}")
    require({template for template, job in table["steps"].items() if job == "promote"} == set(PHASES), "the promote family's steps are not the four phases")


def steps_refuse_the_parameters_of_another_step() -> None:
    """A step takes only the closed parameters of its own phase, checked before any cloud call or record."""
    rig = Rig()
    swapped = (
        ("research", chain_parameters("canary_check")),
        ("canary_check", RESEARCH_PARAMS),
        ("canary_check", chain_parameters("owner_notice")),
        ("owner_notice", chain_parameters("canary_check")),
        ("promote", chain_parameters("canary_check")),
        ("promote", {**chain_parameters("promote"), "promotion_mode": "rollback"}),
        ("owner_notice", {**chain_parameters("owner_notice"), "outcome": "approved"}),
    )
    for template, training in swapped:
        rig.stage_runs(RESEARCH)
        error = refuses(LaunchRefused, partial(rig.preflight.prepare, request_for(template, RESEARCH, training)))
        require("no ECS job" not in str(error), f"{template} is not a step of the table, so its parameters were never checked: {error}")
    require(not rig.ecs.calls and not rig.records.calls, "a step with another step's parameters reached the cloud or the launch records")


def research_dag_step_launches_with_its_form() -> None:
    """The research task of the DAG reads the form: the run is the research run, the parameters are the form's, and the lane is the AWS one."""
    rig = Rig()
    rig.stage_runs(training_contract.trained_run_id(BASE, "m1"))
    with world(rig, "research_dag", {"run_id": RESEARCH, "mode": "real", **RESEARCH_PARAMS}) as current:
        require(current.step("research") == "succeeded", "the research step did not pass")
    environment = rig.environment()
    require(environment["promote"]["PHASE"] == "research" and json.loads(environment["promote"]["TRAINING_PARAMETERS"]) == RESEARCH_PARAMS, f"{environment}")
    with world(rig, "research_dag", {"run_id": RESEARCH, "mode": "real", **RESEARCH_PARAMS, "mlflow": "local"}) as current:
        error = refuses(ValueError, lambda: current.step("research"))
    require("mlflow=aws" in str(error), f"the refusal of the local lane does not name its fix: {error}")


def research_dag_runs_a_later_attempt_as_a_run_of_its_own() -> None:
    """A research run that failed cannot launch again, so the form's research attempt starts another run of the same base: the job gets the attempt in its
    parameters and the base's code, and the first attempt, the default, sends none. An attempt the contract refuses never launches."""
    second = training_contract.research_run_id(BASE, 2)
    require(second != RESEARCH, "the second attempt derives the first attempt's run")
    for attempt, run, expected in ((2, second, {**RESEARCH_PARAMS, "research_attempt": 2}), (1, RESEARCH, RESEARCH_PARAMS)):
        rig = Rig()
        rig.stage_runs(run if attempt > 1 else training_contract.trained_run_id(BASE, "m1"))  # a later attempt runs the code staged for its own run
        with world(rig, "research_dag", dag_params(run_id=run, research_attempt=attempt)) as current:
            require(current.step("research") == "succeeded", f"the research step of attempt {attempt} did not pass")
        promote = rig.environment()["promote"]
        require(promote["RUN_ID"] == run, f"attempt {attempt} ran {promote['RUN_ID']}, not {run}")
        require(json.loads(promote["TRAINING_PARAMETERS"]) == expected, f"attempt {attempt} sent {promote['TRAINING_PARAMETERS']}")
    rig = Rig()
    rig.stage_runs(training_contract.trained_run_id(BASE, "m1"))
    for attempt in (0, 100):
        with world(rig, "research_dag", dag_params(run_id=second, research_attempt=attempt)) as current:
            error = refuses(ValueError, lambda: current.step("research"))
        require("research attempt" in str(error), f"attempt {attempt} was refused for another cause: {error}")
    require(rig.tasks_started() == 0, "a refused attempt launched a task")
    rig.stage_runs(second)
    error = refuses(LaunchRefused, partial(rig.preflight.prepare, request_for("research", second, {**RESEARCH_PARAMS, "research_attempt": 1})))
    require("research_attempt" in str(error), f"the preflight took the attempt 1 spelled out: {error}")


def code_runs_of(spec: Any) -> set[str]:
    """The code runs a launch spec tells its containers."""
    return {values["CODE_RUN_ID"] for values in spec.environment.values() if "CODE_RUN_ID" in values}


def a_later_attempt_runs_the_code_staged_for_its_own_run() -> None:
    """Attempt 1 runs the code the first model trained with and binds to it. A later attempt exists to run fixed code, so it runs the code staged for its own
    research run, never the first model's: with only its own code staged it launches with that code and the first model's code is not read. A binding the owner
    wrote for the research run is honored."""
    second, first_model = training_contract.research_run_id(BASE, 2), training_contract.trained_run_id(BASE, "m1")
    later = {**RESEARCH_PARAMS, "research_attempt": 2}
    rig = Rig()
    rig.stage_runs(first_model)
    spec = rig.preflight.prepare(request_for("research", RESEARCH, RESEARCH_PARAMS))
    require(spec is not None and code_runs_of(spec) == {first_model}, f"attempt 1 did not run the first model's code: {spec}")
    require(rig.preflight.code_runs.stored(RESEARCH) == first_model, "attempt 1 is not bound to the first model's code")
    rig = Rig()
    rig.stage_runs(second)
    spec = rig.preflight.prepare(request_for("research", second, later))
    require(spec is not None and code_runs_of(spec) == {second}, f"attempt 2 did not run its own staged code: {spec}")
    require(spec.bound["code_digest"] == rig.stage.objects[RUN_KEY.format(run=second, name="code.sha256")].decode().strip(), "attempt 2 bound another digest")
    require(not [entry for entry in rig.stage.log if first_model in entry], f"attempt 2 read the first model's code: {rig.stage.log}")
    rig = Rig()
    rig.stage_runs(first_model)
    rig.stage.objects[RUN_KEY.format(run=second, name="code_run.json")] = json.dumps({"code_run": first_model}).encode()
    spec = rig.preflight.prepare(request_for("research", second, later))
    require(spec is not None and code_runs_of(spec) == {first_model}, f"a binding of attempt 2 was not honored: {spec}")


def a_later_attempt_without_staged_code_is_refused_by_name() -> None:
    """A later attempt with nothing staged for its research run is refused naming the run and the missing object, even when the first model's code is staged:
    it never falls back to that code. The refusal comes before any binding, launch record or task."""
    second, first_model = training_contract.research_run_id(BASE, 2), training_contract.trained_run_id(BASE, "m1")
    rig = Rig()
    rig.stage_runs(first_model, RESEARCH)
    error = refuses(LaunchRefused, partial(rig.preflight.prepare, request_for("research", second, {**RESEARCH_PARAMS, "research_attempt": 2})))
    require(second in str(error) and "code.sha256" in str(error) and "attempt 2" in str(error), f"the refusal does not name the run and the object: {error}")
    require(not rig.ecs.calls and not rig.records.calls, "a refused attempt reached the cloud or the launch records")
    require(RUN_KEY.format(run=second, name="code_run.json") not in rig.stage.objects, "a refused attempt was bound to a code run")


def the_chain_of_a_later_attempt_runs_the_code_of_its_research_run() -> None:
    """The whole DAG of a later attempt, with the four models trained and the first model's code staged: the research task and each launching step of the
    attempt's chain bind their runs to the code staged for the attempt's research run and launch with it, not with the first model's code."""
    second = training_contract.research_run_id(BASE, 2)
    rig = Rig()
    for model in training_contract.RESEARCH_MODELS:
        trained(rig, model)
    rig.stage_runs(second)
    staged_for_the_dag(rig, research=second)
    before = rig.tasks_started()
    with world(rig, "research_dag", dag_params(run_id=second, research_attempt=2)) as current:
        states = current.run_dag("research_dag.py")
    require(set(states.values()) == {"success"} and current.results["gate"] == "accepted", f"the DAG of attempt 2 did not finish: {states} {current.results}")
    expected = [
        ("", "research"),
        ("HAI_1", "serve_canary"),
        ("HAI_1", "canary"),
        ("HAI_1", "promote"),
        ("m2", "release"),
        ("HAI_1", "serve_stable"),
        ("HAI_1", "notify"),
    ]
    require(launched_tasks(rig, before) == expected, f"tasks: {launched_tasks(rig, before)}")
    for index in range(before, rig.tasks_started()):
        named = code_runs_of(SimpleNamespace(environment=rig.environment(index)))
        require(named == {second}, f"task {index - before} ran the code of {named}, not of its research run {second}")
    for step in ("canary_deploy", "canary", "promote", "release", "stable_deploy", "notice_final"):
        run = training_contract.chain_run_id(second, "HAI_1", step)
        bound = json.loads(rig.stage.objects[RUN_KEY.format(run=run, name="code_run.json")])
        require(bound == {"code_run": second}, f"{step} of attempt 2 is bound to {bound}, not to the code of its research run")


def research_record(hai_type: str, challenger: Mapping[str, Any] | None, production: Any = "1", drop: tuple[str, ...] = ()) -> bytes:
    """A research record: ``production`` is the version the Production alias named when the research ran (None for no Production model), ``drop`` names keys
    an older record lacks (``production_version``, ``features_runs``)."""
    promotion = {"registered_model": f"hai_model_{hai_type}", "candidates": [], "challenger": challenger, "production_version": production}
    document = {"schema": 1, "hai_type": hai_type, "base_run": BASE, "runs": {}, "features_runs": FEATURES_RUNS, "promotion": promotion}
    for name in drop:
        document.pop(name, None)
        promotion.pop(name, None)
    return json.dumps(document).encode()


def canary_record(
    hai_type: str,
    decision: str,
    failed: tuple[str, ...] = (),
    challenger: Mapping[str, Any] = CHALLENGER,
    changes: dict[str, Any] | None = None,
    research: str = RESEARCH,
) -> bytes:
    document = {
        "schema": 1,
        "research_run": research,
        "hai_type": hai_type,
        "model": challenger["model"],
        "version": challenger["version"],
        "decision": decision,
        "failed": list(failed),
    } | (changes or {})
    return json.dumps(document).encode()


def stage_records(
    objects: dict[str, bytes],
    challengers: Mapping[str, Mapping[str, Any] | None],
    canary: str | None = "promote",
    production: str | None = "1",
    research: str = RESEARCH,
) -> None:
    """What the research and canary phases would have stored: a research record for each type and a canary result for each type with a challenger (none for
    a first champion, which has no canary). The chain reads no hold record: the release phase of the features family reads its own."""
    for hai_type, challenger in challengers.items():
        objects[training_contract.record_key("research", research, hai_type)] = research_record(hai_type, challenger, production)
        if challenger is not None and canary is not None and production is not None:
            objects[training_contract.record_key("canary", research, hai_type)] = canary_record(hai_type, canary, challenger=challenger, research=research)


Passes = tuple[list[str], list[str]]  # the failures of the task ``chain`` and those of the first pass of the task ``close``
CLEAN: Passes = ([], [])


def reported(found: Passes, chain: Sequence[str], close: Sequence[str]) -> bool:
    """Whether each of the two passes reports exactly the failures that hold these words, in their order. A failure that the records hold is reported by both,
    so a case names the failures of each pass."""
    return all(len(lines) == len(words) and all(map(str.__contains__, lines, words)) for lines, words in zip(found, (chain, close), strict=True))


def run_chain(
    research: str,
    hai_types: Sequence[str],
    launch: promotion_chain.Launch,
    read: promotion_chain.Read,
    ends: dict[str, str] | None = None,
) -> Passes:
    """Run the two passes of the chain, as the tasks ``chain`` and ``close`` do, and return the failures of each. ``ends`` holds the end record that each
    launch leaves under its run: a launch that raised ``StepFailed`` ended failed, and a run that has an end record launches nothing again."""
    recorded = {} if ends is None else ends

    def launched(template: str, run: str, parameters: dict[str, Any]) -> None:
        if run in recorded:
            if recorded[run] != "succeeded":
                raise promotion_chain.StepFailed(f"{template} {run} ended {recorded[run]}")
            return
        try:
            launch(template, run, parameters)
        except promotion_chain.StepFailed:
            recorded[run] = "failed"
            raise
        recorded[run] = "succeeded"

    steps = promotion_chain.Steps(launched, read, lambda template, run: recorded.get(run))
    return promotion_chain.advance(research, hai_types, steps), promotion_chain.close(research, hai_types, steps)[0]


class Killed(BaseException):
    """The Airflow task that runs a pass was killed."""


# The policy documents of the Airflow launch role that name a listing of the data bucket or the research records.
LAUNCH_ROLE_POLICIES = ("airflow_launch_code_runs", "airflow_launch_lineage", "airflow_launch_research_records")
# The records of a research run that the scheduler reads: the chain and the serve preflight read them through ``airflow_steps.object_reader``.
READ_KINDS = ("research", "canary", *training_contract.NOTICE_KINDS)


@cache
def launch_role_documents() -> tuple[dict[str, Any], ...]:
    """The policy documents of the Airflow launch role that decide a listing or a read of a research record, as Terraform renders them for the bucket of the
    cases."""
    folder = ROOT / "infra/iam/owner_policies"
    return tuple(json.loads((folder / f"{name}.json").read_text().replace("${DATA_BUCKET_NAME}", BUCKET)) for name in LAUNCH_ROLE_POLICIES)


def launch_role_may(action: str, resource: str, **context: tuple[str, ...]) -> bool:
    """Whether the documents of the launch role allow ``action`` on the S3 ``resource`` (a bucket, or a bucket and a key) with these condition keys."""
    return policy_evaluator.decide(launch_role_documents(), policy_evaluator.Request(action, f"arn:aws:s3:::{resource}", context)).allowed


class LaunchRoleBucket(FakeS3):
    """The records of the chain as S3 answers the Airflow launch role for them, decided by the policy documents of that role. It assumes only what AWS
    documents. A listing is decided by ``s3:ListBucket`` with the prefix that the call sends as ``s3:prefix``, the one call that has this key
    (https://docs.aws.amazon.com/AmazonS3/latest/userguide/amazon-s3-policy-keys.html). A read is decided by ``s3:GetObject`` on the key, and the read of an
    absent key answers ``AccessDenied`` always: AWS states that answer for a role that may not list the bucket and states none for a role whose list grant
    names prefixes (https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html, Permissions), so the stand-in gives the one answer that no reader may
    take for an absent record. ``objects`` is the store of the case, read as it is at each call."""

    def __init__(self, objects: dict[str, bytes]) -> None:
        super().__init__()
        self.objects = objects
        self.listed: list[str] = []

    def list_objects_v2(self, **arguments: Any) -> dict[str, Any]:
        context = {"s3:prefix": (arguments["Prefix"],)} if "Prefix" in arguments else {}
        if not launch_role_may("s3:ListBucket", arguments["Bucket"], **context):
            raise client_error("AccessDenied", "ListObjectsV2")
        self.listed.append(arguments["Prefix"])
        return super().list_objects_v2(**arguments)

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        bucket, key = arguments["Bucket"], arguments["Key"]
        if key not in self.objects or not launch_role_may("s3:GetObject", f"{bucket}/{key}"):
            raise client_error("AccessDenied", "GetObject")
        return super().get_object(**arguments)


def launch_role_reader(objects: dict[str, bytes]) -> promotion_chain.Read:
    """The reader of the chain in production (``airflow_steps.object_reader``) over the records as the launch role may read them."""
    return airflow_steps.object_reader(LaunchRoleBucket(objects), BUCKET)


class Recorder:
    """Stand-ins for the three things the chain calls: a launch of a step (the release of a held online load is one, in the features family), a read of a
    stored record and a read of the end record of a launch. The canary result of a type is stored when its check runs, as the canary phase stores it, and the
    receipt of a notice when its job has published, whether its launch then ends with success or as failed. It has no family gate: it launches a notice beside
    a job of the family ``promote`` that still runs, which the real launcher refuses (``the_last_notice_starts_only_after_the_open_one_stopped``).

    ``failing`` names the steps whose job fails, before it stored anything. ``lost`` names the steps whose reply is lost and how their job goes on:
    ``succeeded`` or ``failed`` (it ended so, with its record stored) or ``running`` (it has no end record). ``killed`` names the step during whose launch
    the task is killed, with the same ends, or ``before`` when nothing was launched. ``refused`` names the steps whose launch is refused before its claim,
    with the words of the refusal: no job runs and the run gets no end record."""

    def __init__(
        self,
        challengers: Mapping[str, Mapping[str, Any] | None],
        canary: str | None = "promote",
        failing: tuple[tuple[str, str], ...] = (),
        production: str | None = "1",
    ) -> None:
        self.objects: dict[str, bytes] = {}
        stage_records(self.objects, challengers, canary, production)
        self.reads: list[str] = []
        self.calls: list[tuple[Any, ...]] = []
        self.ends: dict[str, str] = {}
        self.types = tuple(challengers)
        self.failing = failing
        self.lost: dict[str, str] = {}
        self.killed: dict[str, str] = {}
        self.refused: dict[str, str] = {}
        self.unreadable: set[str] = set()
        results = {training_contract.record_key("canary", RESEARCH, hai_type) for hai_type in challengers}
        self.pending = {key: self.objects.pop(key) for key in results & set(self.objects)}

    def launch(self, step: str, run: str, training: dict[str, Any]) -> None:
        """Launch the job of a run once. A run that has an end record launches nothing: its outcome is reported again."""
        if run in self.ends:
            if self.ends[run] != "succeeded":
                raise promotion_chain.StepFailed(f"{step} {run} ended {self.ends[run]}")
            return
        name = f"serve_{training['deploy_mode']}" if step == "serve_deploy" else step
        if self.killed.get(name) == "before":
            raise Killed
        if name in self.refused:
            raise promotion_chain.StepFailed(self.refused[name])
        self.calls.append((step, training["hai_type"], run, training))
        if (step, training["hai_type"]) in self.failing:
            self.ends[run] = "failed"
            raise promotion_chain.StepFailed(f"{step} of {training['hai_type']} failed")
        end = self.lost.get(name) or self.killed.get(name) or "succeeded"
        if end != "running":
            self.ends[run] = end
        if step == "canary_check" and end != "running":
            key = training_contract.record_key("canary", RESEARCH, training["hai_type"])
            self.objects.update({key: self.pending.pop(key)} if key in self.pending else {})
        if step == "owner_notice" and end != "running":
            kind = training_contract.run_id_parts(run).name
            receipt = {"schema": 2, "outcome": training["outcome"], "final": kind == "notice_final"}
            self.objects[training_contract.record_key(kind, RESEARCH, training["hai_type"])] = json.dumps(receipt).encode()
        if name in self.killed:
            raise Killed
        if name in self.lost:
            raise promotion_chain.StepFailed(f"the reply of {name} is lost")

    def read(self, key: str) -> bytes | None:
        self.reads.append(key)
        if key in self.unreadable:
            raise promotion_chain.RecordUnreadable(f"{key} cannot be read: SlowDown")
        return launch_role_reader(self.objects)(key)

    def ended(self, template: str, run: str) -> str | None:
        if run in self.unreadable:
            raise promotion_chain.StepFailed(f"the launch record of {run} cannot be read")
        return self.ends.get(run)

    def steps(self) -> list[tuple[str, str]]:
        """What the chain called, in order: a serve deploy is named by its mode (``serve_canary``, ``serve_stable``)."""
        return [(f"serve_{call[3]['deploy_mode']}" if call[0] == "serve_deploy" else call[0], call[1]) for call in self.calls]

    def names(self) -> list[str]:
        return [name for name, _ in self.steps()]

    def advance(self) -> list[str]:
        """The task ``chain``."""
        return promotion_chain.advance(RESEARCH, self.types, promotion_chain.Steps(self.launch, self.read, self.ended))

    def run(self, hai_types: tuple[str, ...] | None = None) -> Passes:
        """The task ``chain`` and the first pass of the task ``close``, which runs after a killed ``chain`` task too: the failures of each."""
        types, steps = self.types if hai_types is None else hai_types, promotion_chain.Steps(self.launch, self.read, self.ended)
        try:
            failures = promotion_chain.advance(RESEARCH, types, steps)
        except Killed:
            failures = ["the chain task was killed"]
        return failures, promotion_chain.close(RESEARCH, types, steps)[0]

    def finish(self) -> tuple[list[str], list[str]]:
        """One attempt of the task ``close``: its failures and the types whose chain has not ended."""
        return promotion_chain.finish(RESEARCH, self.types, promotion_chain.Steps(self.launch, self.read, self.ended))

    def outcome(self) -> str:
        """The outcome of the last notice."""
        return str([call[3]["outcome"] for call in self.calls if call[0] == "owner_notice"][-1])

    def told(self) -> list[tuple[str, str]]:
        """Every notice sent, in order, as (the step of its run, its outcome)."""
        return [(training_contract.run_id_parts(call[2]).name, call[3]["outcome"]) for call in self.calls if call[0] == "owner_notice"]

    def end(self, step: str, outcome: str = "succeeded") -> None:
        """The job of a step that still ran ends."""
        self.ends[training_contract.chain_run_id(RESEARCH, "HAI_1", step)] = outcome

    def forget_faults(self) -> None:
        """What a later run of the DAG finds: no lost reply and no kill, and the jobs that still ran have ended with success."""
        self.lost, self.killed, self.refused, self.unreadable = {}, {}, {}, set()
        self.failing = ()


CANARY_STEPS = ["serve_canary", "canary_check"]
WHOLE_CHAIN = [*CANARY_STEPS, "promote", "release_online", "serve_stable", "owner_notice"]


def a_challenger_is_deployed_promoted_rolled_out_and_announced() -> None:
    """A type with a challenger runs its canary deploy, canary check, promotion, release, stable-only rollout and notice in that order, each with the run
    and the parameters of its own. Both deploys are closed requests: the type and the mode, with no version and no share. The release is a launch of the
    features family's release phase for the model and the features run it trained on, and the chain reads no hold record."""
    recorder = Recorder({"HAI_1": CHALLENGER, "HAI_2": None})
    require(recorder.run() == CLEAN, "a clean chain reported a failure")
    expected = [
        ("serve_canary", "HAI_1"),
        ("canary_check", "HAI_1"),
        ("promote", "HAI_1"),
        ("release_online", "HAI_1"),
        ("serve_stable", "HAI_1"),
        ("owner_notice", "HAI_1"),
    ]
    require(recorder.steps() == expected, f"steps: {recorder.steps()}")
    deploy, canary, promote, release, rollout, notice = recorder.calls
    require(deploy[2] == training_contract.chain_run_id(RESEARCH, "HAI_1", "canary_deploy"), f"the canary deploy run: {deploy[2]}")
    require(deploy[3] == {"hai_type": "HAI_1", "deploy_mode": "canary"}, f"the canary deploy names more than the type and the mode: {deploy[3]}")
    require(canary[2] == training_contract.chain_run_id(RESEARCH, "HAI_1", "canary") and canary[3] == chain_parameters("canary_check"), f"canary: {canary}")
    require(promote[2] == training_contract.chain_run_id(RESEARCH, "HAI_1", "promote"), f"the promotion run: {promote[2]}")
    require(promote[3] == {"hai_type": "HAI_1", "model_version": "4", "promotion_mode": "promote", "mlflow": "aws"}, f"promotion: {promote[3]}")
    require(release[2] == training_contract.chain_run_id(RESEARCH, "HAI_1", "release"), f"the release run: {release[2]}")
    require(release[3] == release_parameters(), f"the release names more than the type, the model and the run it trained on: {release[3]}")
    require(rollout[2] == training_contract.chain_run_id(RESEARCH, "HAI_1", "stable_deploy"), f"the rollout run: {rollout[2]}")
    require(rollout[3] == {"hai_type": "HAI_1", "deploy_mode": "stable"}, f"the rollout names more than the type and the mode: {rollout[3]}")
    require(notice[3] == {**chain_parameters("owner_notice"), "outcome": "promoted"}, f"notice: {notice[3]}")
    require(not [key for key in recorder.reads if "online_hold" in key], f"the chain read a hold record: {recorder.reads}")


def a_held_canary_ends_with_the_stable_deployment_and_tells_the_owner() -> None:
    """A stored hold ends the canary at once: the chain deploys the Production version alone, promotes nothing and says held. A second run launches nothing. A
    stable deployment that fails is a failure, and the notice says that the canary did not end."""
    recorder = Recorder({"HAI_1": CHALLENGER}, canary="hold")
    require(recorder.run() == CLEAN, "a held canary is a result, not a failure")
    expected = [("serve_canary", "HAI_1"), ("canary_check", "HAI_1"), ("serve_stable", "HAI_1"), ("owner_notice", "HAI_1")]
    require(recorder.steps() == expected, f"steps: {recorder.steps()}")
    stable = recorder.calls[2]
    require(stable[2] == training_contract.chain_run_id(RESEARCH, "HAI_1", "stable_deploy"), f"the stable deploy run: {stable[2]}")
    require(stable[3] == {"hai_type": "HAI_1", "deploy_mode": "stable"}, f"the stable deploy names more than the type and the mode: {stable[3]}")
    require(recorder.calls[-1][3]["outcome"] == "held", f"notice: {recorder.calls[-1]}")
    recorder.calls.clear()
    require(recorder.run() == CLEAN and recorder.calls == [], f"a retry of a held chain launched again: {recorder.steps()}")

    failed = Recorder({"HAI_1": CHALLENGER}, canary="hold")
    failed.objects.update(failed.pending)
    failed.failing = (("serve_deploy", "HAI_1"),)
    failures = failed.run()
    require(reported(failures, [], ["stable deploy"]), f"a failed stable deployment was not reported: {failures}")
    require(failed.calls[-1][3]["outcome"] == "held_canary_not_ended", f"the notice after a failed stable deployment: {failed.calls[-1]}")


def a_canary_result_of_another_candidate_is_a_hold_and_a_failure() -> None:
    for changes in (
        {"version": "5"},
        {"model": "m4"},
        {"hai_type": "HAI_2"},
        {"research_run": training_contract.research_run_id("features_b45e0002")},
        {"version": "forged\nHAI_1 promotion: done"},
        {"decision": "forged"},
    ):
        recorder = Recorder({"HAI_1": CHALLENGER})
        recorder.pending[training_contract.record_key("canary", RESEARCH, "HAI_1")] = canary_record("HAI_1", "promote", changes=changes)
        failures = recorder.run()
        require(reported(failures, ["canary check"], ["canary check"]), f"a canary result of another candidate was not reported: {changes} {failures}")
        shown = [line for lines in failures for line in lines]
        require(all(name in line for name in changes for line in shown), f"the failure does not name the field that differs: {changes} {failures}")
        require(not any("forged" in line or "HAI_2" in line or "m4" in line for line in shown), f"a value of the record is shown: {changes} {failures}")
        require(
            recorder.names() == [*CANARY_STEPS, "serve_stable", "owner_notice"] and recorder.outcome() == "held",
            f"it promoted, left the canary or did not tell the owner: {changes} {recorder.steps()}",
        )


def a_missing_or_unreadable_canary_result_holds() -> None:
    for name, value in (("missing", None), ("not_json", b"{"), ("not_an_object", b"[]"), ("unknown_decision", canary_record("HAI_1", "approve"))):
        recorder = Recorder({"HAI_1": CHALLENGER}, canary=None)
        if value is not None:
            recorder.pending[training_contract.record_key("canary", RESEARCH, "HAI_1")] = value
        failures = recorder.run()
        require(
            reported(failures, ["canary check"], ["canary check"]) and ("promote", "HAI_1") not in recorder.steps(),
            f"{name}: failures {failures}, steps {recorder.steps()}",
        )
        require(
            recorder.names() == [*CANARY_STEPS, "serve_stable", "owner_notice"] and recorder.outcome() == "held",
            f"{name}: the check ended with no usable result and the canary was not ended: {recorder.steps()} {recorder.outcome()}",
        )


def one_type_failing_stops_only_its_chain() -> None:
    both = {"HAI_1": CHALLENGER, "HAI_2": {**CHALLENGER, "model": "m4", "version": "7"}}
    complete = ["serve_canary", "canary_check", "promote", "release_online", "serve_stable", "owner_notice"]
    for step, chain, close in (
        ("serve_canary", ["HAI_1 canary deploy"], ["HAI_1 canary deploy", "HAI_1 stable deploy"]),
        ("canary_check", ["HAI_1 canary check"], ["HAI_1 canary check"]),
        ("promote", ["HAI_1 promotion"], ["HAI_1 promotion"]),
        ("owner_notice", [], ["HAI_1 owner notice"]),
    ):
        failing = (("serve_deploy", "HAI_1"),) if step.startswith("serve") else ((step, "HAI_1"),)
        recorder = Recorder(both, failing=failing)
        failures = recorder.run()
        require(reported(failures, chain, close), f"{step}: failures {failures}")
        other = [name for name, hai_type in recorder.steps() if hai_type == "HAI_2"]
        require(other == complete, f"HAI_2 did not complete after HAI_1 failed at {step}: {other}")
    failed = Recorder({"HAI_1": CHALLENGER}, failing=(("promote", "HAI_1"),))
    require(reported(failures := failed.run(), ["promotion"], ["promotion"]), f"a failed promotion was not reported once by each pass: {failures}")
    require(failed.names() == [*CANARY_STEPS, "promote", "serve_stable", "owner_notice"], f"a failed promotion did not end the canary: {failed.steps()}")
    require(failed.outcome() == "promotion_failed", f"the notice after a failed promotion: {failed.outcome()}")
    unchecked = Recorder({"HAI_1": CHALLENGER}, failing=(("canary_check", "HAI_1"),))
    failures = unchecked.run()
    require(reported(failures, ["canary check"], ["canary check"]), f"a failed check was not reported once by each pass: {failures}")
    require(unchecked.names() == [*CANARY_STEPS, "serve_stable", "owner_notice"] and unchecked.outcome() == "held", f"a failed check: {unchecked.steps()}")

    class Undeployed(Recorder):
        def launch(self, step: str, run: str, training: dict[str, Any]) -> None:
            self.failing = (("serve_deploy", "HAI_1"),) if training.get("deploy_mode") == "canary" else ()
            super().launch(step, run, training)

    undeployed = Undeployed({"HAI_1": CHALLENGER})
    failures = undeployed.run()
    require(reported(failures, ["canary deploy"], ["canary deploy"]), f"a failed canary deploy was not reported once by each pass: {failures}")
    require(undeployed.names() == ["serve_canary", "serve_stable", "owner_notice"], f"a failed canary deploy: {undeployed.steps()}")
    require(undeployed.outcome() == "held", f"a failed canary deploy was not announced: {undeployed.outcome()}")


def a_lost_reply_of_the_check_never_leaves_the_canary() -> None:
    """The stored decision counts, not the reply: a lost reply of an ended check goes on with a stored promote, ends the canary after a stored hold and, with
    nothing stored, ends it too, because an ended check never runs again. A check that still runs may yet store its result, so nothing is deployed."""
    unjudged = ["canary check: the check stored no result"]
    for decision, end, steps, outcome, chain, close in (
        ("hold", "succeeded", [*CANARY_STEPS, "serve_stable", "owner_notice"], "held", [], []),
        ("hold", "failed", [*CANARY_STEPS, "serve_stable", "owner_notice"], "held", [], []),
        ("promote", "succeeded", WHOLE_CHAIN, "promoted", [], []),
        ("promote", "failed", WHOLE_CHAIN, "promoted", [], []),
        (None, "succeeded", [*CANARY_STEPS, "serve_stable", "owner_notice"], "held", unjudged, unjudged),
        ("promote", "running", [*CANARY_STEPS, "owner_notice"], "held_canary_not_ended", ["canary check"], []),
    ):
        recorder = Recorder({"HAI_1": CHALLENGER}, canary=decision)
        recorder.lost = {"canary_check": end}
        failures = recorder.run()
        require(recorder.names() == steps and recorder.outcome() == outcome, f"{decision} {end}: {recorder.steps()} {recorder.outcome()}")
        require(reported(failures, chain, close), f"{decision} {end}: failures {failures}")


def a_lost_reply_of_the_promotion_is_read_from_its_end_record() -> None:
    """A promotion whose reply is lost and that ended goes on to the rollout. One that still runs is announced as unfinished and deploys nothing. When it has
    ended, a later run releases, rolls out and launches no second promotion."""
    ended = Recorder({"HAI_1": CHALLENGER})
    ended.lost = {"promote": "succeeded"}
    require(ended.run() == CLEAN and ended.names() == WHOLE_CHAIN and ended.outcome() == "promoted", f"a lost reply stopped the chain: {ended.steps()}")
    running = Recorder({"HAI_1": CHALLENGER})
    running.lost = {"promote": "running"}
    failures = running.run()
    require(reported(failures, ["promotion"], []), f"a promotion that still runs was not reported once: {failures}")
    require(running.names() == [*CANARY_STEPS, "promote", "owner_notice"], f"it deployed while the promotion runs: {running.steps()}")
    require(running.outcome() == "promotion_unfinished", f"the notice: {running.outcome()}")
    running.forget_faults()
    running.ends[training_contract.chain_run_id(RESEARCH, "HAI_1", "promote")] = "succeeded"
    running.calls.clear()
    running.run()
    require(running.names()[:2] == ["release_online", "serve_stable"] and "promote" not in running.names(), f"the later run: {running.steps()}")


def an_unfinished_promotion_gets_exactly_one_more_notice_when_it_ends() -> None:
    """The owner is told of an unfinished promotion once, however often the chain runs, and once more when the chain has ended, whatever the end is."""
    for end, failing, outcome in (
        ("succeeded", (), "promoted"),
        ("failed", (), "promotion_failed"),
        ("succeeded", (("release_online", "HAI_1"),), "promoted_not_rolled_out"),
        ("succeeded", (("serve_deploy", "HAI_1"),), "promoted_not_rolled_out"),
    ):
        recorder = Recorder({"HAI_1": CHALLENGER})
        recorder.lost = {"promote": "running"}
        recorder.run()
        recorder.run()
        require(recorder.told() == [("notice", "promotion_unfinished")], f"{end}: while the promotion ran: {recorder.told()}")
        recorder.forget_faults()
        recorder.failing = failing
        recorder.end("promote", end)
        recorder.run()
        recorder.run()
        require(recorder.told() == [("notice", "promotion_unfinished"), ("notice_final", outcome)], f"{end} {failing}: {recorder.told()}")
        final = [call[2] for call in recorder.calls if call[0] == "owner_notice"][-1]
        require(final == training_contract.chain_run_id(RESEARCH, "HAI_1", "notice_final"), f"the run of the last notice: {final}")
    stopped = Recorder({"HAI_1": CHALLENGER}, failing=(("release_online", "HAI_1"),))
    for _ in range(2):
        failures = stopped.run()
        require(stopped.told() == [("notice_final", "promoted_not_rolled_out")], f"a chain that has ended was announced otherwise: {stopped.told()}")
        require(reported(failures, ["release"], ["release"]), f"the same outcome is no failure of the notice: {failures}")


def the_last_notice_is_sent_when_the_outcome_keeps_its_name() -> None:
    """A stable deployment that has not ended and one that ended as failed have the same outcome. The owner is told again when no step can change it."""
    for canary, outcome in (("promote", "promoted_not_rolled_out"), ("hold", "held_canary_not_ended")):
        recorder = Recorder({"HAI_1": CHALLENGER}, canary=canary)
        recorder.lost = {"serve_stable": "running"}
        recorder.run()
        recorder.run()
        require(recorder.told() == [("notice", outcome)], f"{outcome}: while the deployment ran: {recorder.told()}")
        recorder.forget_faults()
        recorder.end("stable_deploy", "failed")
        recorder.run()
        recorder.run()
        require(recorder.told() == [("notice", outcome), ("notice_final", outcome)], f"{outcome}: after the deployment failed: {recorder.told()}")


FAILED_OPEN_NOTICE = "HAI_1 owner notice: the notice before the last one failed: its launch ended failed"


def the_last_notice_does_not_wait_for_the_receipt_of_the_open_one() -> None:
    """A notice whose launch failed is never launched again. An open one that failed does not hold back the last one, and every pass over the ended chain
    reports it once. A last one that failed is reported by every pass and publishes nothing more."""
    recorder = Recorder({"HAI_1": CHALLENGER}, failing=(("owner_notice", "HAI_1"),))
    recorder.lost = {"promote": "running"}
    for _ in range(2):
        failures = recorder.run()
        require(reported(failures, ["promotion"], ["owner notice"]), f"the failed open notice was not reported once while the chain could change: {failures}")
    recorder.forget_faults()
    recorder.end("promote")
    for _ in range(2):
        failures = recorder.run()
        require(failures == ([], [FAILED_OPEN_NOTICE]), f"the ended chain does not report the failed open notice: {failures}")
    require(recorder.told() == [("notice", "promotion_unfinished"), ("notice_final", "promoted")], f"after a failed open notice: {recorder.told()}")
    failed = Recorder({"HAI_1": CHALLENGER}, failing=(("owner_notice", "HAI_1"),))
    for _ in range(3):
        failures = failed.run()
        require(reported(failures, [], ["owner notice"]), f"a failed last notice was not reported: {failures}")
    require(failed.told() == [("notice_final", "promoted")], f"a failed last notice was launched again: {failed.told()}")


def a_second_open_outcome_sends_nothing() -> None:
    """The one further notice is kept for the end: while the chain can still change, another open outcome is no message.
    The receipt says that the first one was sent, also when its launch has no end record."""
    recorder = Recorder({"HAI_1": CHALLENGER})
    recorder.lost = {"promote": "running"}
    recorder.run()
    recorder.forget_faults()
    recorder.end("promote")
    recorder.lost = {"serve_stable": "running"}
    del recorder.ends[training_contract.chain_run_id(RESEARCH, "HAI_1", "notice")]
    recorder.run()
    require(recorder.told() == [("notice", "promotion_unfinished")], f"a second open outcome was sent: {recorder.told()}")
    recorder.forget_faults()
    recorder.end("stable_deploy")
    require(recorder.run() == CLEAN and recorder.told()[1:] == [("notice_final", "promoted")], f"the end was not sent: {recorder.told()}")

    waiting = Recorder({"HAI_1": CHALLENGER}, canary="hold")
    waiting.lost = {"canary_check": "running"}
    waiting.run()
    waiting.forget_faults()
    waiting.objects.update(waiting.pending)
    waiting.end("canary")
    waiting.run()
    require(waiting.told() == [("notice", "held_canary_not_ended"), ("notice_final", "held")], f"a hold after an unfinished check: {waiting.told()}")


def a_final_notice_is_never_followed() -> None:
    """After the receipt of the last notice nothing is sent, whatever the chain finds later. A receipt of schema 1 is the last one when its outcome is
    promoted or held. A receipt that cannot be read or is malformed sends nothing either, and it does not stop the task ``chain``, which reads no notice."""
    first, last = (training_contract.record_key(kind, RESEARCH, "HAI_1") for kind in ("notice", "notice_final"))
    final = [(last, {"schema": 2, "outcome": outcome, "final": True}) for outcome in training_contract.PROMOTION_OUTCOMES]
    for key, receipt in (*final, *((first, {"schema": 1, "outcome": outcome}) for outcome in ("promoted", "held"))):
        for lost in ({}, {"promote": "running"}):
            recorder = Recorder({"HAI_1": CHALLENGER})
            recorder.objects[key] = json.dumps(receipt).encode()
            recorder.lost = dict(lost)
            recorder.run()
            require(recorder.told() == [], f"{key} {receipt} {lost}: {recorder.told()}")
    opened = Recorder({"HAI_1": CHALLENGER})
    opened.objects[first] = b'{"outcome": "promoted_not_rolled_out", "schema": 1}'
    require(opened.run() == CLEAN and opened.told() == [("notice_final", "promoted")], f"an open receipt of schema 1: {opened.told()}")
    good = {"schema": 2, "outcome": "promoted_not_rolled_out", "final": False}
    malformed = [
        b"{",
        b"[]",
        b"null",
        b"{}",
        *(json.dumps({**good, **change}).encode() for change in ({"outcome": "approved"}, {"final": True}, {"final": 0}, {"schema": 3}, {"schema": 1})),
    ]
    malformed_last = [
        b"null",
        *(json.dumps(body).encode() for body in (good, {"schema": 1, "outcome": "promoted"}, {"schema": 1, "outcome": "held", "final": True})),
    ]
    for key, body in (*((first, body) for body in malformed), *((last, body) for body in malformed_last)):
        recorder = Recorder({"HAI_1": CHALLENGER})
        recorder.objects[key] = body
        failures = recorder.run()
        require(recorder.told() == [] and reported(failures, [], [key]), f"{key} {body!r}: {failures} {recorder.told()}")
    for key in (first, last):
        recorder = Recorder({"HAI_1": CHALLENGER})
        recorder.unreadable = {key}
        failures = recorder.run()
        require(recorder.told() == [] and reported(failures, [], ["cannot be read"]), f"an unreadable receipt: {failures} {recorder.told()}")
        require(recorder.names() == WHOLE_CHAIN[:-1], f"an unreadable receipt stopped the steps of the chain, which read no notice: {recorder.steps()}")


def a_failed_promotion_of_a_first_champion_deploys_what_production_names() -> None:
    recorder = Recorder({"HAI_1": CHALLENGER}, production=None, failing=(("promote", "HAI_1"),))
    failures = recorder.run()
    require(reported(failures, ["promotion"], ["promotion"]), f"failures: {failures}")
    require(recorder.names() == ["promote", "serve_stable", "owner_notice"] and recorder.outcome() == "promotion_failed", f"steps: {recorder.steps()}")
    waiting = Recorder({"HAI_1": CHALLENGER}, production=None)
    waiting.killed = {"promote": "before"}
    waiting.run()
    require(waiting.names() == ["owner_notice"] and waiting.outcome() == "promotion_unfinished", f"a first champion whose task was killed: {waiting.steps()}")


def a_killed_chain_task_is_closed_by_the_close_task() -> None:
    """The close pass runs after a killed chain task and reads what is stored. An ended check decides, a check that was not launched or still runs leaves the
    canary to its expiry, and a second run finishes the chain and launches no step twice. A check that ended with no result is a failure that the close pass
    reports from the records, though the task that launched it was killed."""
    for decision, end, steps, outcome, found in (
        ("promote", "before", ["serve_canary", "owner_notice"], "held_canary_not_ended", []),
        ("promote", "running", [*CANARY_STEPS, "owner_notice"], "held_canary_not_ended", []),
        ("promote", "succeeded", [*CANARY_STEPS, "owner_notice"], "promotion_unfinished", []),
        ("hold", "succeeded", [*CANARY_STEPS, "serve_stable", "owner_notice"], "held", []),
        (None, "failed", [*CANARY_STEPS, "serve_stable", "owner_notice"], "held", ["HAI_1 canary check: the check stored no result"]),
    ):
        recorder = Recorder({"HAI_1": CHALLENGER}, canary=decision)
        recorder.killed = {"canary_check": end}
        failures = recorder.run()
        require(recorder.names() == steps and recorder.outcome() == outcome, f"{decision} {end}: {recorder.steps()} {recorder.outcome()}")
        require(failures == (["the chain task was killed"], found), f"{decision} {end}: the close pass found {failures}")
    recorder = Recorder({"HAI_1": CHALLENGER})
    recorder.killed = {"canary_check": "succeeded"}
    recorder.run()
    recorder.forget_faults()
    recorder.run()
    launched = [name for name in recorder.names() if name != "owner_notice"]
    require(launched == WHOLE_CHAIN[:-1], f"a second run did not finish the chain with one launch of each step: {launched}")


def one_attempt_of_the_close_task_ends_a_chain_that_was_killed() -> None:
    """The task ``chain`` was killed during a step and that job ends later. One attempt of the task ``close`` sends the open notice, goes on with the steps that
    are left and sends exactly one last notice. Another attempt launches nothing. An open notice that cannot be sent does not stop the last one, and each
    attempt reports it."""
    for step, opened in (("canary_deploy", "held_canary_not_ended"), ("canary", "held_canary_not_ended"), ("promote", "promotion_unfinished")):
        for refused in (False, True):
            name = {"canary_deploy": "serve_canary", "canary": "canary_check", "promote": "promote"}[step]
            recorder = Recorder({"HAI_1": CHALLENGER})
            recorder.killed = {name: "running"}
            try:
                promotion_chain.advance(RESEARCH, recorder.types, promotion_chain.Steps(recorder.launch, recorder.read, recorder.ended))
            except Killed:
                recorder.forget_faults()
            if refused:
                recorder.end("notice", "failed")
            ended: tuple[list[str], list[str]] = ([FAILED_OPEN_NOTICE] * refused, [])
            require((found := recorder.finish()) == ended, f"{step}: an attempt ended the chain with {found}, not {ended}")
            told = [("notice", opened)] * (not refused) + [("notice_final", "promoted")]
            require(recorder.told() == told, f"{step}: the owner was told {recorder.told()}, not {told}")
            require(recorder.names()[-2] == "serve_stable", f"{step}: the rollout did not run before the last notice: {recorder.steps()}")
            recorder.calls.clear()
            require((found := recorder.finish()) == ended and recorder.calls == [], f"{step}: another attempt launched {recorder.steps()} and found {found}")


def a_failed_open_notice_is_reported_by_the_attempt_that_ends_the_chain() -> None:
    """The open notice fails in an attempt that leaves the promotion running, and that attempt reports it once. The later attempt sends the last notice, and
    its failure names the open one, so the task ``close`` fails for good and is not repeated."""
    recorder = Recorder({"HAI_1": CHALLENGER}, failing=(("owner_notice", "HAI_1"),))
    recorder.lost = {"promote": "running"}
    promotion_chain.advance(RESEARCH, recorder.types, promotion_chain.Steps(recorder.launch, recorder.read, recorder.ended))
    failures, unfinished = recorder.finish()
    told = [failure for failure in failures if "owner notice" in failure]
    require(unfinished == ["HAI_1"] and len(told) == 1, f"the first attempt: {failures} {unfinished}")
    recorder.forget_faults()
    recorder.end("promote")
    for attempt in (2, 3):
        found = recorder.finish()
        require(found == ([FAILED_OPEN_NOTICE], []), f"attempt {attempt} found {found}")
    require(recorder.told() == [("notice", "promotion_unfinished"), ("notice_final", "promoted")], f"the owner was told {recorder.told()}")


def an_attempt_names_each_type_that_has_not_ended() -> None:
    """A promotion that still runs after an attempt leaves its type unfinished, with the reason and without a last notice. The chain of the other type ends. A
    last notice whose own launch has no end record is not done either. A later attempt joins that launch, and it is not sent twice."""
    recorder = Recorder({"HAI_1": CHALLENGER, "HAI_2": {**CHALLENGER, "model": "m4", "version": "7"}})
    recorder.lost = {"promote": "running"}
    recorder.ends[training_contract.chain_run_id(RESEARCH, "HAI_2", "promote")] = "succeeded"
    promotion_chain.advance(RESEARCH, recorder.types, promotion_chain.Steps(recorder.launch, recorder.read, recorder.ended))
    for attempt in (1, 2):
        failures, unfinished = recorder.finish()
        require(unfinished == ["HAI_1"], f"attempt {attempt}: unfinished {unfinished}")
        require(len(failures) == 1 and "HAI_1 promotion" in failures[0], f"attempt {attempt}: failures {failures}")
    said = [(call[3]["hai_type"], call[3]["outcome"]) for call in recorder.calls if call[0] == "owner_notice"]
    require(sorted(said) == [("HAI_1", "promotion_unfinished"), ("HAI_2", "promoted")], f"the owner was told {said}")
    recorder.forget_faults()
    recorder.end("promote")
    recorder.lost = {"owner_notice": "running"}
    failures, unfinished = recorder.finish()
    require(unfinished == ["HAI_1"] and "HAI_1 owner notice" in str(failures), f"a last notice with no end was done: {unfinished} {failures}")
    last = [call[2] for call in recorder.calls if call[0] == "owner_notice" and call[3]["outcome"] == "promoted" and call[3]["hai_type"] == "HAI_1"]
    require(set(last) == {training_contract.chain_run_id(RESEARCH, "HAI_1", "notice_final")}, f"the last notice has another run: {last}")
    recorder.end("notice_final")
    recorder.calls.clear()
    require(recorder.finish() == ([], []) and recorder.calls == [], f"the ended chain launched {recorder.steps()}")


def what_cannot_change_is_not_waited_for() -> None:
    """A failure that every later attempt would find again leaves nothing unfinished: a malformed research record or receipt and a last notice whose launch
    failed. What cannot be read now is unfinished, because a later attempt may read it, and a read that works again leaves no failure behind."""
    research, first = (training_contract.record_key(kind, RESEARCH, "HAI_1") for kind in ("research", "notice"))
    check = training_contract.chain_run_id(RESEARCH, "HAI_1", "canary")
    for key in (research, first):
        recorder = Recorder({"HAI_1": CHALLENGER})
        recorder.objects[key] = b"{"
        failures, unfinished = recorder.finish()
        require(len(failures) == 1 and unfinished == [], f"malformed {key}: {failures} {unfinished}")
    failed = Recorder({"HAI_1": CHALLENGER}, failing=(("owner_notice", "HAI_1"),))
    promotion_chain.advance(RESEARCH, failed.types, promotion_chain.Steps(failed.launch, failed.read, failed.ended))
    for _ in range(2):
        failures, unfinished = failed.finish()
        require(len(failures) == 1 and "owner notice" in failures[0] and unfinished == [], f"a failed last notice: {failures} {unfinished}")
    require(len(failed.told()) == 1, f"a failed last notice was sent again: {failed.told()}")
    for fault in (research, first, check):
        recorder = Recorder({"HAI_1": CHALLENGER})
        recorder.unreadable = {fault}
        failures, unfinished = recorder.finish()
        unread = [failure for failure in failures if "cannot be read" in failure]
        require(unfinished == ["HAI_1"] and len(unread) == len(failures) > 0, f"{fault}: {failures} {unfinished}")
        require(not recorder.told(), f"{fault}: the owner was told {recorder.told()}")
        recorder.forget_faults()
        require(recorder.finish() == ([], []), f"{fault}: the later attempt did not end the chain")
    require(Recorder({"HAI_1": None}).finish() == ([], []), "a type without a challenger is waited for")


def a_record_that_cannot_be_read_now_ends_nothing() -> None:
    """A read that fails is not an absent record: the canary may have passed, so nothing is deployed or promoted, the failure is named and a later run goes
    on with what is stored. The same holds for a launch record that cannot be read."""
    for fault in (training_contract.record_key("canary", RESEARCH, "HAI_1"), training_contract.chain_run_id(RESEARCH, "HAI_1", "canary")):
        recorder = Recorder({"HAI_1": CHALLENGER})
        recorder.killed = {"promote": "before"}
        recorder.run()
        recorder.forget_faults()
        recorder.calls.clear()
        recorder.unreadable = {fault}
        failures = recorder.run()
        require(reported(failures, ["cannot be read"], ["cannot be read"]), f"{fault}: failures {failures}")
        require(recorder.calls == [], f"{fault}: something was launched on an unknown state: {recorder.steps()}")
        recorder.forget_faults()
        recorder.run()
        require(recorder.names()[:3] == ["promote", "release_online", "serve_stable"], f"{fault}: the later run: {recorder.steps()}")


def refused_listing(read: promotion_chain.Read, key: str, why: str) -> None:
    """The read of ``key`` ends in the refusal of its listing, whether the key is stored or not."""
    try:
        found = read(key)
    except promotion_chain.RecordUnreadable as error:
        require(str(error) == f"{key} cannot be listed: AccessDenied", f"{why}: {error}")
    else:
        raise AssertionError(f"{why}: the launch role may not list {key!r} and it was read as {found!r}")


def a_record_is_read_only_after_a_listing_of_its_exact_key_names_it() -> None:
    """With the policy documents of the launch role, the reader of the chain lists the exact key of a record and reads the record only when the listing
    names it. Every record that the scheduler reads is absent before it is stored and read once it is, for a research run ID of each length. A key that only
    begins with the key of the record is not the record. The read of an absent key answers 403 here, so a reader that does not list first reads nothing."""
    objects: dict[str, bytes] = {}
    bucket = LaunchRoleBucket(objects)
    read = airflow_steps.object_reader(bucket, BUCKET)
    runs = (RESEARCH, *(training_contract.research_run_id(BASE, attempt) for attempt in (2, 9, 10, 99)))
    require(sorted({len(run) for run in runs}) == [17, 19, 20], f"the research run IDs of the case do not have the three lengths of the form: {runs}")
    for run, kind, hai_type in itertools.product(runs, READ_KINDS, training_contract.HAI_TYPES):
        key = training_contract.record_key(kind, run, hai_type)
        require(read(key) is None, f"{key} is not stored and was not read as absent")
        objects[f"{key}.tmp"], objects[f"{key}/part"] = b"longer", b"deeper"
        require(read(key) is None, f"{key} is not stored, two longer keys begin with it and it was not read as absent")
        require(bucket.reads == [], f"an object was read for {key}, which is not stored: {bucket.reads}")
        objects[key] = b"{}"
        require(read(key) == b"{}" and bucket.reads == [key], f"{key} is stored and was not read once: {bucket.reads}")
        require(bucket.listed[-3:] == [key, key, key], f"the reader did not list exactly {key}: {bucket.listed[-3:]}")
        bucket.reads.clear()


def the_launch_role_lists_only_the_names_of_the_records_that_it_reads() -> None:
    """The list grant names the records that the scheduler reads, by their exact names. A listing that S3 refuses is a failure of the read that names the
    key, and never an absent record: another kind, a deeper folder, a longer and a shorter name, a run ID of another length, a folder and another bucket,
    stored or not. A key of a read kind that the role may list and not get is a failure of the read."""
    objects: dict[str, bytes] = {}
    read, folder = launch_role_reader(objects), f"research/{RESEARCH}/"
    stored = training_contract.record_key("canary", RESEARCH, "HAI_1")
    others = {
        "the replay report, a kind that the scheduler does not read": training_contract.record_key("replay", RESEARCH, "HAI_1"),
        "another kind": f"{folder}report_HAI_1.json",
        "a kind that ends like a read kind": f"{folder}my_canary_HAI_1.json",
        "a deeper folder": f"{folder}deeper/canary_HAI_1.json",
        "folders in the place of the run": "research/a/b/c/d/canary_HAI_1.json",
        "a longer name": f"{stored}.tmp",
        "a longer type": f"{folder}canary_HAI_12.json",
        "a shorter name": f"{folder}canary_HAI_.json",
        "a name without a type": f"{folder}canary.json",
        "a run ID with seven digits": f"research/{RESEARCH[:-1]}/canary_HAI_1.json",
        "a run ID with a three digit attempt": f"research/{RESEARCH}_100/canary_HAI_1.json",
        "a run ID of the stamp form": "research/20261101T000000Z-abcdef01/canary_HAI_1.json",
        "a research run of one model": f"research/{training_contract.research_run_id(BASE).replace('research_', 'research_ols_')}/canary_HAI_1.json",
        "the folder of the run": folder,
        "the folder of the records": "research/",
        "a record name outside research": f"promote/{RESEARCH}/canary_HAI_1.json",
        "a record name under another folder": f"other/{stored}",
        "a name alone": "canary_HAI_1.json",
        "no name": "",
    }
    for why, key in others.items():
        require(not launch_role_may("s3:ListBucket", BUCKET, **{"s3:prefix": (key,)}), f"{why}: the launch role may list with the prefix {key!r}")
        refused_listing(read, key, f"{why}, not stored")
        if key and not key.endswith("/"):
            objects[key] = b"{}"
            refused_listing(read, key, f"{why}, stored")
    require(not launch_role_may("s3:ListBucket", BUCKET), "the launch role may list the bucket without a prefix")
    require(not launch_role_may("s3:ListBucket", f"{BUCKET}-other", **{"s3:prefix": (stored,)}), "the launch role may list a record name in another bucket")
    objects[stored] = b"{}"
    refused_listing(airflow_steps.object_reader(LaunchRoleBucket(objects), f"{BUCKET}-other"), stored, "another bucket")
    require(read(stored) == b"{}", f"{stored} is stored in the bucket of the role and was not read")
    same_length = f"research/{RESEARCH[:-2]}/x/canary_HAI_1.json"
    require(len(same_length) == len(stored), "the name with a folder in the place of two digits is not as long as the name of a record")
    require(
        launch_role_may("s3:ListBucket", BUCKET, **{"s3:prefix": (same_length,)}),
        "a ? of the grant stands for any one character, and a name of the length of a record with other characters in the place of its digits is refused",
    )
    for kind in training_contract.RECORD_KINDS:
        key = training_contract.record_key(kind, RESEARCH, "HAI_6")
        allowed = launch_role_may("s3:ListBucket", BUCKET, **{"s3:prefix": (key,)})
        require(allowed == (kind in READ_KINDS), f"the launch role {'may' if allowed else 'may not'} list the name of the {kind} record")


def an_unreadable_record_shows_no_text_of_the_network() -> None:
    """The reader of the data bucket names the key, the call that failed (the listing or the read) and the error code. A code that is no short identifier is
    text of the network, so the type of the error stands in its place, in the failure of the chain too. A read that S3 refuses after the listing named the
    key is a failure: no code of a refused read is an absent record."""
    key = training_contract.record_key("research", RESEARCH, "HAI_1")
    codes = (("SlowDown", "SlowDown"), ("AccessDenied", "AccessDenied"), ("Slow\nHAI_1 promotion: done", "ClientError"), ("", "ClientError"))
    for (code, shown), (operation, verb) in itertools.product((*codes, ("A" * 65, "ClientError")), (("ListObjectsV2", "listed"), ("GetObject", "read"))):

        def refuse(code: str = code, operation: str = operation, **_: Any) -> Any:
            raise ClientError({"Error": {"Code": code}}, operation)

        def named(**arguments: Any) -> dict[str, Any]:
            return {"KeyCount": 1, "IsTruncated": False, "Contents": [{"Key": arguments["Prefix"]}]}

        store = SimpleNamespace(list_objects_v2=refuse if operation == "ListObjectsV2" else named, get_object=refuse)
        recorder = Recorder({"HAI_1": CHALLENGER})
        steps = promotion_chain.Steps(recorder.launch, airflow_steps.object_reader(store, "bucket"), recorder.ended)
        failures, unfinished = promotion_chain.finish(RESEARCH, ("HAI_1",), steps)
        wanted = [f"HAI_1 research record: {key} cannot be {verb}: {shown}"]
        require(failures == wanted and unfinished == ["HAI_1"], f"{operation} {code!r}: {failures} {unfinished}")


def a_check_that_ends_during_the_close_pass_keeps_its_result() -> None:
    """The end record is read before the canary result: the other order could read no result, then the end of the check that stored it in between, and would
    end a canary that passed."""
    recorder = Recorder({"HAI_1": CHALLENGER})
    recorder.lost = {"canary_check": "running"}
    result, check = training_contract.record_key("canary", RESEARCH, "HAI_1"), training_contract.chain_run_id(RESEARCH, "HAI_1", "canary")
    steps = promotion_chain.Steps(recorder.launch, recorder.read, recorder.ended)
    promotion_chain.advance(RESEARCH, ("HAI_1",), steps)
    recorder.calls.clear()

    def finish() -> None:
        recorder.objects.update({result: recorder.pending.pop(result)} if result in recorder.pending else {})
        recorder.ends[check] = "succeeded"

    def read(key: str) -> bytes | None:
        body = recorder.read(key)
        if key == result:
            finish()
        return body

    promotion_chain.close(RESEARCH, ("HAI_1",), promotion_chain.Steps(recorder.launch, read, recorder.ended))
    require(recorder.names() == ["owner_notice"], f"a canary that passed was ended: {recorder.steps()}")


def a_failed_release_or_rollout_is_announced_as_not_rolled_out() -> None:
    """A promotion that was not rolled out is never announced as promoted: a failed release stops the rollout, a failed rollout is reported, and both
    notices say the promotion did not roll out."""
    recorder = Recorder({"HAI_1": CHALLENGER}, failing=(("release_online", "HAI_1"),))
    failures = recorder.run()
    require(
        failures == (["HAI_1 release: its launch ended failed"],) * 2,
        f"a failed release was not reported: {failures}",
    )
    require(("serve_stable", "HAI_1") not in recorder.steps(), "the rollout ran after a failed release")
    require(recorder.calls[-1][0] == "owner_notice" and recorder.calls[-1][3]["outcome"] == "promoted_not_rolled_out", f"the notice: {recorder.calls[-1]}")

    class Stopping(Recorder):
        def launch(self, step: str, run: str, training: dict[str, Any]) -> None:
            self.failing = (("serve_deploy", "HAI_1"),) if training.get("deploy_mode") == "stable" else ()
            super().launch(step, run, training)

    stopped = Stopping({"HAI_1": CHALLENGER})
    failures = stopped.run()
    require(reported(failures, ["rollout"], ["rollout"]), f"a failed rollout was not reported: {failures}")
    require(stopped.calls[-1][3]["outcome"] == "promoted_not_rolled_out", f"the notice after a failed rollout: {stopped.calls[-1]}")


LAST_NOTICE_FAILED = "HAI_1 owner notice: the last notice failed: its launch ended failed"
OTHER_CHALLENGER = {**CHALLENGER, "model": "m4", "version": "7"}


def a_failure_for_good_is_reported_by_every_attempt() -> None:
    """A launch that ended as failed is a failure of every later attempt of the task ``close``, and none of them launches anything: the last notice that
    stored its receipt before its launch failed, the promotion, the release and the rollout."""
    for name, failing, lost, wanted in (
        ("the last notice", (), {"owner_notice": "failed"}, LAST_NOTICE_FAILED),
        ("the promotion", (("promote", "HAI_1"),), {}, "HAI_1 promotion: its launch ended failed"),
        ("the release", (("release_online", "HAI_1"),), {}, "HAI_1 release: its launch ended failed"),
        ("the rollout", (), {"serve_stable": "failed"}, "HAI_1 rollout: its launch ended failed"),
    ):
        recorder = Recorder({"HAI_1": CHALLENGER}, failing=failing)
        recorder.lost = {step: end for step, end in lost.items() if step != "owner_notice"}
        recorder.advance()
        recorder.lost = dict(lost)
        for attempt in (1, 2, 3):
            require((found := recorder.finish()) == ([wanted], []), f"{name}: attempt {attempt} found {found}, not {wanted} alone and nothing unfinished")
            require(attempt == 1 or recorder.calls == [], f"{name}: attempt {attempt} launched {recorder.steps()}")
            recorder.forget_faults()
            recorder.calls.clear()


def a_failure_of_one_type_outlasts_the_wait_for_another_type() -> None:
    """The last notice of one type stores its receipt and its launch fails, while the research record of another type cannot be read. The attempt reports both
    and waits for the other type. The later attempts read that record, end that chain and still report the failed notice, so the task ``close`` fails."""
    recorder = Recorder({"HAI_1": CHALLENGER, "HAI_2": OTHER_CHALLENGER})
    recorder.unreadable = {training_contract.record_key("research", RESEARCH, "HAI_2")}
    recorder.advance()
    recorder.lost = {"owner_notice": "failed"}
    failures, unfinished = recorder.finish()
    unread = [failure for failure in failures if failure.startswith("HAI_2 research record") and "cannot be read" in failure]
    require(unfinished == ["HAI_2"] and LAST_NOTICE_FAILED in failures and len(unread) == 1 == len(failures) - 1, f"the first attempt: {failures} {unfinished}")
    recorder.forget_faults()
    for attempt in (2, 3):
        require((found := recorder.finish()) == ([LAST_NOTICE_FAILED], []), f"attempt {attempt} found {found}, not the failed last notice of HAI_1")
    said = sorted((call[1], *told) for call, told in zip([call for call in recorder.calls if call[0] == "owner_notice"], recorder.told(), strict=True))
    wanted = [("HAI_1", "notice_final", "promoted"), ("HAI_2", "notice", "held_canary_not_ended"), ("HAI_2", "notice_final", "promoted")]
    require(said == wanted, f"the owner was told {said}")


def a_refused_stable_deployment_is_still_to_do() -> None:
    """The launcher refuses the stable deployment before its claim, so that deployment has no end record and may still run: after a failed promotion and after
    a hold alike, the chain has not ended. Each attempt names the refusal and the type, the owner has the open notice alone, and the attempt that deploys
    sends the last notice. The failed promotion is reported by every attempt."""
    for canary, failing, opened, outcome, kept in (
        ("promote", (("promote", "HAI_1"),), "promotion_failed", "promotion_failed", ["HAI_1 promotion: its launch ended failed"]),
        ("hold", (), "held_canary_not_ended", "held", []),
    ):
        recorder = Recorder({"HAI_1": CHALLENGER}, canary=canary, failing=failing)
        recorder.advance()
        recorder.refused = {"serve_stable": "FamilyBusy"}
        for attempt in (1, 2):
            found = recorder.finish()
            require(found == ([*kept, "HAI_1 stable deploy: FamilyBusy"], ["HAI_1"]), f"{canary}: attempt {attempt} found {found}")
        require(recorder.told() == [("notice", opened)], f"{canary}: the owner was told {recorder.told()} before the canary ended")
        recorder.forget_faults()
        require((found := recorder.finish()) == (kept, []), f"{canary}: the attempt that deploys found {found}")
        require(recorder.told() == [("notice", opened), ("notice_final", outcome)], f"{canary}: the owner was told {recorder.told()}")
        require(recorder.names()[-2] == "serve_stable", f"{canary}: the stable deployment did not run before the last notice: {recorder.steps()}")


REFUSAL = "FamilyBusy: another job of the family runs"
CHAIN_RUNS = {step: training_contract.chain_run_id(RESEARCH, "HAI_1", step) for step in training_contract.CHAIN_STEPS}
CHAIN_STEP_OF = {run: step for step, run in CHAIN_RUNS.items()}
CHAIN_KEYS = {kind: training_contract.record_key(kind, RESEARCH, "HAI_1") for kind in ("research", "canary", *training_contract.NOTICE_KINDS)}
STORED_CANARY = {"promote": canary_record("HAI_1", "promote"), "hold": canary_record("HAI_1", "hold"), "malformed": b"{"}
STORED_RECEIPTS: dict[str, dict[str, bytes]] = {
    "nothing": {},
    "open": {"notice": b'{"schema": 2, "outcome": "promotion_unfinished", "final": false}'},
    "last": {"notice_final": b'{"schema": 2, "outcome": "promoted", "final": true}'},
    "open_and_last": {
        "notice": b'{"schema": 2, "outcome": "promotion_unfinished", "final": false}',
        "notice_final": b'{"schema": 2, "outcome": "promoted", "final": true}',
    },
    "malformed": {"notice_final": b"null"},
}
LAUNCHERS = ("refused", "passes", "fails", "fails_late", "deployment_refused")
FAILED_STEP_NAMES = {
    "canary_deploy": ("HAI_1 canary deploy:",),
    "canary": ("HAI_1 canary check:",),
    "promote": ("HAI_1 promotion:",),
    "release": ("HAI_1 release:",),
    "stable_deploy": ("HAI_1 rollout:", "HAI_1 stable deploy:"),
    "notice": ("the notice before the last one failed",),
    "notice_final": ("the last notice failed",),
}


class Stored:
    """What is stored for the chain of HAI_1, and a launcher that treats every launch of one attempt in one way: ``passes`` (the job stores what it stores
    and ends with success), ``fails`` (it stores nothing and ends as failed), ``fails_late`` (it stores what a passed job stores and ends as failed),
    ``refused`` (no job runs and the run gets no end record) or ``deployment_refused`` (a serve deployment is refused and every other launch passes)."""

    def __init__(self, ends: Mapping[str, str | None], objects: Mapping[str, bytes], launcher: str) -> None:
        self.ends = {CHAIN_RUNS[step]: end for step, end in ends.items() if end is not None}
        self.objects, self.launcher = dict(objects), launcher
        self.launched: list[str] = []
        self.refused: list[str] = []
        self.again: list[str] = []

    def launch(self, template: str, run: str, parameters: dict[str, Any]) -> None:
        step = CHAIN_STEP_OF[run]
        if run in self.ends:
            self.again.append(step)
            return
        self.launched.append(step)
        how = self.launcher if self.launcher != "deployment_refused" else "refused" if template == "serve_deploy" else "passes"
        if how == "refused":
            self.refused.append(step)
            raise promotion_chain.StepFailed(REFUSAL)
        if how != "fails" and step == "canary":
            self.objects.setdefault(CHAIN_KEYS["canary"], STORED_CANARY["promote"])
        if how != "fails" and step in training_contract.NOTICE_KINDS:
            self.objects[CHAIN_KEYS[step]] = json.dumps({"schema": 2, "outcome": parameters["outcome"], "final": step == "notice_final"}).encode()
        self.ends[run] = "succeeded" if how == "passes" else "failed"
        if how != "passes":
            raise promotion_chain.StepFailed(f"JobFailed: {template} ended as failed")

    def attempt(self, launcher: str) -> tuple[list[str], list[str]]:
        """One attempt of the task ``close``."""
        self.launcher, self.launched, self.refused = launcher, [], []
        steps = promotion_chain.Steps(self.launch, launch_role_reader(self.objects), lambda template, run: self.ends.get(run))
        return promotion_chain.finish(RESEARCH, ("HAI_1",), steps)

    def unreported(self, failures: Sequence[str]) -> list[str]:
        """The steps whose stored end is failed, and the malformed records, that ``failures`` do not name. A canary step that failed is no failure when the
        check stored a decision. A check that ended with no decision is one, and so is a malformed result beside a canary deployment that ended failed."""
        result = self.objects.get(CHAIN_KEYS["canary"])
        decided = result in (STORED_CANARY["promote"], STORED_CANARY["hold"])
        undeployed = self.ends.get(CHAIN_RUNS["canary_deploy"]) == "failed"
        missing = []
        for step, names in FAILED_STEP_NAMES.items():
            ended = self.ends.get(CHAIN_RUNS[step])
            unusable = step == "canary" and not decided and (ended is not None or (undeployed and result is not None))
            if (ended == "failed" and not (decided and step.startswith("canary"))) or unusable:
                missing += [step] * (not any(name in failure for name in names for failure in failures))
        if self.objects.get(CHAIN_KEYS["notice_final"]) == b"null":
            missing += ["the malformed receipt"] * (not any(CHAIN_KEYS["notice_final"] in failure for failure in failures))
        return missing


RESEARCH_RECORDS = {"later": research_record("HAI_1", CHALLENGER), "first": research_record("HAI_1", CHALLENGER, production=None)}


def stored_states() -> list[tuple[str, dict[str, str | None], dict[str, bytes], str]]:
    """Every combination of what can be stored for the chain of one type: the end of each launch (none, succeeded or failed), the canary result and the
    receipts of the notices. A first champion has no canary and no release, so its chain has the other four launches alone. Each state has a name."""
    found = []
    for production, steps, canaries in (
        ("later", training_contract.CHAIN_STEPS, ("nothing", *STORED_CANARY)),
        ("first", ("promote", "stable_deploy", *training_contract.NOTICE_KINDS), ("nothing",)),
    ):
        for ends in itertools.product((None, "succeeded", "failed"), repeat=len(steps)):
            for canary, receipts in itertools.product(canaries, STORED_RECEIPTS):
                objects = {CHAIN_KEYS["research"]: RESEARCH_RECORDS[production]}
                objects.update({CHAIN_KEYS[kind]: body for kind, body in STORED_RECEIPTS[receipts].items()})
                if canary in STORED_CANARY:
                    objects[CHAIN_KEYS["canary"]] = STORED_CANARY[canary]
                name = f"{production} promotion, ends {dict(zip(steps, ends, strict=True))}, canary result {canary}, receipts {receipts}"
                found.append((name, dict(zip(steps, ends, strict=True)), objects, receipts))
    return found


def two_attempts(ends: Mapping[str, str | None], objects: Mapping[str, bytes], receipts: str, launcher: str) -> tuple[dict[str, Any], bool]:
    """Run an attempt of the task ``close`` from a stored state with a launcher and a second attempt that can launch nothing. Return what the two attempts
    broke, by the name of the rule, each with its evidence, and whether the first attempt launched anything."""
    store = Stored(ends, objects, launcher)
    first = store.attempt(launcher)
    launched, refused = list(store.launched), {"owner notice" if step in training_contract.NOTICE_KINDS else step for step in store.refused}
    named = len([line for line in first[0] if REFUSAL in line]) == len(refused) and first[1] == ["HAI_1"]
    found = {
        "a stored failure is not reported": store.unreported(first[0]),
        "a launch that has ended was launched again": store.again,
        "a notice followed the last one or a malformed receipt": [
            step for step in launched if step in training_contract.NOTICE_KINDS and receipts not in ("nothing", "open")
        ],
        "a refused launch is not named or its chain has ended": [first] * (bool(refused) and not named),
        "every launch ended and the chain has not": [first] * (not refused and bool(first[1])),
        "a chain ended without its stable deployment, and no failed release stopped it": [first]
        * (not first[1] and CHAIN_RUNS["stable_deploy"] not in store.ends and store.ends.get(CHAIN_RUNS["release"]) != "failed"),
    }
    second = store.attempt("refused")
    found["a second attempt that changed no record reports something else"] = [first, second] * (second != first)
    found["an ended chain launched again"] = store.launched * (not first[1])
    return {rule: evidence for rule, evidence in found.items() if evidence}, bool(launched)


def no_attempt_reports_less_than_the_stored_records_hold() -> None:
    """From every stored state of one type's chain and with every launcher, an attempt of the task ``close`` and a second one that can launch nothing:

    - every launch whose end record says failed, and every malformed record, is named by the attempt, whoever launched it and whenever;
    - the second attempt, which changes no record, reports exactly what the first did;
    - a refused launch has no end record, so the attempt names the refusal and the type has not ended; with no refusal the chain ends in one attempt;
    - a chain ends only with an end record of its stable deployment, which ends the canary, or after a release that ended as failed;
    - a launch that has an end record is never launched again, nothing is sent after a last notice or beside a malformed receipt, and an ended chain launches
      nothing.

    A state from which the first launcher launches nothing is the same with every launcher, so the others are left out. A stored state that the tables of
    the chain have no row for raises, which fails the case."""
    broken: dict[str, list[str]] = {}
    for name, ends, objects, receipts in stored_states():
        for launcher in LAUNCHERS:
            found, launched = two_attempts(ends, objects, receipts, launcher)
            for rule, evidence in found.items():
                broken.setdefault(rule, []).append(f"{name}, launcher {launcher}: {evidence}")
            if not launched:
                break
    require(not broken, "; ".join(f"{rule} in {len(lines)} runs, first in: {lines[0]}" for rule, lines in broken.items()))


def launched_tasks(rig: Rig, start: int = 0) -> list[tuple[str, str]]:
    """The tasks the rig started, in order, as (type, what it did): a serve deploy by its mode, a promote-family task by its phase and a features-family task
    that runs the release phase in its feast container as (its model, ``release``): the release names a model and a run, not a type."""
    found = []
    for index in range(start, rig.tasks_started()):
        environment = rig.environment(index)
        if "serve" in environment:
            request = json.loads(environment["serve"]["SERVING_REQUEST"])
            found.append((request["hai_type"], f"serve_{request['deploy_mode']}"))
        elif "feast" in environment:
            found.append((environment["feast"]["RELEASE_MODEL"], environment["feast"]["LAYER_PHASE"]))
        else:
            found.append((json.loads(environment["promote"]["TRAINING_PARAMETERS"]).get("hai_type", ""), environment["promote"]["PHASE"]))
    return found


def one_types_binding_failure_stops_only_its_chain() -> None:
    """A failure to bind one step's run to its code (a throttled or refused write of the binding record) ends that type's chain with a named failure and a hold
    notice, and the other type's chain still runs. A denied and a throttled write are both ordinary runtime boundaries, so both are tried."""
    both = {"HAI_1": CHALLENGER, "HAI_2": {**CHALLENGER, "model": "m4", "version": "7"}}
    first = training_contract.chain_run_id(RESEARCH, "HAI_1", "canary_deploy")
    for code in ("AccessDenied", "SlowDown"):
        rig = Rig()
        rig.stage_runs(RESEARCH)
        stage_records(rig.stage.objects, both)
        rig.stage.objects.pop(training_contract.record_key("canary", RESEARCH, "HAI_1"))
        original = rig.stage.put_object
        key = rig.preflight.code_runs.key(first)

        def put(code: str = code, original: Callable[..., Any] = original, key: str = key, **arguments: Any) -> Any:
            if arguments["Key"] == key:
                raise ClientError({"Error": {"Code": code}}, "PutObject")
            return original(**arguments)

        with world(rig, "research_dag", dag_params()) as current, mock.patch.object(rig.stage, "put_object", side_effect=put):
            current.enter("chain")
            request = request_for("research", RESEARCH, RESEARCH_PARAMS)
            error = refuses(RuntimeError, partial(airflow_steps.research_chain_step, request, current.context))
            current.enter("close")
            waits = refuses(RuntimeError, partial(airflow_steps.research_close_step, request, current.context))
        require("the promotion of HAI_1 has not ended" in str(waits), f"{code}: the close step does not name the type that waits alone: {waits}")
        require("HAI_1 canary deploy" in str(error) and code in str(error), f"{code}: the failure does not name the type, the step and the cause: {error}")
        phases = launched_tasks(rig)
        require(
            phases
            == [
                ("HAI_2", "serve_canary"),
                ("HAI_2", "canary"),
                ("HAI_2", "promote"),
                ("m4", "release"),
                ("HAI_2", "serve_stable"),
                ("HAI_1", "notify"),
                ("HAI_2", "notify"),
            ],
            f"{code}: HAI_1 was not held and announced, or HAI_2 did not run in full: {phases}",
        )


def bad_research_records_are_failures_and_launch_nothing() -> None:
    """A research record that is absent, is no record of the type or names no promotable challenger is a failure of both passes, and nothing is launched.
    Only the null that the research action stores in the field ``challenger`` means a type without a challenger: a ``promotion`` that is no object, or
    that lacks the field, is a malformed record and never a type with nothing to promote."""
    key, whole = training_contract.record_key("research", RESEARCH, "HAI_1"), json.loads(research_record("HAI_1", CHALLENGER))
    bodies: dict[str, bytes | None] = {
        "missing": None,
        "not_json": b"{",
        "ineligible_model": research_record("HAI_1", {**CHALLENGER, "model": "m3"}),
        "no_version": research_record("HAI_1", {"model": "m2"}),
        "another_type": research_record("HAI_2", CHALLENGER),
        "a_line_break_in_the_type": research_record("HAI_2\nHAI_1 promotion: forged", CHALLENGER),
        "no_promotion": research_record("HAI_1", CHALLENGER, drop=("promotion",)),
        **{
            f"promotion_{name}": json.dumps({**whole, "promotion": value}).encode()
            for name, value in (
                ("null", None),
                ("array", []),
                ("text", "none"),
                ("empty", {}),
                ("with_a_text_challenger", {**whole["promotion"], "challenger": "none"}),
            )
        },
    }
    for name, body in bodies.items():
        recorder = Recorder({"HAI_1": CHALLENGER})
        if body is None:
            del recorder.objects[key]
        else:
            recorder.objects[key] = body
        failures = recorder.run(("HAI_1",))
        require(reported(failures, ["research record"], ["research record"]) and not recorder.calls, f"{name}: failures {failures}, calls {recorder.calls}")
        require(failures[0] == failures[1], f"{name}: the two passes report other texts: {failures}")
        require(not any("HAI_2" in line or "forged" in line or "\n" in line for line in failures[0]), f"{name}: a value of the record is shown: {failures}")
    recorder = Recorder({"HAI_1": None})
    require(recorder.run(("HAI_1",)) == CLEAN and not recorder.calls, "a type whose record names no challenger got a chain or a failure")


def a_second_run_of_the_chain_launches_nothing() -> None:
    for production in ("1", None):
        recorder = Recorder({"HAI_1": CHALLENGER}, production=production)
        require(recorder.run() == CLEAN, "a clean chain failed")
        recorder.calls.clear()
        require(recorder.run() == CLEAN and recorder.calls == [], f"a second run launched {recorder.steps()}")


def a_first_champion_skips_the_canary_and_is_promoted_and_rolled_out() -> None:
    """With no Production model in the research record, the chain launches no canary deploy and no canary check, reads no canary result, promotes the
    challenger, launches no release (a first deploy has no hold), rolls out stable-only and announces it."""
    recorder = Recorder({"HAI_1": CHALLENGER, "HAI_2": None}, production=None)
    require(recorder.run() == CLEAN, "a clean first-champion chain reported a failure")
    expected = [("promote", "HAI_1"), ("serve_stable", "HAI_1"), ("owner_notice", "HAI_1")]
    require(recorder.steps() == expected, f"steps: {recorder.steps()}")
    require(not [key for key in recorder.reads if "canary_" in key], f"the first champion read a canary result: {recorder.reads}")
    require(not [key for key in recorder.reads if "online_hold" in key], f"the first champion read a hold key: {recorder.reads}")
    promote, rollout, notice = recorder.calls
    require(promote[3] == {"hai_type": "HAI_1", "model_version": "4", "promotion_mode": "promote", "mlflow": "aws"}, f"promotion: {promote[3]}")
    require(rollout[3] == {"hai_type": "HAI_1", "deploy_mode": "stable"}, f"rollout: {rollout[3]}")
    require(notice[3] == {**chain_parameters("owner_notice"), "outcome": "promoted"}, f"notice: {notice[3]}")
    both = Recorder({"HAI_1": CHALLENGER, "HAI_2": {**CHALLENGER, "model": "m4", "version": "7"}}, production=None)
    require(
        both.run() == CLEAN and [name for name, hai_type in both.steps() if hai_type == "HAI_2"] == ["promote", "serve_stable", "owner_notice"], "HAI_2 differs"
    )


def a_first_champion_does_not_need_a_canary_result_a_later_promotion_does() -> None:
    """A research record that names a Production version, or none of the key at all, keeps the canary: only an explicit empty Production skips it."""
    later = Recorder({"HAI_1": CHALLENGER}, canary=None, production="1")
    failures = later.run()
    require(
        reported(failures, ["canary check"], ["canary check"]) and ("promote", "HAI_1") not in later.steps() and later.outcome() == "held",
        f"a later promotion went on: {later.steps()}",
    )
    unknown = Recorder({"HAI_1": CHALLENGER}, canary=None)
    unknown.objects[training_contract.record_key("research", RESEARCH, "HAI_1")] = research_record("HAI_1", CHALLENGER, drop=("production_version",))
    failures = unknown.run()
    require(
        ("serve_canary", "HAI_1") in unknown.steps() and ("promote", "HAI_1") not in unknown.steps(),
        f"a record without the key skipped the canary: {unknown.steps()}",
    )
    keyless = Recorder({"HAI_1": CHALLENGER})
    keyless.objects[training_contract.record_key("research", RESEARCH, "HAI_1")] = research_record("HAI_1", CHALLENGER, drop=("production_version",))
    require(keyless.run() == CLEAN and ("release_online", "HAI_1") in keyless.steps(), f"a record without the key skipped the release: {keyless.steps()}")
    passed = Recorder({"HAI_1": CHALLENGER}, production="1")
    require(passed.run() == CLEAN, "a later promotion with a passed canary failed")
    expected = [
        ("serve_canary", "HAI_1"),
        ("canary_check", "HAI_1"),
        ("promote", "HAI_1"),
        ("release_online", "HAI_1"),
        ("serve_stable", "HAI_1"),
        ("owner_notice", "HAI_1"),
    ]
    require(passed.steps() == expected, f"a later promotion: {passed.steps()}")


def a_production_model_gets_a_release_launch_and_a_first_champion_none() -> None:
    """With a Production model the chain launches the release phase of the features family after the promotion and before the rollout, whatever the
    features run holds: the phase reads its own hold and decides released, already released or not held, so the chain reads no hold key. It names the
    features run that the research record gives for the model, never the run derived from the base run. A first champion launches no release."""
    derived = training_contract.model_features_run_id(BASE, "m2")
    require(derived != FEATURES_RUNS["m2"], "the fixture's real features run equals the derived run")
    real = Recorder({"HAI_1": CHALLENGER})
    real.objects[f"lakehouse/layer_runs/features/{derived}/online_hold.json"] = b"{}"
    require(real.run() == CLEAN and ("release_online", "HAI_1") in real.steps(), f"the release was not launched: {real.steps()}")
    release = [call for call in real.calls if call[0] == "release_online"]
    require(len(release) == 1 and release[0][3]["features_run"] == FEATURES_RUNS["m2"], f"the release named another run: {release}")
    require(not [key for key in real.reads if "online_hold" in key], f"the chain read a hold key: {real.reads}")
    steps = real.steps()
    require(steps.index(("promote", "HAI_1")) < steps.index(("release_online", "HAI_1")) < steps.index(("serve_stable", "HAI_1")), f"release order: {steps}")
    first = Recorder({"HAI_1": CHALLENGER}, production=None, failing=(("release_online", "HAI_1"),))
    require(first.run() == CLEAN, "a first champion was stopped by a release it never launches")
    require(first.steps() == [("promote", "HAI_1"), ("serve_stable", "HAI_1"), ("owner_notice", "HAI_1")], f"steps: {first.steps()}")
    require(not [key for key in first.reads if "online_hold" in key], f"a first champion read a hold: {first.reads}")
    require(release[0][2] == training_contract.chain_run_id(RESEARCH, "HAI_1", "release"), f"the release has another run: {release}")


def research_records_without_a_real_features_run_are_refused() -> None:
    for name, record in (
        ("no_map", research_record("HAI_1", CHALLENGER, drop=("features_runs",))),
        ("bad_run", research_record("HAI_1", CHALLENGER).replace(FEATURES_RUNS["m2"].encode(), b"not-a-run")),
        ("bad_production", research_record("HAI_1", CHALLENGER, production=4)),
    ):
        recorder = Recorder({"HAI_1": CHALLENGER})
        recorder.objects[training_contract.record_key("research", RESEARCH, "HAI_1")] = record
        failures = recorder.run(("HAI_1",))
        require(reported(failures, ["research record"], ["research record"]) and not recorder.calls, f"{name}: failures {failures}, calls {recorder.calls}")
        require(failures[0] == failures[1], f"{name}: the two passes report other texts: {failures}")


OTHER_BASE = "features_b45e0002"
TRAIN_FORM = {"features_run": "latest", "population": "primary", "hai_types": list(RESEARCH_PARAMS["hai_types"]), "trigger": "manual", "mlflow": "aws"}


def recorded_as(rig: Rig, model: str, input_run: str | None, base: str = BASE) -> str:
    """Make the passed features run of ``model``'s set on ``base`` a publication that records another base run: its launch claim is rewritten to bind the
    input run ``input_run`` (no input run when None), as a launch claimed before the preflight refused a model set run named for another base. Return the
    features run."""
    run = published(rig, model, base)
    key = rig.preflight.store.run_key(run, f"features_{model}", "claim")
    claim = json.loads(rig.records.objects[key])
    if input_run is None:
        del claim["bound"]["input_run"]
    else:
        claim["bound"]["input_run"] = input_run
    rig.records.objects[key] = json.dumps(claim).encode()
    return run


def trained(rig: Rig, model: str, base: str = BASE, publish: bool = True, reserve: bool = True, **form: Any) -> None:
    """The training run of ``model`` on ``base`` as the features, drift and training DAGs chain it, passed, on the features run of the model's set on ``base``,
    with the training form (``TRAIN_FORM``) and the ``form`` values that differ. Airflow holds its training_dag run with those settings. That features run is
    published first (``published``) unless ``publish`` is false or the form names another features run. A run of the drift training group is reserved for
    those settings first (``airflow_mode_cases.reserve_training``), as the drift decision of its base reserves it, unless ``reserve`` is false."""
    run = training_contract.trained_run_id(base, model)
    rig.stage_runs(run)
    settings = {**TRAIN_FORM, "features_run": training_contract.model_features_run_id(base, model), "model": model, **form}
    if publish and settings["features_run"] == training_contract.model_features_run_id(base, model):
        published(rig, model, base)
    rig.airflow_runs[("training_dag", run)] = {"run_id": run, "mode": "real", **settings, "base_run": base}
    training = training_contract.parameters_for("training_dag", settings, training_contract.LAUNCH_LANES)
    if reserve and model in training_contract.RESEARCH_MODELS:
        reserve_training(rig, run, training, training_contract.model_drift_run_id(training_contract.model_features_run_id(base, model)))
    spec = rig.preflight.prepare(SubmissionRequest("guard", run, "real", 1, "training_dag", "guard", "manual__test", None, training=training))
    launch_spec(rig, spec, "guard")


def dag_params(**changes: Any) -> dict[str, Any]:
    return {"run_id": RESEARCH, "mode": "real", **RESEARCH_PARAMS, **changes}


def staged_for_the_dag(rig: Rig, canary: str | None = "promote", production: str | None = "1", research: str = RESEARCH) -> None:
    stage_records(rig.stage.objects, {"HAI_1": CHALLENGER, "HAI_2": None}, canary, production, research)


def research_dag_form_and_graph() -> None:
    """The form needs the research run and the base run, the DAG is ready, research, chain, close and gate in that order, and the
    launching tasks take the pool."""
    rig = Rig()
    with world(rig, "research_dag", dag_params()) as current:
        with mock.patch.dict("os.environ", {"HAI_LAUNCH_POOL": "host_jobs"}, clear=True):
            current.run_dag("research_dag.py")
        graph = {
            node.task_id: ({before.task_id for before in node.upstream}, node.settings.get("trigger_rule"), node.settings.get("pool")) for node in current.built
        }
    expected = {
        "ready": (set(), None, None),
        "research": ({"ready"}, None, "host_jobs"),
        "chain": ({"research"}, None, "host_jobs"),
        "close": ({"chain"}, "all_done", "host_jobs"),
        "gate": ({"close"}, "all_done", None),
    }
    require(graph == expected, f"the research DAG is {graph}")
    for name, value in (("run_id", None), ("base_run", None), ("base_run", "latest"), ("run_id", "x")):
        params = {key: item for key, item in dag_params().items() if key != name}
        if value is not None:
            params[name] = value
        with world(Rig(), "research_dag", params) as current:
            refuses(FormRefused, partial(current.run_dag, "research_dag.py"))


def research_dag_tasks_hold_the_pool_slots_of_the_jobs_they_launch() -> None:
    """With the deployment's slot settings each launching task of the research DAG holds the slots of the largest job it can launch, so the pool never admits a
    job beside it that leaves that job no room. The chain launches the canary, the promotion, the release phase of the features job, the rollout and the
    notice, and the close task what is left of them; the release needs the whole job room. The other tasks launch nothing and hold no slot. A deployment with no
    slot setting names no slots."""
    chain = ("serve_deploy", "canary_check", "promote", "release_online", "owner_notice")
    steps = {"research": ("research",), "chain": chain, "close": chain}
    for cap in JOB_CAPS_MIB:
        environment = {**POOL_ENVIRONMENT, "HAI_LAUNCH_HOST_JOB_CAP_MIB": str(cap)}
        with world(Rig(), "research_dag", dag_params()) as current, mock.patch.dict("os.environ", environment, clear=True):
            current.run_dag("research_dag.py")
            held = {node.task_id: node.settings.get("pool_slots") for node in current.built}
            families = {task: {airflow_steps.job_of(step, "research_dag") for step in names} for task, names in steps.items()}
            needed = {task: max(current.runtime.pool_slots_of(family) for family in found) for task, found in families.items()}
        launched = {"serve", "promote", "features"}
        require(families == {"research": {"promote"}, "chain": launched, "close": launched}, f"the tasks launch the families {families}")
        require(needed == {"research": 16, "chain": 48, "close": 48} or cap != 21616, f"the jobs need the slots {needed}")
        require(held == {"ready": None, **needed, "gate": None}, f"at a job cap of {cap} MiB the tasks hold {held} slots and launch jobs of {needed}")
    with world(Rig(), "research_dag", dag_params()) as current, mock.patch.dict("os.environ", {"HAI_LAUNCH_POOL": "host_jobs"}, clear=True):
        current.run_dag("research_dag.py")
        require(not any("pool_slots" in node.settings for node in current.built), "a deployment with no slot setting names slots")


def the_close_task_repeats_only_while_a_chain_has_not_ended() -> None:
    """The task ``close`` repeats for at least the longest life of a canary. A chain that has not ended raises an ordinary error, so Airflow runs the task
    again, and the error names the type. A failure with every chain ended fails the task for good. No other task of the DAG repeats."""
    with world(Rig(), "research_dag", dag_params()) as current:
        current.build_dag("research_dag.py")
        nodes = {node.task_id: node for node in current.built}
        hours = json.loads((ROOT / "config/orchestration/ecs_broker_jobs.json").read_text())["jobs"]["serve"]["canary_ttl_hours"]
        close: Any = nodes["close"]
        repeats, delay = close.settings["retries"], close.settings.get("retry_delay", timedelta(0))
        require((repeats, delay) == (6, timedelta(minutes=20)), f"the task close repeats {repeats} times, {delay} apart")
        require(repeats * delay >= timedelta(hours=hours), f"the repeats of the task close end after {repeats * delay}, before a canary of {hours} hours")
        others = {name: node.settings["retries"] for name, node in nodes.items() if name != "close" and node.settings["retries"]}
        require(not others, f"other tasks repeat: {others}")
        for found, error, text in (
            ((["HAI_2 owner notice: no"], ["HAI_1"]), RuntimeError, "the promotion of HAI_1 has not ended: HAI_2 owner notice: no"),
            (([], ["HAI_1", "HAI_3"]), RuntimeError, "the promotion of HAI_1, HAI_3 has not ended"),
            ((["HAI_1 owner notice: no"], []), FailedForGood, "the promotion chain did not close: HAI_1 owner notice: no"),
        ):
            current.states["research"] = "success"
            current.enter("close")
            with mock.patch.object(promotion_chain, "finish", lambda *_, found=found: found):
                raised = refuses(Exception, close.function)
            require(type(raised) is error and str(raised) == text, f"{found}: {type(raised).__name__}: {raised}")


def the_close_task_ends_the_chain_on_a_later_attempt() -> None:
    """The binding of the promotion is refused until the second attempt of the task ``close``: that attempt promotes, rolls out and sends the last notice, and
    the DAG run fails because its task ``chain`` failed. A binding that is refused for ever fails the last attempt by the name of the type, and the owner has
    the open notice alone."""
    refused_run = training_contract.chain_run_id(RESEARCH, "HAI_1", "promote")
    begun = [("", "research"), ("HAI_1", "serve_canary"), ("HAI_1", "canary"), ("HAI_1", "notify")]
    rest = [("HAI_1", "promote"), ("m2", "release"), ("HAI_1", "serve_stable"), ("HAI_1", "notify")]
    for refusals, attempts, ended, tasks in ((2, 2, "success", begun + rest), (99, 7, "failed", begun)):
        rig = Rig()
        for model in training_contract.RESEARCH_MODELS:
            trained(rig, model)
        staged_for_the_dag(rig)
        before = rig.tasks_started()
        original, left = rig.stage.put_object, [None] * refusals

        def put(original: Callable[..., Any] = original, left: list[None] = left, key: str = rig.preflight.code_runs.key(refused_run), **arguments: Any) -> Any:
            if arguments["Key"] == key and left:
                left.pop()
                raise ClientError({"Error": {"Code": "AccessDenied"}}, "PutObject")
            return original(**arguments)

        with world(rig, "research_dag", dag_params()) as current, mock.patch.object(rig.stage, "put_object", side_effect=put):
            states = current.run_dag("research_dag.py")
            said, tried = str(current.results["close"]), current.attempts["close"]
        expected = {"ready": "success", "research": "success", "chain": "failed", "close": ended, "gate": "failed"}
        require(states == expected and tried == attempts, f"{refusals} refusals: {states}, close ran {tried} times and said {said}")
        found = launched_tasks(rig, before)
        require(found == tasks, f"{refusals} refusals: tasks {found}")
        require(ended == "success" or "the promotion of HAI_1 has not ended" in said, f"the last attempt does not name the type: {said}")


def open_notice_left_running(rig: Rig, current: World) -> tuple[promotion_chain.Steps, str]:
    """A promoted type whose rollout was refused, so the task ``close`` sent the open notice and was killed while that task runs. The rollout then passed.
    Return what the chain calls and the ARN of the task of the open notice, which nobody follows and which runs until the case ends it."""
    stage_records(rig.stage.objects, {"HAI_1": CHALLENGER})
    current.enter("close")
    steps = airflow_steps.chain_steps(request_for("research", RESEARCH, RESEARCH_PARAMS), current.context)
    original, rollout = rig.stage.put_object, rig.preflight.code_runs.key(training_contract.chain_run_id(RESEARCH, "HAI_1", "stable_deploy"))

    def put(**arguments: Any) -> Any:
        if arguments["Key"] == rollout:
            raise ClientError({"Error": {"Code": "SlowDown"}}, "PutObject")
        return original(**arguments)

    with mock.patch.object(rig.stage, "put_object", side_effect=put):
        failures = promotion_chain.advance(RESEARCH, ("HAI_1",), steps)
    require(len(failures) == 1 and "rollout" in failures[0], f"the rollout alone was not refused: {failures}")
    rig.ecs.hold = True

    def killed(_: float) -> None:
        raise Killed

    rig.time.on_sleep = killed
    refuses(Killed, partial(promotion_chain.close, RESEARCH, ("HAI_1",), steps))
    (arn,) = [arn for arn, task in rig.ecs.tasks.items() if task["lastStatus"] != "STOPPED"]

    def the_other_tasks_end(_: float) -> None:
        for other, task in rig.ecs.tasks.items():
            if other != arn and task["lastStatus"] != "STOPPED":
                rig.ecs.finish(other)

    rig.time.on_sleep = the_other_tasks_end
    require(promotion_chain.advance(RESEARCH, ("HAI_1",), steps) == [], "the rollout did not pass beside the open notice")
    return steps, arn


def the_last_notice_starts_only_after_the_open_one_stopped() -> None:
    """Both notices launch in one family, so the real launcher refuses the last one before its claim while the task of the open one has not stopped. When that
    task has stopped, the launch of the last one records the end of the open one first and then starts its one task. An open notice whose task failed is
    reported by that same attempt, which is the last one."""
    for code, end, failures in ((0, "succeeded", []), (1, "failed", [FAILED_OPEN_NOTICE])):
        the_open_notice_stops_with(code, end, failures)


def the_open_notice_stops_with(code: int, end: str, wanted: list[str]) -> None:
    rig = Rig()
    rig.stage_runs(RESEARCH)
    runs = {step: training_contract.chain_run_id(RESEARCH, "HAI_1", step) for step in ("notice", "notice_final")}
    with world(rig, "research_dag", dag_params()) as current:
        steps, arn = open_notice_left_running(rig, current)
        started = rig.tasks_started()
        failures, unfinished = promotion_chain.finish(RESEARCH, ("HAI_1",), steps)
        require(unfinished == ["HAI_1"] and len(failures) == 1, f"while the open notice runs: {failures} {unfinished}")
        require(all(part in failures[0] for part in ("owner notice", "FamilyBusy", "has not stopped", arn)), f"the refusal names no running task: {failures}")
        claim = rig.launcher.store.run_record(runs["notice_final"], "promote", "claim")
        require(rig.tasks_started() == started and claim is None, f"the last notice started or was claimed beside the open one: {claim}")
        require(rig.end(runs["notice"], "promote") is None, "the open notice has an end while its task runs")
        rig.ecs.finish(arn, {"promote": code})
        found = promotion_chain.finish(RESEARCH, ("HAI_1",), steps)
    require(found == (wanted, []), f"after the open notice stopped: {found}")
    ends = {step: (rig.end(run, "promote") or {}).get("outcome") for step, run in runs.items()}
    require(ends == {"notice": end, "notice_final": "succeeded"}, f"the ends of the notices: {ends}")
    require(launched_tasks(rig, started) == [("HAI_1", "notify")], f"tasks after the open notice: {launched_tasks(rig, started)}")
    said = json.loads(rig.environment(started)["promote"]["TRAINING_PARAMETERS"])["outcome"]
    require(said == "promoted", f"the last notice said {said}")


def research_dag_skips_until_the_three_promotion_models_trained() -> None:
    """The research DAG ends skipped, not failed, until m1, m2 and m4 have training runs on its base run: nothing is launched and no record is written. m6
    passed on the base in each case, so only the promotion models are missing (``research_dag_waits_while_m6_is_missing`` covers m6)."""
    cases = [((), BASE), (("m1",), BASE), (("m1", "m2"), BASE), (("m1", "m4"), BASE), (("m2", "m4"), BASE), (("m1", "m2", "m4"), OTHER_BASE)]
    for models, base in cases:
        rig = Rig()
        for model in (*models, "m6"):
            trained(rig, model, base)
        before, records = rig.tasks_started(), len(rig.records.objects)
        staged_for_the_dag(rig)
        with world(rig, "research_dag", dag_params()) as current:
            states = current.run_dag("research_dag.py")
        require(
            states == {"ready": "skipped", "research": "skipped", "chain": "skipped", "close": "skipped", "gate": "success"}, f"{models} on {base}: {states}"
        )
        require(current.results["gate"] == "skipped", f"{models} on {base}: the gate said {current.results['gate']}")
        require(rig.tasks_started() == before and len(rig.records.objects) == records, f"{models} on {base}: the skipped DAG launched or recorded something")
        require(
            "m4" in str(current.results["ready"]) or "m2" in str(current.results["ready"]) or "m1" in str(current.results["ready"]), "the skip names no model"
        )


def failed_training(rig: Rig, model: str, base: str = BASE) -> None:
    """The training run of ``model`` on ``base`` launched and failed: its train container exited 1, so its launch ended failed."""
    rig.ecs.plan = {"train": 1}
    refuses(JobFailed, partial(trained, rig, model, base))
    rig.ecs.plan = {}
    end = rig.end(training_contract.trained_run_id(base, model), training_contract.training_family(rig.preflight.host["jobs"], model))
    require(end is not None and end["outcome"] == "failed", f"the failed {model} training left {end}")


def research_dag_waits_while_m6_is_missing() -> None:
    """m1, m2 and m4 passed on the base, but m6 has no passed training run on it: none, a failed one or one on another base only. The research DAG ends
    skipped, naming m6, and launches nothing, so research does not run and no promotion step runs either (rule 36: research and promotion wait for m6)."""
    for label, m6 in (("no m6 run", None), ("a failed m6 run", "failed"), ("m6 on another base", OTHER_BASE)):
        rig = Rig()
        for model in training_contract.PROMOTION_MODELS:
            trained(rig, model)
        if m6 == "failed":
            failed_training(rig, "m6")
        elif m6 is not None:
            trained(rig, "m6", m6)
        before, records = rig.tasks_started(), len(rig.records.objects)
        staged_for_the_dag(rig)
        with world(rig, "research_dag", dag_params()) as current:
            states = current.run_dag("research_dag.py")
        require(states == {"ready": "skipped", "research": "skipped", "chain": "skipped", "close": "skipped", "gate": "success"}, f"{label}: {states}")
        require(current.results["gate"] == "skipped", f"{label}: the gate said {current.results['gate']}")
        require("m6" in str(current.results["ready"]), f"{label}: the skip does not name m6: {current.results['ready']}")
        require(rig.tasks_started() == before and len(rig.records.objects) == records, f"{label}: the waiting DAG launched or recorded something")
        require(not launched_tasks(rig, before), f"{label}: research or a promotion step launched: {launched_tasks(rig, before)}")


def research_runs_once_m6_ends_last_and_a_later_run_joins() -> None:
    """m1, m2 and m4 passed first: the research run that m4's training starts waits. m6 then passes: the research run that m6's training starts runs research
    and the promotion chain once. A later research run of the same base (a retried m6 completion or another model's) joins those launches and starts none."""
    rig = Rig()
    for model in training_contract.PROMOTION_MODELS:
        trained(rig, model)
    staged_for_the_dag(rig)
    before = rig.tasks_started()
    with world(rig, "research_dag", dag_params()) as current:
        states = current.run_dag("research_dag.py")
    require(states["ready"] == "skipped" and rig.tasks_started() == before, f"research ran before m6 passed: {states}")
    trained(rig, "m6")
    before = rig.tasks_started()
    with world(rig, "research_dag", dag_params()) as current:
        states = current.run_dag("research_dag.py")
    require(set(states.values()) == {"success"} and current.results["gate"] == "accepted", f"m6 passed last and the DAG did not finish: {states}")
    tasks = launched_tasks(rig, before)
    require(tasks[0] == ("", "research") and ("HAI_1", "promote") in tasks and len(tasks) == 7, f"tasks after m6 passed: {tasks}")
    again = rig.tasks_started()
    with world(rig, "research_dag", dag_params()) as current:
        states = current.run_dag("research_dag.py")
    require(set(states.values()) == {"success"}, f"the joining run did not pass: {states}")
    require(rig.tasks_started() == again, f"a later research run of the base launched again: {launched_tasks(rig, again)}")


def m6_completion_starts_the_research_once() -> None:
    """A passed training run of m6 that names its base run starts the research DAG for that base, under the one research run of the base and an Airflow run
    of its own. A retry of the m6 completion asks for the same Airflow run, which the trigger then skips as already there, so research starts once."""
    m6_run = training_contract.trained_run_id(BASE, "m6")
    types = list(TRAIN_FORM["hai_types"])
    requests = training_contract.research_requests("m6", m6_run, BASE, "primary", types, "aws")
    require(len(requests) == 1, f"a passed m6 training run asks for the research runs {requests}")
    (request,) = requests
    require(
        request
        == {
            "trigger_run_id": training_contract.research_dag_run_id(m6_run),
            "conf": {"run_id": RESEARCH, "mode": "real", **RESEARCH_PARAMS, "hai_types": types},
        },
        str(request),
    )
    retried = training_contract.research_requests("m6", f"{m6_run}_2", BASE, "primary", types, "aws")
    require(retried == [request], f"a retried m6 completion asks for another research run: {retried}")
    m4 = training_contract.research_requests("m4", training_contract.trained_run_id(BASE, "m4"), BASE, "primary", types, "aws")
    require(m4[0]["conf"] == request["conf"] and m4[0]["trigger_run_id"] != request["trigger_run_id"], f"m4 and m6 do not share the research run: {m4}")
    found = []
    for _ in range(2):
        rig = Rig()
        training = {**TRAIN_FORM, "model": "m6", "mlflow": "aws", "base_run": BASE, "run_id": m6_run, "mode": "real"}
        with world(rig, "training_dag", training) as current, mock.patch.object(current.runtime, "run_step", lambda name: "ok"):
            states = current.run_dag("training_dag.py")
        require(states["trigger_research"] == "success", f"m6 did not start the research: {states}")
        found.append(current.results["research_request"])
    require(found == [[request], [request]], f"the m6 training DAG asked for {found}")


def store_reservations(rig: Rig) -> Callable[[str, str, float], dict[str, Any] | None]:
    """The reservation reader of the trigger command over the rig's launch store, in place of the data bucket the command reads with the project profile."""

    def read(run_id: str, model: str, deadline: float) -> dict[str, Any] | None:
        return promotion_chain.reservation(rig.preflight.store, run_id, training_contract.training_family(rig.preflight.host["jobs"], model))

    return read


def decision_reserved_m6(rig: Rig, types: list[str]) -> str:
    """Reserve m6's training run on the base for ``types`` as the drift decision of the base reserves the four (the drift run of m4 decided). Return it."""
    deciding = training_contract.model_drift_run_id(training_contract.model_features_run_id(BASE, "m4"))
    settings = {**TRAIN_FORM, "features_run": training_contract.model_features_run_id(BASE, "m6"), "model": "m6", "hai_types": types}
    reserve_training(rig, training_contract.trained_run_id(BASE, "m6"), settings, deciding)
    return deciding


def manual_m6_request(rig: Rig, types: list[str]) -> dict[str, Any]:
    """Train m6 on the base by hand with the documented trigger command (``--base-run``, ``--model m6``, ``--hai-types``), pass it, run its training DAG and
    return the one research request its completion makes. Airflow holds the m6 run with the settings the command sent."""
    argv = ["--dag", "training_dag", "--mode", "real", "--base-run", BASE, "--model", "m6", "--hai-types", *types, "--wait-seconds", "2"]
    with (
        mock.patch.object(trigger_dag, "reservation_of", store_reservations(rig)),
        mock.patch.object(trigger_dag, "read_token_secret", return_value="stand_in"),
        mock.patch.object(trigger_dag, "AirflowApi"),
        mock.patch.object(trigger_dag, "trigger", return_value={"state": "success"}) as sent,
        mock.patch.object(trigger_dag.sys, "stdout", io.StringIO()),
    ):
        require(trigger_dag.main(argv) == 0, "the trigger command refused the hand-started m6 training")
    settings = dict(sent.call_args.args[1])
    run = training_contract.trained_run_id(BASE, "m6")
    require(settings["run_id"] == run, f"the hand-started m6 training is not the training run of the base: {settings}")
    trained(rig, "m6", hai_types=types, features_run=settings["features_run"])
    rig.airflow_runs[("training_dag", run)] = dict(settings)
    with world(rig, "training_dag", dict(settings)) as current, mock.patch.object(current.runtime, "run_step", lambda name: "ok"):
        states = current.run_dag("training_dag.py")
    require(states["trigger_research"] == "success", f"the m6 training DAG did not ask for research: {states}")
    (request,) = current.results["research_request"]
    require(request["conf"]["hai_types"] == sorted(types), f"the m6 completion asked for research of {request['conf']['hai_types']}")
    return dict(request)


def a_manual_m6_of_other_types_trains_nothing_and_research_waits() -> None:
    """m1, m2 and m4 passed on the base for HAI_1 and HAI_2, and the drift decision of the base reserved m6's training run for the same two types. m6 then
    started by hand on the base for other types (HAI_1 only, or HAI_1 and HAI_3: as many types, not the same ones) is refused by the trigger command before
    any call, naming the run, the reserving drift run and the setting name, never the types. The same start, had it reached Airflow, is refused at its launch,
    so m6 trains nothing: research on the base waits for m6 and launches neither research nor any promotion step."""
    run = training_contract.trained_run_id(BASE, "m6")
    for types in (["HAI_1"], ["HAI_1", "HAI_3"]):
        rig = Rig()
        for model in training_contract.PROMOTION_MODELS:
            trained(rig, model)
        staged_for_the_dag(rig)
        deciding = decision_reserved_m6(rig, list(RESEARCH_PARAMS["hai_types"]))
        argv = ["--dag", "training_dag", "--mode", "real", "--base-run", BASE, "--model", "m6", "--hai-types", *types, "--wait-seconds", "2"]
        error = io.StringIO()
        with (
            mock.patch.object(trigger_dag, "reservation_of", store_reservations(rig)),
            mock.patch.object(trigger_dag, "read_token_secret", return_value="stand_in") as secret,
            mock.patch.object(trigger_dag, "trigger", return_value={"state": "success"}) as sent,
            mock.patch.object(trigger_dag.sys, "stderr", error),
        ):
            code = trigger_dag.main(argv)
        said = error.getvalue()
        require(code == 1 and not sent.called and not secret.called, f"{types}: the trigger command sent the m6 start: {code} {said}")
        require(all(part in said for part in (run, deciding, "hai_types")) and "HAI_" not in said.replace(run, ""), f"{types}: the refusal: {said}")
        published(rig, "m6", BASE)
        before = rig.tasks_started()
        refused = str(refuses(LaunchRefused, partial(trained, rig, "m6", reserve=False, hai_types=types)))
        require(run in refused and deciding in refused and "hai_types" in refused, f"{types}: the launch was refused for another reason: {refused}")
        with world(rig, "research_dag", dag_params()) as current:
            states = current.run_dag("research_dag.py")
        require(states["ready"] == "skipped" and "m6" in str(current.results["ready"]), f"{types}: research after the refused m6: {states} {current.results}")
        require(not launched_tasks(rig, before), f"{types}: a task launched: {launched_tasks(rig, before)}")


def a_replaced_airflow_record_does_not_change_what_trained() -> None:
    """m1, m2 and m4 passed on the base for HAI_1 and HAI_2, and m6 passed for HAI_1 only. Airflow then loses the m6 training run, and a replacement of the same
    run ID for both types is refused at its launch (its reservation binds HAI_1), so it trains nothing and Airflow holds it failed. Readiness reads what trained
    from the launch store, not from Airflow, so a research run for both types is refused by name, naming m6 and the HAI types setting, both while Airflow holds
    no m6 run and while it holds the failed replacement, and launches neither research nor any promotion step."""
    rig = Rig()
    full = list(RESEARCH_PARAMS["hai_types"])
    for model in training_contract.PROMOTION_MODELS:
        trained(rig, model)
    trained(rig, "m6", hai_types=full[:1])
    stage_records(rig.stage.objects, {"HAI_1": None, "HAI_2": CHALLENGER})
    m6 = training_contract.model_label("m6")
    key = ("training_dag", training_contract.trained_run_id(BASE, "m6"))
    del rig.airflow_runs[key]
    other = f"{m6}: the launch of training run {key[1]} records other settings (hai_types)"
    refused_scope(rig, "Airflow holds no m6 run", dag_params(), [other], [training_contract.model_label("m1")])
    before = rig.tasks_started()
    refused = refuses(LaunchRefused, partial(trained, rig, "m6", hai_types=full))
    require("reserved by drift run" in str(refused) and "hai_types" in str(refused), f"the replacement m6 training was refused for another reason: {refused}")
    require(rig.tasks_started() == before, "the replacement m6 training launched a task")
    with world(rig, "research_dag", dag_params()) as current:
        held = current.dag_run

        def failed_replacement(dag: str, run: str) -> dict[str, Any] | None:
            found = held(dag, run)
            return {**found, "state": "failed"} if found is not None and (dag, run) == key else found

        with mock.patch.object(current.runtime, "dag_run", failed_replacement):
            states = current.run_dag("research_dag.py")
    require(states["ready"] == "failed" and states["gate"] == "failed", f"research after the failed replacement: {states}")
    reason = str(current.results["ready"])
    require("research_scope_differs" in reason and other in reason, f"the refusal after the failed replacement: {reason}")
    require(not launched_tasks(rig, before), f"research or a promotion step launched: {launched_tasks(rig, before)}")


def reordered_types_join_one_research_job() -> None:
    """m1, m2 and m4 passed on the base for HAI_1 and HAI_2, and m6 trains by hand for HAI_2 and HAI_1. The m6 completion and m1's request name the same
    types in another order, so both form one research request: the first runs research and the promotion chain once, and the second passes readiness and
    joins those launches with no request-hash conflict and no new task."""
    rig = Rig()
    for model in training_contract.PROMOTION_MODELS:
        trained(rig, model)
    staged_for_the_dag(rig)
    canonical = list(RESEARCH_PARAMS["hai_types"])
    decision_reserved_m6(rig, canonical)
    manual = manual_m6_request(rig, canonical[::-1])
    (automatic,) = training_contract.research_requests("m1", training_contract.trained_run_id(BASE, "m1"), BASE, "primary", canonical, "aws")
    require(manual["conf"] == automatic["conf"], f"the m6 and m1 requests differ: {manual['conf']} and {automatic['conf']}")
    before = rig.tasks_started()
    with world(rig, "research_dag", dict(manual["conf"])) as current:
        states = current.run_dag("research_dag.py")
    require(set(states.values()) == {"success"}, f"the m6 completion did not run research: {states} {current.results}")
    require(len(launched_tasks(rig, before)) == 7, f"tasks of the m6 completion: {launched_tasks(rig, before)}")
    again = rig.tasks_started()
    for types in (canonical, canonical[::-1]):
        with world(rig, "research_dag", dag_params(hai_types=types)) as current:
            states = current.run_dag("research_dag.py")
        require(set(states.values()) == {"success"}, f"the request for {types} did not join: {states} {current.results}")
    require(rig.tasks_started() == again, f"a reordered request launched again: {launched_tasks(rig, again)}")
    specs = [rig.preflight.prepare(request_for("research", RESEARCH, {**RESEARCH_PARAMS, "hai_types": types})) for types in (canonical, canonical[::-1])]
    scope = {"population": "primary", "hai_types": canonical, "mlflow": "aws", "base_run": BASE, "features_run": None}
    found = [(spec.bound["request_hash"], spec.scope) for spec in specs]
    require(found[0] == found[1] and found[0][1] == scope, f"a direct request in another order binds {found}")


def a_launch_claim_without_a_recorded_scope_refuses_research() -> None:
    """The four models passed on the base, but the launch claim of m4's training run records no scope, as a claim written before claims recorded one. What m4
    trained is unknown, so readiness refuses research by name, naming m4 and no other model, and launches nothing. A claim whose scope is not a scope
    record is refused the same way."""
    m4 = training_contract.model_label("m4")
    written_before = {"population": "primary", "hai_types": list(RESEARCH_PARAMS["hai_types"]), "mlflow": "aws"}
    for label, damage in (
        ("no scope", None),
        ("a scope that is not a record", ["HAI_1", "HAI_2"]),
        ("a scope written before claims named the base run and the features run", written_before),
    ):
        rig = Rig()
        for model in training_contract.RESEARCH_MODELS:
            trained(rig, model)
        staged_for_the_dag(rig)
        run, family = training_contract.trained_run_id(BASE, "m4"), training_contract.training_family(rig.preflight.host["jobs"], "m4")
        (where,) = [key for key in rig.records.objects if key.endswith(f"/{run}/{family}/claim.json")]
        claim = {name: value for name, value in json.loads(rig.records.objects[where]).items() if name != "scope"}
        rig.records.objects[where] = json.dumps(claim if damage is None else {**claim, "scope": damage}).encode()
        unnamed = [training_contract.model_label(model) for model in ("m1", "m2", "m6")]
        refused_scope(rig, f"an m4 claim with {label}", dag_params(), [f"{m4}: the launch of training run {run} records no scope"], unnamed)


def refused_scope(rig: Rig, label: str, params: Mapping[str, Any], named: list[str], unnamed: list[str]) -> str:
    """The research DAG of ``params`` fails at its readiness check with ``research_scope_differs``, naming the ``named`` texts and none of the ``unnamed``
    models after the request's own scope, and launches and records nothing. Return the refusal."""
    before, records = rig.tasks_started(), len(rig.records.objects)
    with world(rig, "research_dag", dict(params)) as current:
        states = current.run_dag("research_dag.py")
    require(
        states == {"ready": "failed", "research": "upstream_failed", "chain": "upstream_failed", "close": "skipped", "gate": "failed"}, f"{label}: {states}"
    )
    reason = str(current.results["ready"])
    require("research_scope_differs" in reason, f"{label}: the refusal is not named: {reason}")
    differing = reason.split("the scope of this request: ", 1)[-1]
    require(all(text in differing for text in named) and not any(name in differing for name in unnamed), f"{label}: the refusal names {reason}")
    require(rig.tasks_started() == before and len(rig.records.objects) == records, f"{label}: the refused run launched or recorded something")
    require(not launched_tasks(rig, before), f"{label}: research or a promotion step launched: {launched_tasks(rig, before)}")
    return reason


def a_group_training_launches_only_its_reserved_settings() -> None:
    """The launch preflight refuses a training run of the drift training group on a base that holds no reservation, and one whose settings differ from its
    reservation, before anything is launched or claimed. The refusal names the run, the model, the reserving drift run and the names of the settings that
    differ, never their values. The reserved settings launch, the types in another order too, and a model outside the group needs no reservation."""
    rig = Rig()
    run = training_contract.trained_run_id(BASE, "m6")
    family = training_contract.training_family(rig.preflight.host["jobs"], "m6")
    published(rig, "m6", BASE)
    before = rig.tasks_started()
    refused = str(refuses(LaunchRefused, partial(trained, rig, "m6", reserve=False, hai_types=[TYPE])))
    require(run in refused and "no reservation" in refused and "m6 (Fixed effects)" in refused, f"a group run with no reservation was refused so: {refused}")
    require(rig.preflight.store.run_record(run, family, "claim") is None and rig.tasks_started() == before, "a group run with no reservation launched")
    deciding = training_contract.model_drift_run_id(training_contract.model_features_run_id(BASE, "m4"))
    union = ["HAI_1", "HAI_2"]
    settings = {**TRAIN_FORM, "features_run": training_contract.model_features_run_id(BASE, "m6"), "model": "m6", "hai_types": union}
    reserve_training(rig, run, settings, deciding)
    for label, form in (("other types", {"hai_types": [TYPE]}), ("another population", {"hai_types": union, "population": "sensitivity"})):
        refused = str(refuses(LaunchRefused, partial(trained, rig, "m6", reserve=False, **form)))
        named = "hai_types" if label == "other types" else "population"
        require(all(part in refused for part in (run, deciding, named)), f"{label}: the refusal names too little: {refused}")
        require(TYPE not in refused and "sensitivity" not in refused and "primary" not in refused, f"{label}: the refusal names a value: {refused}")
        require(rig.preflight.store.run_record(run, family, "claim") is None and rig.tasks_started() == before, f"{label}: the run launched")
    trained(rig, "m6", reserve=False, hai_types=union[::-1])
    claim = rig.preflight.store.run_record(run, family, "claim")
    require(claim is not None and claim["scope"]["hai_types"] == union, f"the reserved settings did not launch: {claim}")
    trained(rig, "m3", reserve=False, hai_types=[TYPE])
    m3 = training_contract.trained_run_id(BASE, "m3")
    require(rig.preflight.store.run_record(m3, training_contract.training_family(rig.preflight.host["jobs"], "m3"), "claim") is not None, "m3 did not launch")


def stored_types_in_another_order_bind_the_same_scope() -> None:
    """The HAI types of a stored reservation or launch claim in another order than a request names them are the same settings on both sides: a reservation
    stored with its types reversed launches the request, launch claims stored with their types reversed ready research for the request in either order,
    and other types still differ by the name of that setting only. Each comparison of a stored scope with a wanted one takes the types sorted."""
    rig = Rig()
    union = list(RESEARCH_PARAMS["hai_types"])
    run, family = training_contract.trained_run_id(BASE, "m6"), training_contract.training_family(rig.preflight.host["jobs"], "m6")
    published(rig, "m6", BASE)
    settings = {**TRAIN_FORM, "features_run": training_contract.model_features_run_id(BASE, "m6"), "model": "m6", "hai_types": union}
    scope = {**training_contract.reservation_scope(settings, BASE), "hai_types": union[::-1]}
    deciding = training_contract.model_drift_run_id(training_contract.model_features_run_id(BASE, "m4"))
    rig.preflight.store.put_once(promotion_chain.reservation_record(run, family, scope, deciding, "2026-12-10T00:00:00+00:00"))
    trained(rig, "m6", reserve=False, hai_types=union)
    require(rig.preflight.store.run_record(run, family, "claim") is not None, "a reservation stored with its types reversed refused its own settings")
    for model in training_contract.PROMOTION_MODELS:
        trained(rig, model)
    for model in training_contract.RESEARCH_MODELS:
        key = rig.preflight.store.run_key(
            training_contract.trained_run_id(BASE, model), training_contract.training_family(rig.preflight.host["jobs"], model), "claim"
        )
        claim = json.loads(rig.records.objects[key])
        claim["scope"]["hai_types"] = union[::-1]
        rig.records.objects[key] = json.dumps(claim).encode()
    claims = promotion_chain.trained_claims(rig.preflight.store, BASE, partial(training_contract.training_family, rig.preflight.host["jobs"]))
    with world(rig, "research_dag", dag_params()) as current:
        runtime = current.runtime
    for types in (union, union[::-1]):
        problem = runtime.research_scope_problem({**RESEARCH_PARAMS, "hai_types": types}, claims)
        require(problem is None, f"claims stored with reversed types refuse the request for {types}: {problem}")
    require(runtime.trained_scope_of(BASE, claims) is not None, "claims stored with reversed types do not agree with each other")
    other = runtime.research_scope_problem({**RESEARCH_PARAMS, "hai_types": [TYPE]}, claims)
    require(other is not None and "(hai_types)" in other and "HAI_2" not in other, f"other types were judged so: {other}")
    wanted = training_contract.trained_scope(RESEARCH_PARAMS, "m6") or {}
    for found_types, wanted_types in ((union, union[::-1]), (union[::-1], union), (union[::-1], union[::-1])):
        found, asked = {**wanted, "hai_types": found_types}, {**wanted, "hai_types": wanted_types}
        differs = training_contract.setting_differences(found, asked, training_contract.SCOPE_KEYS)
        problem = runtime.claim_scope_problem("m6", run, {"scope": found}, asked)
        require(differs == [] and problem is None, f"{found_types} against {wanted_types}: {differs} {problem}")


def a_decision_stops_reserving_at_a_conflict_written_in_the_meantime() -> None:
    """Another decision writes a reservation with other settings under m2's training run between this decision's read and its write. The decision returns
    that one conflict, naming the run and the setting, and writes no reservation after it: m1's, written before, stays, and m4 and m6 hold none."""
    rig = Rig()
    runs = {model: training_contract.trained_run_id(BASE, model) for model in training_contract.RESEARCH_MODELS}
    features = {model: training_contract.model_features_run_id(BASE, model) for model in runs}
    scopes = {model: training_contract.reservation_scope({**TRAIN_FORM, "features_run": features[model], "model": model}, BASE) for model in runs}
    families = {model: training_contract.training_family(rig.preflight.host["jobs"], model) for model in runs}
    deciding, other = training_contract.model_drift_run_id(features["m1"]), training_contract.model_drift_run_id(features["m4"])
    store, put_once = rig.preflight.store, rig.preflight.store.put_once

    def raced(record: dict[str, Any]) -> Any:
        if record["run_id"] == runs["m2"]:
            put_once(promotion_chain.reservation_record(runs["m2"], families["m2"], {**scopes["m2"], "hai_types": [TYPE]}, other, "2026-12-10T00:00:00+00:00"))
        return put_once(record)

    with world(rig, "drift_monitoring_dag", {}), mock.patch.object(store, "put_once", raced):
        problems = airflow_steps.reserve_training_runs(runs, scopes, deciding)
    require(len(problems) == 1 and runs["m2"] in problems[0] and "hai_types" in problems[0], f"the conflict was reported so: {problems}")
    held = {model: promotion_chain.reservation(store, run, families[model]) for model, run in runs.items()}
    require(held["m1"] is not None and held["m1"]["drift_run"] == deciding, f"m1 was not reserved before the conflict: {held['m1']}")
    require(held["m4"] is None and held["m6"] is None, f"the decision reserved runs after the conflict: {held}")


def a_manual_m6_on_another_bases_features_is_refused() -> None:
    """m6 trained by hand under the training run ID of the base (``--run-id``) on the features run of another base (``--features-run``), with no base run named.
    The trigger command refuses it before any call. The launch preflight refuses the same request before anything is launched or recorded, whether the
    training DAG sends it or it comes as a direct request. Research on the base then still waits for m6 and launches nothing."""
    run, other = training_contract.trained_run_id(BASE, "m6"), training_contract.model_features_run_id(OTHER_BASE, "m6")
    named = f"is not the training run of the features run {other}"
    argv = ["--dag", "training_dag", "--mode", "real", "--run-id", run, "--model", "m6", "--features-run", other, "--hai-types", TYPE, "--wait-seconds", "2"]
    error = io.StringIO()
    with (
        mock.patch.object(trigger_dag, "read_token_secret", return_value="stand_in"),
        mock.patch.object(trigger_dag, "AirflowApi"),
        mock.patch.object(trigger_dag, "trigger", return_value={"state": "success"}) as sent,
        mock.patch.object(trigger_dag.sys, "stdout", io.StringIO()),
        mock.patch.object(trigger_dag.sys, "stderr", error),
    ):
        code = trigger_dag.main(argv)
    require(code != 0 and not sent.called and named in error.getvalue(), f"the trigger command sent the cross-base m6 training: {code} {error.getvalue()}")
    rig = Rig()
    for model in training_contract.PROMOTION_MODELS:
        trained(rig, model)
    staged_for_the_dag(rig)
    before, records = rig.tasks_started(), len(rig.records.objects)
    refused = refuses(LaunchRefused, partial(trained, rig, "m6", reserve=False, features_run=other, hai_types=[TYPE]))
    require(named in str(refused), f"the direct cross-base m6 request was refused for another reason: {refused}")
    conf = {"run_id": run, "mode": "real", **TRAIN_FORM, "model": "m6", "features_run": other, "hai_types": [TYPE], "base_run": ""}
    with world(rig, "training_dag", conf) as current:
        states = current.run_dag("training_dag.py")
    launch = str(current.results["choose_slot"])
    require(states[launch] == "failed" and named in str(current.results[launch]), f"the training DAG of the cross-base m6: {states} {current.results}")
    require(rig.tasks_started() == before and len(rig.records.objects) == records, "the cross-base m6 training launched or recorded something")
    with world(rig, "research_dag", dag_params(hai_types=[TYPE])) as current:
        states = current.run_dag("research_dag.py")
    require(states["ready"] == "skipped" and "m6" in str(current.results["ready"]), f"research after the refused m6: {states} {current.results}")
    require(not launched_tasks(rig, before), f"research or a promotion step launched: {launched_tasks(rig, before)}")


def a_launch_that_did_not_train_the_bases_features_refuses_research() -> None:
    """The four models passed on the base, but m6's launch did not train the features run of its set on the base: it trained ``latest`` (a hand start under the
    base's training run ID), or its claim names the features run of another base. Readiness refuses research by name, naming m6, its run and the names of the
    settings its claim records otherwise (never their values) and no other model, and launches nothing."""
    m6 = training_contract.model_label("m6")
    other = training_contract.model_features_run_id(OTHER_BASE, "m6")
    unnamed = [training_contract.model_label(model) for model in training_contract.PROMOTION_MODELS]
    run = training_contract.trained_run_id(BASE, "m6")
    for label, named in (("latest", "base_run, features_run"), ("another base", "base_run, features_run")):
        rig = Rig()
        for model in training_contract.PROMOTION_MODELS:
            trained(rig, model)
        if label == "latest":
            trained(rig, "m6", features_run="latest")
        else:
            trained(rig, "m6")
            run, family = training_contract.trained_run_id(BASE, "m6"), training_contract.training_family(rig.preflight.host["jobs"], "m6")
            (where,) = [key for key in rig.records.objects if key.endswith(f"/{run}/{family}/claim.json")]
            claim = json.loads(rig.records.objects[where])
            claim["scope"] = {**claim["scope"], "base_run": OTHER_BASE, "features_run": other}
            rig.records.objects[where] = json.dumps(claim).encode()
        staged_for_the_dag(rig)
        refused_scope(rig, f"an m6 launch on {label}", dag_params(), [f"{m6}: the launch of training run {run} records other settings ({named})"], unnamed)


PUBLICATION_RECORDS = {"another base": (OTHER_BASE, f"was built from base run {OTHER_BASE}"), "no base": (None, "records no base run")}


def a_publication_that_records_another_base_trains_nothing() -> None:
    """m1, m2 and m4 passed on the base, and the features run of m6's set on the base is a publication that records another base run, or none, as the base
    run it read: its run ID names the base, its launch claim does not. m6 trained by hand with the documented command (``--base-run``) is refused by name at
    its training launch, through the training DAG and as a direct request, before anything is launched or recorded, and so is m6 whose features run has no
    passed launch at all. Research on the base then still waits for m6 and launches nothing."""
    for label, (input_run, named) in {**PUBLICATION_RECORDS, "no launch": ("", "records no base run")}.items():
        rig = Rig()
        for model in training_contract.PROMOTION_MODELS:
            trained(rig, model)
        staged_for_the_dag(rig)
        features = training_contract.model_features_run_id(BASE, "m6")
        if input_run != "":
            recorded_as(rig, "m6", input_run)
        decision_reserved_m6(rig, list(RESEARCH_PARAMS["hai_types"]))
        argv = ["--dag", "training_dag", "--mode", "real", "--base-run", BASE, "--model", "m6", "--hai-types", *RESEARCH_PARAMS["hai_types"]]
        with (
            mock.patch.object(trigger_dag, "reservation_of", store_reservations(rig)),
            mock.patch.object(trigger_dag, "read_token_secret", return_value="stand_in"),
            mock.patch.object(trigger_dag, "AirflowApi"),
            mock.patch.object(trigger_dag, "trigger", return_value={"state": "success"}) as sent,
            mock.patch.object(trigger_dag.sys, "stdout", io.StringIO()),
        ):
            require(trigger_dag.main([*argv, "--wait-seconds", "2"]) == 0, f"{label}: the trigger command refused the hand-started m6 training")
        conf = dict(sent.call_args.args[1])
        require(conf["features_run"] == features, f"{label}: the hand-started m6 trains {conf['features_run']}")
        before, records = rig.tasks_started(), len(rig.records.objects)
        refused = refuses(LaunchRefused, partial(trained, rig, "m6", publish=False))
        require(features in str(refused) and named in str(refused), f"{label}: the direct m6 request was refused for another reason: {refused}")
        with world(rig, "training_dag", conf) as current:
            states = current.run_dag("training_dag.py")
        launch = str(current.results["choose_slot"])
        require(
            states[launch] == "failed" and named in str(current.results[launch]) and states["trigger_research"] != "success",
            f"{label}: the training DAG of the m6 on that publication: {states} {current.results}",
        )
        require(rig.tasks_started() == before and len(rig.records.objects) == records, f"{label}: the refused m6 training launched or recorded something")
        with world(rig, "research_dag", dag_params()) as current:
            states = current.run_dag("research_dag.py")
        require(states["ready"] == "skipped" and "m6" in str(current.results["ready"]), f"{label}: research after the refused m6: {states} {current.results}")
        require(not launched_tasks(rig, before), f"{label}: research or a promotion step launched: {launched_tasks(rig, before)}")


def research_skips_a_base_whose_publication_records_another_base() -> None:
    """The four models passed on the base, each launch claim recording the base, but the features run of one model's set records another base run, or
    none, as the base run it read (a publication claimed before the preflight refused such a run). Readiness reads the base each publication records, not
    the one its run ID names, so it skips research by name, naming that model's features run, and launches neither research nor any promotion step."""
    for model in ("m6", "m2"):
        for label, (input_run, named) in PUBLICATION_RECORDS.items():
            rig = Rig()
            for each in training_contract.RESEARCH_MODELS:
                trained(rig, each)
            staged_for_the_dag(rig)
            features = recorded_as(rig, model, input_run)
            before = rig.tasks_started()
            with world(rig, "research_dag", dag_params()) as current:
                states = current.run_dag("research_dag.py")
            reason = str(current.results["ready"])
            require(
                states == {"ready": "skipped", "research": "skipped", "chain": "skipped", "close": "skipped", "gate": "success"}
                and features in reason
                and named in reason,
                f"{model} {label}: research on a base with that publication: {states} {reason}",
            )
            require(not launched_tasks(rig, before), f"{model} {label}: research or a promotion step launched: {launched_tasks(rig, before)}")


def a_research_request_of_other_types_is_told_to_correct_the_request() -> None:
    """The four models passed on the base for HAI_1 and HAI_2, and a research run asks for HAI_1 only. The passed launches agree with each other, so the refusal
    names the four and the setting they trained otherwise and says to start a later attempt with the corrected request, not that the base needs a new base run.
    That attempt then ends in success. When the launches
    differ from each other (m6 by hand for HAI_1 only), the refusal still says that the base needs a new base run."""
    rig = Rig()
    for model in training_contract.RESEARCH_MODELS:
        trained(rig, model)
    staged_for_the_dag(rig)
    names = [
        f"{training_contract.model_label(model)}: the launch of training run {training_contract.trained_run_id(BASE, model)} records other settings (hai_types)"
        for model in training_contract.RESEARCH_MODELS
    ]
    reason = refused_scope(rig, "a research request for HAI_1 only", dag_params(hai_types=["HAI_1"]), names, [])
    require("correct the research request" in reason and "new base run" not in reason, f"the refusal of an agreeing base: {reason}")
    require("Do not clear this run" in reason and "--research-attempt" in reason, f"the refusal does not say how to start the corrected request: {reason}")
    second = training_contract.research_run_id(BASE, 2)
    rig.stage_runs(second)
    staged_for_the_dag(rig, research=second)
    with world(rig, "research_dag", dag_params(run_id=second, research_attempt=2)) as current:
        states = current.run_dag("research_dag.py")
    require(set(states.values()) == {"success"}, f"the later attempt with the corrected request did not pass: {states} {current.results}")
    rig = Rig()
    for model in training_contract.PROMOTION_MODELS:
        trained(rig, model)
    trained(rig, "m6", hai_types=["HAI_1"])
    staged_for_the_dag(rig)
    m6_named = (
        f"{training_contract.model_label('m6')}: the launch of training run {training_contract.trained_run_id(BASE, 'm6')} records other settings (hai_types)"
    )
    reason = refused_scope(rig, "m6 by hand for HAI_1 only", dag_params(), [m6_named], [])
    require("new base run" in reason and "correct the research request" not in reason, f"the refusal of launches that differ: {reason}")


def a_manual_m6_of_the_same_types_starts_the_research_once() -> None:
    """m1, m2 and m4 passed on the base for HAI_1 and HAI_2, and m6 trains on the base by hand for the same two types, in either order: its completion starts
    research and the promotion chain once, and a later research run of the base for the same list joins those launches and starts none."""
    full = list(RESEARCH_PARAMS["hai_types"])
    for types in (full, full[::-1]):
        rig = Rig()
        for model in training_contract.PROMOTION_MODELS:
            trained(rig, model)
        staged_for_the_dag(rig)
        decision_reserved_m6(rig, full)
        request = manual_m6_request(rig, types)
        before = rig.tasks_started()
        with world(rig, "research_dag", dict(request["conf"])) as current:
            states = current.run_dag("research_dag.py")
        require(
            set(states.values()) == {"success"} and current.results["gate"] == "accepted",
            f"the m6 completion for {types} did not run research: {states} {current.results}",
        )
        tasks = launched_tasks(rig, before)
        require(tasks[0] == ("", "research") and ("HAI_1", "promote") in tasks and len(tasks) == 7, f"tasks after m6 passed for {types}: {tasks}")
        again = rig.tasks_started()
        with world(rig, "research_dag", dag_params(hai_types=types)) as current:
            states = current.run_dag("research_dag.py")
        require(set(states.values()) == {"success"} and rig.tasks_started() == again, f"a later research run launched again: {launched_tasks(rig, again)}")


def the_drift_groups_union_passes_the_research_scope() -> None:
    """The four models' drift gates pick different types (m1 HAI_1, m2 HAI_2, m4 none, m6 HAI_1). The drift DAG's decision trains all four on the union,
    HAI_1 and HAI_2, and Airflow holds each training run with the settings that decision sent. With the four passed, the research request of m6's completion
    runs research and the promotion chain once."""
    group = dag_cases.PromotionBase({"m1": ("HAI_1",), "m2": ("HAI_2",), "m4": (), "m6": ("HAI_1",)}, base=BASE)
    for model in training_contract.RESEARCH_MODELS:
        group.drift_task(model, "success")
    requests = {request["conf"]["model"]: request for request in group.decide("m6")}
    require(sorted(requests) == sorted(training_contract.RESEARCH_MODELS), f"the drift decision trains {sorted(requests)}")
    rig = Rig()
    for model, request in requests.items():
        conf = request["conf"]
        require(conf["hai_types"] == RESEARCH_PARAMS["hai_types"], f"{model} trains {conf['hai_types']}, not the union")
        trained(rig, model, **{name: conf[name] for name in ("features_run", "hai_types", "trigger")})
        rig.airflow_runs[("training_dag", request["trigger_run_id"])] = dict(conf)
    staged_for_the_dag(rig)
    conf = requests["m6"]["conf"]
    (research,) = training_contract.research_requests("m6", conf["run_id"], BASE, conf["population"], conf["hai_types"], conf["mlflow"])
    before = rig.tasks_started()
    with world(rig, "research_dag", dict(research["conf"])) as current:
        states = current.run_dag("research_dag.py")
    require(set(states.values()) == {"success"} and current.results["gate"] == "accepted", f"the union's research did not run: {states} {current.results}")
    tasks = launched_tasks(rig, before)
    require(tasks[0] == ("", "research") and ("HAI_1", "promote") in tasks and len(tasks) == 7, f"tasks of the union's research: {tasks}")


def research_dag_runs_the_chain_for_the_challenger() -> None:
    """All four models trained: research runs in the promote family, then the challenger's canary deploy in the serve family, its canary check, the
    promotion, the release phase of the features family, the stable-only rollout and the notice, with their phases, runs and derived serving requests. The
    release task runs only its own phase for the model and the features run the research record names, and the DAG reads no hold key."""
    rig = Rig()
    for model in training_contract.RESEARCH_MODELS:
        trained(rig, model)
    staged_for_the_dag(rig)
    before = rig.tasks_started()
    with world(rig, "research_dag", dag_params()) as current:
        states = current.run_dag("research_dag.py")
    require(set(states.values()) == {"success"} and current.results["gate"] == "accepted", f"the DAG did not finish: {states} {current.results}")
    require(rig.tasks_started() == before + 7, f"seven tasks were expected: {rig.tasks_started() - before}")
    expected = [
        ("", "research"),
        ("HAI_1", "serve_canary"),
        ("HAI_1", "canary"),
        ("HAI_1", "promote"),
        ("m2", "release"),
        ("HAI_1", "serve_stable"),
        ("HAI_1", "notify"),
    ]
    require(launched_tasks(rig, before) == expected, f"tasks: {launched_tasks(rig, before)}")
    steps = ("canary_deploy", "canary", "promote", "release", "stable_deploy", "notice_final")
    runs = [training_contract.chain_run_id(RESEARCH, "HAI_1", step) for step in steps]
    environments = [rig.environment(before + index) for index in range(7)]
    require(
        [item["serve" if "serve" in item else "feast" if "feast" in item else "promote"]["RUN_ID"] for item in environments] == [RESEARCH, *runs],
        f"runs: {environments}",
    )
    canary_request = json.loads(environments[1]["serve"]["SERVING_REQUEST"])
    require(
        canary_request
        == {"hai_type": "HAI_1", "deploy_mode": "canary", "candidate_version": "4", "percent": 10, "canary_ttl_hours": 2, "research_run": RESEARCH},
        f"the derived canary request: {canary_request}",
    )
    release = environments[4]
    for phase in ("pin", "build", "validate", "export", "publish", "upload", "feast"):
        require(release[phase]["LAYER_PHASE"] == "release", f"the {phase} container was not told the release phase: {release[phase]}")
    require("release" not in release, f"the features task has a release container: {sorted(release)}")
    require(release["feast"]["RELEASE_MODEL"] == "m2" and release["feast"]["FEATURES_RUN"] == FEATURES_RUNS["m2"], f"the release names: {release['feast']}")
    require(release["feast"]["RUN_ID"] == runs[3], f"the release ran another run: {release['feast']}")
    end = rig.end(runs[3], "features")
    require(end is not None and end["outcome"] == "succeeded", f"the release left {end}")
    stable_request = json.loads(environments[5]["serve"]["SERVING_REQUEST"])
    require(
        stable_request
        == {"hai_type": "HAI_1", "deploy_mode": "stable", "candidate_version": None, "percent": 0, "canary_ttl_hours": None, "research_run": None},
        f"the derived stable request: {stable_request}",
    )
    require(json.loads(environments[6]["promote"]["TRAINING_PARAMETERS"])["outcome"] == "promoted", "the owner was not told promoted")
    require(not [entry for entry in rig.stage.log if "online_hold" in entry], f"the DAG read a hold key: {rig.stage.log}")
    for run in (RESEARCH, *runs):
        bound = json.loads(rig.stage.objects[RUN_KEY.format(run=run, name="code_run.json")])
        require(bound == {"code_run": training_contract.trained_run_id(BASE, "m1")}, f"{run} is bound to {bound}, not to the code the models trained with")
    again = rig.tasks_started()
    with world(rig, "research_dag", dag_params()) as current:
        current.run_dag("research_dag.py")
    require(rig.tasks_started() == again, "a second run of the DAG for the same base launched again")


def research_dag_promotes_a_first_champion_without_a_canary() -> None:
    """No Production model: the DAG launches research, the promotion, the stable-only rollout and the notice, with no canary deploy or check and no release.
    It never reads a hold key: a first deploy has no hold."""
    rig = Rig()
    for model in training_contract.RESEARCH_MODELS:
        trained(rig, model)
    staged_for_the_dag(rig, canary=None, production=None)
    before = rig.tasks_started()
    with world(rig, "research_dag", dag_params()) as current:
        states = current.run_dag("research_dag.py")
    require(set(states.values()) == {"success"} and current.results["gate"] == "accepted", f"the DAG did not finish: {states} {current.results}")
    expected = [("", "research"), ("HAI_1", "promote"), ("HAI_1", "serve_stable"), ("HAI_1", "notify")]
    require(launched_tasks(rig, before) == expected, f"tasks: {launched_tasks(rig, before)}")
    require(not [entry for entry in rig.stage.log if "online_hold" in entry], f"the first champion read a hold key: {rig.stage.log}")
    notice = json.loads(rig.environment(rig.tasks_started() - 1)["promote"]["TRAINING_PARAMETERS"])
    require(notice["outcome"] == "promoted", f"the owner was told {notice['outcome']}")


def research_dag_fails_closed_when_the_release_task_is_refused() -> None:
    """A Production model launches the release phase after the promotion. When the phase refuses (the feast container exits 1, as online_release does for a
    refused release), the promotion stands, no rollout runs, the notice says the promotion did not roll out and the DAG run fails naming the release: the
    task ``chain`` that launched it, and the task ``close`` that reads its end record."""
    rig = Rig()
    for model in training_contract.RESEARCH_MODELS:
        trained(rig, model)
    staged_for_the_dag(rig)
    rig.ecs.plan = {"feast": 1}
    before = rig.tasks_started()
    with world(rig, "research_dag", dag_params()) as current:
        states = current.run_dag("research_dag.py")
    require(states["chain"] == "failed" and states["close"] == "failed" and states["gate"] == "failed", f"states: {states}")
    for task in ("chain", "close"):
        require("HAI_1 release" in str(current.results[task]), f"the failure of {task} does not name the release step: {current.results[task]}")
    require(not [entry for entry in rig.stage.log if "online_hold" in entry], f"the DAG read a hold key: {rig.stage.log}")
    end = rig.end(training_contract.chain_run_id(RESEARCH, "HAI_1", "release"), "features")
    require(end is not None and end["outcome"] == "failed", f"the refused release left {end}")
    expected = [("", "research"), ("HAI_1", "serve_canary"), ("HAI_1", "canary"), ("HAI_1", "promote"), ("m2", "release"), ("HAI_1", "notify")]
    require(launched_tasks(rig, before) == expected, f"tasks: {launched_tasks(rig, before)}")
    notice = json.loads(rig.environment(rig.tasks_started() - 1)["promote"]["TRAINING_PARAMETERS"])
    require(notice["outcome"] == "promoted_not_rolled_out", f"the owner was told {notice['outcome']}")


def the_release_step_takes_only_its_closed_parameters() -> None:
    """The release step of the features family takes the infection type, the model of its challenger and the features run that model trained on, and nothing
    else: another model, a run that is not a run ID, a missing or extra name and another DAG are refused before any cloud call or record. The accepted request
    names the features job, runs only the release phase and takes no feature set."""
    rig = Rig()
    run = training_contract.chain_run_id(RESEARCH, TYPE, "release")
    good = release_parameters()
    rig.stage_runs(RESEARCH, run)
    refused = (
        {**good, "model": "m3"},
        {**good, "model": "m9"},
        {**good, "hai_type": "HAI_9"},
        {**good, "features_run": "latest"},
        {**good, "features_run": "x"},
        {**good, "mlflow": "aws"},
        {key: value for key, value in good.items() if key != "features_run"},
    )
    for training in refused:
        error = refuses(LaunchRefused, partial(rig.preflight.prepare, request_for("release_online", run, training, input_run=good["features_run"])))
        require("no ECS job" not in str(error), f"release_online is not a step of the table, so its parameters were never checked: {error}")
    error = refuses(LaunchRefused, partial(rig.preflight.prepare, request_for("release_online", run, good, input_run=None)))
    require("features run" in str(error), f"a release with no features run was not refused by name: {error}")
    error = refuses(LaunchRefused, partial(rig.preflight.prepare, request_for("release_online", run, good, input_run=FEATURES_RUNS["m4"])))
    require("features run" in str(error), f"a release whose input run differs from its parameters was not refused by name: {error}")
    require(not rig.ecs.calls and not rig.records.calls, "a release with other parameters reached the cloud or the launch records")
    spec = rig.preflight.prepare(request_for("release_online", run, good, input_run=good["features_run"]))
    require(spec is not None and spec.job == "features", f"the release did not name the features job: {spec}")
    require("release" not in spec.environment, f"the features task has a release container: {sorted(spec.environment)}")
    release = spec.environment["feast"]
    require(
        release["LAYER_PHASE"] == "release" and release["RELEASE_MODEL"] == "m2" and release["FEATURES_RUN"] == good["features_run"],
        f"the feast container: {release}",
    )
    for name, variables in spec.environment.items():
        require(
            variables.get("FEATURE_SET", "") == "" and variables.get("LAYER_PHASE", "release") == "release", f"{name} takes another set or phase: {variables}"
        )


def research_dag_refuses_the_local_lane_before_anything_runs() -> None:
    rig = Rig()
    for model in training_contract.RESEARCH_MODELS:
        trained(rig, model)
    before = rig.tasks_started()
    with world(rig, "research_dag", dag_params(mlflow="local")) as current:
        states = current.run_dag("research_dag.py")
    require(states["ready"] == "failed" and "mlflow=aws" in str(current.results["ready"]), f"states {states}: {current.results['ready']}")
    require(rig.tasks_started() == before, "a refused research run launched a task")


def graph_rules_cover_the_research_dag() -> None:
    """The graph rules accept the shipped research DAG (ready, research, chain, then close and the gate, which run after
    a failure) and refuse a missing, extra or
    misplaced task, a gate that does not run after a failure and a tail after the gate."""
    require("research_dag" in graph.GRAPH_DAGS, "the research DAG is not graph-checked")
    reference = graph.reference_graph("research_dag")
    require(set(reference) == {"ready", "research", "chain", "close", "gate"}, f"the reference graph holds {sorted(reference)}")
    require(graph.validate_transform_graph(reference, "research_dag") == [], "the reference graph of the research DAG is refused")

    def rules(broken: dict[str, Any]) -> set[str]:
        return {violation.rule for violation in graph.validate_transform_graph(broken, "research_dag")}

    require("missing_task" in rules({name: node for name, node in reference.items() if name != "ready"}), "a research DAG without ready was accepted")
    require("unexpected_task" in rules({**reference, "extra": graph.TaskNode(frozenset({"chain"}))}), "a research DAG with an extra task was accepted")
    require("upstream" in rules({**reference, "chain": graph.TaskNode(frozenset({"ready"}))}), "a chain that does not follow research was accepted")
    require(
        "trigger_rule" in rules({**reference, "gate": graph.TaskNode(frozenset({"close"}), "all_success")}), "a gate that stops after a failure was accepted"
    )
    require(
        "trigger_rule" in rules({**reference, "close": graph.TaskNode(frozenset({"chain"}), "all_success")}), "a close that stops after a failure was accepted"
    )
    require("leaf" in rules({**reference, "tail": graph.TaskNode(frozenset({"gate"}))}), "a tail task after the gate was accepted")
    rig = Rig()
    with world(rig, "research_dag", dag_params()) as current:
        current.run_dag("research_dag.py")
        require(graph.validate_transform_graph(task_graph(current), "research_dag") == [], "the shipped research DAG breaks the graph rules")


def each_promotion_model_starts_the_research_on_its_base() -> None:
    """A training run of m1, m2, m4 or m6 that names its base run starts the research DAG for that base, once per training run and under the one research
    run of the base. Any other model, and a run that names no base (a hand start), starts nothing."""
    training_run = training_contract.trained_run_id(BASE, "m2")
    for model in training_contract.MODELS:
        requests = training_contract.research_requests(model, training_run, BASE, "primary", ["HAI_1", "HAI_2"], "aws")
        if model not in training_contract.RESEARCH_MODELS:
            require(requests == [], f"{model} started the research: {requests}")
            continue
        require(
            requests
            == [{"trigger_run_id": training_contract.research_dag_run_id(training_run), "conf": {"run_id": RESEARCH, "mode": "real", **RESEARCH_PARAMS}}],
            f"{model} started another research: {requests}",
        )
    require(training_contract.research_requests("m2", training_run, "", "primary", ["HAI_1"], "aws") == [], "a run with no base started the research")
    first = training_contract.research_requests("m1", training_contract.trained_run_id(BASE, "m1"), BASE, "primary", ["HAI_1"], "aws")
    second = training_contract.research_requests("m4", training_contract.trained_run_id(BASE, "m4"), BASE, "primary", ["HAI_1"], "aws")
    require(
        first[0]["conf"]["run_id"] == second[0]["conf"]["run_id"] and first[0]["trigger_run_id"] != second[0]["trigger_run_id"],
        "the models' triggers share a run",
    )
    refuses(ValueError, partial(training_contract.research_requests, "m2", training_run, BASE, "primary", ["HAI_9"], "aws"))
    refuses(ValueError, partial(training_contract.research_requests, "m2", training_run, BASE, "primary", ["HAI_1"], "local"))


def training_dag_starts_the_research_after_its_release() -> None:
    """The shipped training DAG gains two tasks behind its release: one that builds the research request of the run (none for another model or a run with no
    base) and the mapped trigger of the research DAG that does not wait. A run that did not pass its release starts nothing."""
    expected = graph.reference_graph("training_dag")
    require(graph.validate_transform_graph(expected, "training_dag") == [], "the reference graph of the training DAG is refused")
    require(
        expected["research_request"].upstream == frozenset({"release_run"}) and expected["trigger_research"].upstream == frozenset({"research_request"}),
        "the reference graph does not put the trigger behind the release",
    )
    require(expected["start_metadata"].upstream == frozenset({"release_run"}), "the reference graph does not put the catalog start behind the release")
    for model, base, count in (("m2", BASE, 1), ("m6", BASE, 1), ("m3", BASE, 0), ("m2", "", 0)):
        rig = Rig()
        training = {**TRAIN_FORM, "model": model, "mlflow": "aws", "base_run": base, "run_id": training_contract.trained_run_id(BASE, model), "mode": "real"}
        with world(rig, "training_dag", training) as current, mock.patch.object(current.runtime, "run_step", lambda name: "ok"):
            states = current.run_dag("training_dag.py")
            require(graph.validate_transform_graph(task_graph(current), "training_dag") == [], "the shipped training DAG breaks the graph rules")
        catalog = [(dag, run, conf) for dag, run, conf in current.dag_runs]
        wanted = [
            (
                "metadata_ingest_dag",
                training_contract.metadata_run_for_base(BASE),
                {"run_id": "metadata_" + BASE.split("_", 1)[1], "features_run": BASE, "mode": "real"},
            )
        ]
        require(catalog == (wanted if base else []), f"{model} on {base!r}: the catalog start was {catalog}")
        require(states.pop("start_metadata") == ("success" if base else "skipped"), f"{model} on {base!r}: {states}")
        pop_other_launches(states, model)
        require(set(states.values()) == {"success"}, f"{model}: {states}")
        require(len(current.results["research_request"]) == count, f"{model} on {base!r}: the request is {current.results['research_request']}")
        trigger = next(node for node in current.built if node.task_id == "trigger_research")
        require(trigger.settings["trigger_dag_id"] == "research_dag" and trigger.settings["wait_for_completion"] is False, f"trigger: {trigger.settings}")
        require(trigger.settings["skip_when_already_exists"] is True and trigger.settings["reset_dag_run"] is False, f"trigger: {trigger.settings}")
    rig = Rig()
    training = {**TRAIN_FORM, "model": "m2", "mlflow": "aws", "base_run": BASE, "run_id": training_contract.trained_run_id(BASE, "m2"), "mode": "real"}

    def rejecting(name: str) -> str:
        if name == "training_final_gate_rejected" or name == "fit":
            raise RuntimeError("a step failed")
        return "ok"

    with world(rig, "training_dag", training) as current, mock.patch.object(current.runtime, "run_step", rejecting):
        states = current.run_dag("training_dag.py")
    require(
        states["research_request"] == "upstream_failed" and states["trigger_research"] == "upstream_failed" and states["start_metadata"] == "upstream_failed",
        f"a failed training run started the research or the catalog: {states}",
    )
    require(not current.dag_runs, f"a failed training run started a DAG run: {current.dag_runs}")


CASES: dict[str, Callable[[], None]] = {
    "a_group_training_launches_only_its_reserved_settings": a_group_training_launches_only_its_reserved_settings,
    "stored_types_in_another_order_bind_the_same_scope": stored_types_in_another_order_bind_the_same_scope,
    "a_decision_stops_reserving_at_a_conflict_written_in_the_meantime": a_decision_stops_reserving_at_a_conflict_written_in_the_meantime,
    "a_challenger_is_deployed_promoted_rolled_out_and_announced": a_challenger_is_deployed_promoted_rolled_out_and_announced,
    "a_held_canary_ends_with_the_stable_deployment_and_tells_the_owner": a_held_canary_ends_with_the_stable_deployment_and_tells_the_owner,
    "a_canary_result_of_another_candidate_is_a_hold_and_a_failure": a_canary_result_of_another_candidate_is_a_hold_and_a_failure,
    "a_missing_or_unreadable_canary_result_holds": a_missing_or_unreadable_canary_result_holds,
    "one_type_failing_stops_only_its_chain": one_type_failing_stops_only_its_chain,
    "a_failed_release_or_rollout_is_announced_as_not_rolled_out": a_failed_release_or_rollout_is_announced_as_not_rolled_out,
    "one_types_binding_failure_stops_only_its_chain": one_types_binding_failure_stops_only_its_chain,
    "bad_research_records_are_failures_and_launch_nothing": bad_research_records_are_failures_and_launch_nothing,
    "research_dag_tasks_hold_the_pool_slots_of_the_jobs_they_launch": research_dag_tasks_hold_the_pool_slots_of_the_jobs_they_launch,
    "a_second_run_of_the_chain_launches_nothing": a_second_run_of_the_chain_launches_nothing,
    "a_lost_reply_of_the_check_never_leaves_the_canary": a_lost_reply_of_the_check_never_leaves_the_canary,
    "a_lost_reply_of_the_promotion_is_read_from_its_end_record": a_lost_reply_of_the_promotion_is_read_from_its_end_record,
    "an_unfinished_promotion_gets_exactly_one_more_notice_when_it_ends": an_unfinished_promotion_gets_exactly_one_more_notice_when_it_ends,
    "the_last_notice_is_sent_when_the_outcome_keeps_its_name": the_last_notice_is_sent_when_the_outcome_keeps_its_name,
    "the_last_notice_does_not_wait_for_the_receipt_of_the_open_one": the_last_notice_does_not_wait_for_the_receipt_of_the_open_one,
    "a_second_open_outcome_sends_nothing": a_second_open_outcome_sends_nothing,
    "a_final_notice_is_never_followed": a_final_notice_is_never_followed,
    "a_failed_promotion_of_a_first_champion_deploys_what_production_names": a_failed_promotion_of_a_first_champion_deploys_what_production_names,
    "a_killed_chain_task_is_closed_by_the_close_task": a_killed_chain_task_is_closed_by_the_close_task,
    "one_attempt_of_the_close_task_ends_a_chain_that_was_killed": one_attempt_of_the_close_task_ends_a_chain_that_was_killed,
    "a_failed_open_notice_is_reported_by_the_attempt_that_ends_the_chain": a_failed_open_notice_is_reported_by_the_attempt_that_ends_the_chain,
    "an_attempt_names_each_type_that_has_not_ended": an_attempt_names_each_type_that_has_not_ended,
    "what_cannot_change_is_not_waited_for": what_cannot_change_is_not_waited_for,
    "a_record_that_cannot_be_read_now_ends_nothing": a_record_that_cannot_be_read_now_ends_nothing,
    "a_failure_for_good_is_reported_by_every_attempt": a_failure_for_good_is_reported_by_every_attempt,
    "a_failure_of_one_type_outlasts_the_wait_for_another_type": a_failure_of_one_type_outlasts_the_wait_for_another_type,
    "a_refused_stable_deployment_is_still_to_do": a_refused_stable_deployment_is_still_to_do,
    "no_attempt_reports_less_than_the_stored_records_hold": no_attempt_reports_less_than_the_stored_records_hold,
    "a_record_is_read_only_after_a_listing_of_its_exact_key_names_it": a_record_is_read_only_after_a_listing_of_its_exact_key_names_it,
    "the_launch_role_lists_only_the_names_of_the_records_that_it_reads": the_launch_role_lists_only_the_names_of_the_records_that_it_reads,
    "an_unreadable_record_shows_no_text_of_the_network": an_unreadable_record_shows_no_text_of_the_network,
    "a_check_that_ends_during_the_close_pass_keeps_its_result": a_check_that_ends_during_the_close_pass_keeps_its_result,
    "research_dag_form_and_graph": research_dag_form_and_graph,
    "graph_rules_cover_the_research_dag": graph_rules_cover_the_research_dag,
    "each_promotion_model_starts_the_research_on_its_base": each_promotion_model_starts_the_research_on_its_base,
    "training_dag_starts_the_research_after_its_release": training_dag_starts_the_research_after_its_release,
    "the_close_task_repeats_only_while_a_chain_has_not_ended": the_close_task_repeats_only_while_a_chain_has_not_ended,
    "the_close_task_ends_the_chain_on_a_later_attempt": the_close_task_ends_the_chain_on_a_later_attempt,
    "the_last_notice_starts_only_after_the_open_one_stopped": the_last_notice_starts_only_after_the_open_one_stopped,
    "research_dag_skips_until_the_three_promotion_models_trained": research_dag_skips_until_the_three_promotion_models_trained,
    "research_dag_waits_while_m6_is_missing": research_dag_waits_while_m6_is_missing,
    "research_runs_once_m6_ends_last_and_a_later_run_joins": research_runs_once_m6_ends_last_and_a_later_run_joins,
    "m6_completion_starts_the_research_once": m6_completion_starts_the_research_once,
    "a_manual_m6_of_other_types_trains_nothing_and_research_waits": a_manual_m6_of_other_types_trains_nothing_and_research_waits,
    "a_manual_m6_of_the_same_types_starts_the_research_once": a_manual_m6_of_the_same_types_starts_the_research_once,
    "a_replaced_airflow_record_does_not_change_what_trained": a_replaced_airflow_record_does_not_change_what_trained,
    "reordered_types_join_one_research_job": reordered_types_join_one_research_job,
    "a_launch_claim_without_a_recorded_scope_refuses_research": a_launch_claim_without_a_recorded_scope_refuses_research,
    "a_manual_m6_on_another_bases_features_is_refused": a_manual_m6_on_another_bases_features_is_refused,
    "a_launch_that_did_not_train_the_bases_features_refuses_research": a_launch_that_did_not_train_the_bases_features_refuses_research,
    "a_research_request_of_other_types_is_told_to_correct_the_request": a_research_request_of_other_types_is_told_to_correct_the_request,
    "a_publication_that_records_another_base_trains_nothing": a_publication_that_records_another_base_trains_nothing,
    "research_skips_a_base_whose_publication_records_another_base": research_skips_a_base_whose_publication_records_another_base,
    "the_drift_groups_union_passes_the_research_scope": the_drift_groups_union_passes_the_research_scope,
    "research_dag_runs_the_chain_for_the_challenger": research_dag_runs_the_chain_for_the_challenger,
    "research_dag_fails_closed_when_the_release_task_is_refused": research_dag_fails_closed_when_the_release_task_is_refused,
    "the_release_step_takes_only_its_closed_parameters": the_release_step_takes_only_its_closed_parameters,
    "research_dag_promotes_a_first_champion_without_a_canary": research_dag_promotes_a_first_champion_without_a_canary,
    "a_first_champion_skips_the_canary_and_is_promoted_and_rolled_out": a_first_champion_skips_the_canary_and_is_promoted_and_rolled_out,
    "a_first_champion_does_not_need_a_canary_result_a_later_promotion_does": a_first_champion_does_not_need_a_canary_result_a_later_promotion_does,
    "a_production_model_gets_a_release_launch_and_a_first_champion_none": a_production_model_gets_a_release_launch_and_a_first_champion_none,
    "research_records_without_a_real_features_run_are_refused": research_records_without_a_real_features_run_are_refused,
    "research_dag_refuses_the_local_lane_before_anything_runs": research_dag_refuses_the_local_lane_before_anything_runs,
    "every_promote_step_gets_its_phase": every_promote_step_gets_its_phase,
    "no_other_job_is_told_a_phase": no_other_job_is_told_a_phase,
    "steps_refuse_the_parameters_of_another_step": steps_refuse_the_parameters_of_another_step,
    "research_dag_step_launches_with_its_form": research_dag_step_launches_with_its_form,
    "research_dag_runs_a_later_attempt_as_a_run_of_its_own": research_dag_runs_a_later_attempt_as_a_run_of_its_own,
    "a_later_attempt_runs_the_code_staged_for_its_own_run": a_later_attempt_runs_the_code_staged_for_its_own_run,
    "a_later_attempt_without_staged_code_is_refused_by_name": a_later_attempt_without_staged_code_is_refused_by_name,
    "the_chain_of_a_later_attempt_runs_the_code_of_its_research_run": the_chain_of_a_later_attempt_runs_the_code_of_its_research_run,
}
