"""Cases of the research DAG and the promotion chain it runs: every launching step runs in the promote family, told its phase by the PHASE variable.

The rig, the stand-in SDK and the launch services are those of ``airflow_mode_cases``: the real preflight, launcher and launch operator over a fake ECS and
fake buckets. The Airflow SDK and provider are stand-ins, so rerun the cases in the Airflow image after an upgrade.
"""

from __future__ import annotations

import io
import json
from collections.abc import Callable, Mapping
from functools import partial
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
from scripts.orchestration import trigger_dag
from scripts.orchestration.airflow_mode_cases import (
    JOB_CAPS_MIB,
    POOL_ENVIRONMENT,
    RUN_KEY,
    FormRefused,
    Rig,
    launch_spec,
    pop_other_launches,
    published,
    request_context,
    reserve_training,
    task_graph,
    world,
)
from scripts.orchestration.ecs_adapter_cases import require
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
    for step in ("canary_deploy", "canary", "promote", "release", "stable_deploy", "notice"):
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


class Recorder:
    """Stand-ins for the two things the chain calls: a launch of a step (the release of a held online load is one, in the features family) and a read of a
    stored record."""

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
        self.types = tuple(challengers)
        self.failing = failing
        self.pending: dict[str, bytes] = {}

    def launch(self, step: str, run: str, training: dict[str, Any]) -> None:
        self.calls.append((step, training["hai_type"], run, training))
        if (step, training["hai_type"]) in self.failing:
            raise promotion_chain.StepFailed(f"{step} of {training['hai_type']} failed")

    def read(self, key: str) -> bytes | None:
        self.reads.append(key)
        return self.objects.get(key)

    def steps(self) -> list[tuple[str, str]]:
        """What the chain called, in order: a serve deploy is named by its mode (``serve_canary``, ``serve_stable``)."""
        return [(f"serve_{call[3]['deploy_mode']}" if call[0] == "serve_deploy" else call[0], call[1]) for call in self.calls]

    def run(self, hai_types: tuple[str, ...] | None = None) -> list[str]:
        return promotion_chain.run_types(RESEARCH, self.types if hai_types is None else hai_types, launch=self.launch, read=self.read)


def a_challenger_is_deployed_promoted_rolled_out_and_announced() -> None:
    """A type with a challenger runs its canary deploy, canary check, promotion, release, stable-only rollout and notice in that order, each with the run
    and the parameters of its own. Both deploys are closed requests: the type and the mode, with no version and no share. The release is a launch of the
    features family's release phase for the model and the features run it trained on, and the chain reads no hold record."""
    recorder = Recorder({"HAI_1": CHALLENGER, "HAI_2": None})
    require(recorder.run() == [], "a clean chain reported a failure")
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


def a_held_canary_promotes_nothing_deploys_nothing_more_and_tells_the_owner() -> None:
    recorder = Recorder({"HAI_1": CHALLENGER}, canary="hold")
    require(recorder.run() == [], "a held canary is a result, not a failure")
    expected = [("serve_canary", "HAI_1"), ("canary_check", "HAI_1"), ("owner_notice", "HAI_1")]
    require(recorder.steps() == expected, f"steps: {recorder.steps()}")
    require(recorder.calls[-1][3]["outcome"] == "held", f"notice: {recorder.calls[-1]}")


def a_canary_result_of_another_candidate_is_a_hold_and_a_failure() -> None:
    for changes in ({"version": "5"}, {"model": "m4"}, {"hai_type": "HAI_2"}, {"research_run": training_contract.research_run_id("features_b45e0002")}):
        recorder = Recorder({"HAI_1": CHALLENGER})
        recorder.objects[training_contract.record_key("canary", RESEARCH, "HAI_1")] = canary_record("HAI_1", "promote", changes=changes)
        failures = recorder.run()
        require(len(failures) == 1 and "canary" in failures[0], f"a canary result of another candidate was not reported: {changes} {failures}")
        require(
            ("promote", "HAI_1") not in recorder.steps() and recorder.calls[-1][3]["outcome"] == "held" and ("serve_stable", "HAI_1") not in recorder.steps(),
            f"it promoted, rolled out or did not tell the owner: {changes} {recorder.steps()}",
        )


def a_missing_or_unreadable_canary_result_holds() -> None:
    for name, value in (("missing", None), ("not_json", b"{"), ("not_an_object", b"[]"), ("unknown_decision", canary_record("HAI_1", "approve"))):
        recorder = Recorder({"HAI_1": CHALLENGER}, canary=None)
        if value is not None:
            recorder.objects[training_contract.record_key("canary", RESEARCH, "HAI_1")] = value
        failures = recorder.run()
        require(len(failures) == 1 and ("promote", "HAI_1") not in recorder.steps(), f"{name}: failures {failures}, steps {recorder.steps()}")
        require(recorder.calls[-1][3]["outcome"] == "held", f"{name}: the owner was not told the hold")


def one_type_failing_stops_only_its_chain() -> None:
    both = {"HAI_1": CHALLENGER, "HAI_2": {**CHALLENGER, "model": "m4", "version": "7"}}
    complete = ["serve_canary", "canary_check", "promote", "release_online", "serve_stable", "owner_notice"]
    for step in ("serve_canary", "canary_check", "promote", "owner_notice"):
        failing = (("serve_deploy", "HAI_1"),) if step.startswith("serve") else ((step, "HAI_1"),)
        recorder = Recorder(both, failing=failing)
        failures = recorder.run()
        require(bool(failures) and all("HAI_1" in failure for failure in failures), f"{step}: failures {failures}")
        other = [name for name, hai_type in recorder.steps() if hai_type == "HAI_2"]
        require(other == complete, f"HAI_2 did not complete after HAI_1 failed at {step}: {other}")
    unresolved = Recorder(both, failing=(("promote", "HAI_1"),))
    unresolved.run()
    steps = unresolved.steps()
    require(("owner_notice", "HAI_1") not in steps and ("release_online", "HAI_1") not in steps, "a failed promotion was announced or released")
    require(("serve_stable", "HAI_1") not in steps, "a failed promotion was rolled out")
    unannounced = Recorder(both, failing=(("canary_check", "HAI_1"),))
    unannounced.run()
    require(
        ("promote", "HAI_1") not in unannounced.steps() and ("owner_notice", "HAI_1") in unannounced.steps(),
        "a failed canary was promoted or not announced as held",
    )
    undeployed = Recorder(both, failing=(("serve_deploy", "HAI_1"),))
    failures = undeployed.run()
    require(
        ("canary_check", "HAI_1") not in undeployed.steps() and ("promote", "HAI_1") not in undeployed.steps(),
        "a canary that did not deploy was checked or promoted",
    )
    require(any("canary deploy" in failure for failure in failures), f"a failed canary deploy was not reported: {failures}")
    notice = [call for call in undeployed.calls if call[0] == "owner_notice" and call[1] == "HAI_1"]
    require(len(notice) == 1 and notice[0][3]["outcome"] == "held", f"a canary that did not deploy was not announced as held: {notice}")


def a_failed_release_or_rollout_is_announced_as_not_rolled_out() -> None:
    """A promotion that was not rolled out is never announced as promoted: a failed release stops the rollout, a failed rollout is reported, and both
    notices say the promotion did not roll out."""
    recorder = Recorder({"HAI_1": CHALLENGER}, failing=(("release_online", "HAI_1"),))
    failures = recorder.run()
    require(
        len(failures) == 1 and "HAI_1 release:" in failures[0] and "release_online of HAI_1 failed" in failures[0],
        f"a failed release was not reported: {failures}",
    )
    require(("serve_stable", "HAI_1") not in recorder.steps(), "the rollout ran after a failed release")
    require(recorder.calls[-1][0] == "owner_notice" and recorder.calls[-1][3]["outcome"] == "promoted_not_rolled_out", f"the notice: {recorder.calls[-1]}")

    class Stopping(Recorder):
        def launch(self, step: str, run: str, training: dict[str, Any]) -> None:
            super().launch(step, run, training)
            if step == "serve_deploy" and training["deploy_mode"] == "stable":
                raise promotion_chain.StepFailed("the stable deployment failed")

    stopped = Stopping({"HAI_1": CHALLENGER})
    failures = stopped.run()
    require(len(failures) == 1 and "rollout" in failures[0], f"a failed rollout was not reported: {failures}")
    require(stopped.calls[-1][3]["outcome"] == "promoted_not_rolled_out", f"the notice after a failed rollout: {stopped.calls[-1]}")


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
        original = rig.stage.put_object
        key = rig.preflight.code_runs.key(first)

        def put(code: str = code, original: Callable[..., Any] = original, key: str = key, **arguments: Any) -> Any:
            if arguments["Key"] == key:
                raise ClientError({"Error": {"Code": code}}, "PutObject")
            return original(**arguments)

        with world(rig, "research_dag", dag_params()) as current, mock.patch.object(rig.stage, "put_object", side_effect=put):
            current.enter("chain")
            error = refuses(RuntimeError, lambda: airflow_steps.research_chain_step(request_for("research", RESEARCH, RESEARCH_PARAMS), current.context))
        require("HAI_1 canary deploy" in str(error) and code in str(error), f"{code}: the failure does not name the type, the step and the cause: {error}")
        phases = launched_tasks(rig)
        require(
            phases
            == [
                ("HAI_1", "notify"),
                ("HAI_2", "serve_canary"),
                ("HAI_2", "canary"),
                ("HAI_2", "promote"),
                ("m4", "release"),
                ("HAI_2", "serve_stable"),
                ("HAI_2", "notify"),
            ],
            f"{code}: HAI_1 was not held and announced, or HAI_2 did not run in full: {phases}",
        )


def bad_research_records_are_failures_and_launch_nothing() -> None:
    for name, mutate in (
        ("missing", lambda objects: objects.pop(training_contract.record_key("research", RESEARCH, "HAI_1"))),
        ("not_json", lambda objects: objects.__setitem__(training_contract.record_key("research", RESEARCH, "HAI_1"), b"{")),
        (
            "ineligible_model",
            lambda objects: objects.__setitem__(
                training_contract.record_key("research", RESEARCH, "HAI_1"), research_record("HAI_1", {**CHALLENGER, "model": "m3"})
            ),
        ),
        (
            "no_version",
            lambda objects: objects.__setitem__(training_contract.record_key("research", RESEARCH, "HAI_1"), research_record("HAI_1", {"model": "m2"})),
        ),
        (
            "another_type",
            lambda objects: objects.__setitem__(training_contract.record_key("research", RESEARCH, "HAI_1"), research_record("HAI_2", CHALLENGER)),
        ),
    ):
        recorder = Recorder({"HAI_1": CHALLENGER})
        mutate(recorder.objects)
        failures = recorder.run(("HAI_1",))
        require(len(failures) == 1 and not recorder.calls, f"{name}: failures {failures}, calls {recorder.calls}")


def the_chain_is_the_same_for_a_retry() -> None:
    first, second = Recorder({"HAI_1": CHALLENGER}), Recorder({"HAI_1": CHALLENGER})
    first.run()
    second.run()
    second.run()
    require(second.calls[: len(first.calls)] == first.calls == second.calls[len(first.calls) :], "a retry named other runs or parameters than the first pass")


def a_first_champion_skips_the_canary_and_is_promoted_and_rolled_out() -> None:
    """With no Production model in the research record, the chain launches no canary deploy and no canary check, reads no canary result, promotes the
    challenger, launches no release (a first deploy has no hold), rolls out stable-only and announces it."""
    recorder = Recorder({"HAI_1": CHALLENGER, "HAI_2": None}, production=None)
    require(recorder.run() == [], "a clean first-champion chain reported a failure")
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
        both.run() == [] and [name for name, hai_type in both.steps() if hai_type == "HAI_2"] == ["promote", "serve_stable", "owner_notice"], "HAI_2 differs"
    )


def a_first_champion_does_not_need_a_canary_result_a_later_promotion_does() -> None:
    """A research record that names a Production version, or none of the key at all, keeps the canary: only an explicit empty Production skips it."""
    later = Recorder({"HAI_1": CHALLENGER}, canary=None, production="1")
    failures = later.run()
    require(
        len(failures) == 1 and ("promote", "HAI_1") not in later.steps() and later.calls[-1][3]["outcome"] == "held",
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
    require(keyless.run() == [] and ("release_online", "HAI_1") in keyless.steps(), f"a record without the key skipped the release: {keyless.steps()}")
    passed = Recorder({"HAI_1": CHALLENGER}, production="1")
    require(passed.run() == [], "a later promotion with a passed canary failed")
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
    require(real.run() == [] and ("release_online", "HAI_1") in real.steps(), f"the release was not launched: {real.steps()}")
    release = [call for call in real.calls if call[0] == "release_online"]
    require(len(release) == 1 and release[0][3]["features_run"] == FEATURES_RUNS["m2"], f"the release named another run: {release}")
    require(not [key for key in real.reads if "online_hold" in key], f"the chain read a hold key: {real.reads}")
    steps = real.steps()
    require(steps.index(("promote", "HAI_1")) < steps.index(("release_online", "HAI_1")) < steps.index(("serve_stable", "HAI_1")), f"release order: {steps}")
    first = Recorder({"HAI_1": CHALLENGER}, production=None, failing=(("release_online", "HAI_1"),))
    require(first.run() == [], "a first champion was stopped by a release it never launches")
    require(first.steps() == [("promote", "HAI_1"), ("serve_stable", "HAI_1"), ("owner_notice", "HAI_1")], f"steps: {first.steps()}")
    require(not [key for key in first.reads if "online_hold" in key], f"a first champion read a hold: {first.reads}")
    again = Recorder({"HAI_1": CHALLENGER})
    again.run()
    again.run()
    runs = [call[2] for call in again.calls if call[0] == "release_online"]
    require(len(runs) == 2 and runs[0] == runs[1] == training_contract.chain_run_id(RESEARCH, "HAI_1", "release"), f"a retry names another release run: {runs}")


def research_records_without_a_real_features_run_are_refused() -> None:
    for name, record in (
        ("no_map", research_record("HAI_1", CHALLENGER, drop=("features_runs",))),
        ("bad_run", research_record("HAI_1", CHALLENGER).replace(FEATURES_RUNS["m2"].encode(), b"not-a-run")),
        ("bad_production", research_record("HAI_1", CHALLENGER, production=4)),
    ):
        recorder = Recorder({"HAI_1": CHALLENGER})
        recorder.objects[training_contract.record_key("research", RESEARCH, "HAI_1")] = record
        failures = recorder.run(("HAI_1",))
        require(len(failures) == 1 and not recorder.calls, f"{name}: failures {failures}, calls {recorder.calls}")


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
    """The form needs the research run and the base run, the DAG is ready, research, chain and gate in that order, and research and chain take the pool."""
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
        "gate": ({"chain"}, "all_done", None),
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
    notice; the release needs the whole job room. The other tasks launch nothing and hold no slot. A deployment with no slot setting names no slots."""
    steps = {
        "research": ("research",),
        "chain": ("serve_deploy", "canary_check", "promote", "release_online", "owner_notice"),
    }
    for cap in JOB_CAPS_MIB:
        environment = {**POOL_ENVIRONMENT, "HAI_LAUNCH_HOST_JOB_CAP_MIB": str(cap)}
        with world(Rig(), "research_dag", dag_params()) as current, mock.patch.dict("os.environ", environment, clear=True):
            current.run_dag("research_dag.py")
            held = {node.task_id: node.settings.get("pool_slots") for node in current.built}
            families = {task: {airflow_steps.job_of(step, "research_dag") for step in names} for task, names in steps.items()}
            needed = {task: max(current.runtime.pool_slots_of(family) for family in found) for task, found in families.items()}
        require(families == {"research": {"promote"}, "chain": {"serve", "promote", "features"}}, f"the tasks launch the families {families}")
        require(needed == {"research": 16, "chain": 48} or cap != 21616, f"the jobs need the slots {needed}")
        require(held == {"ready": None, **needed, "gate": None}, f"at a job cap of {cap} MiB the tasks hold {held} slots and launch jobs of {needed}")
    with world(Rig(), "research_dag", dag_params()) as current, mock.patch.dict("os.environ", {"HAI_LAUNCH_POOL": "host_jobs"}, clear=True):
        current.run_dag("research_dag.py")
        require(not any("pool_slots" in node.settings for node in current.built), "a deployment with no slot setting names slots")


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
        require(states == {"ready": "skipped", "research": "skipped", "chain": "skipped", "gate": "success"}, f"{models} on {base}: {states}")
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
        require(states == {"ready": "skipped", "research": "skipped", "chain": "skipped", "gate": "success"}, f"{label}: {states}")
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
    require(states == {"ready": "failed", "research": "upstream_failed", "chain": "upstream_failed", "gate": "failed"}, f"{label}: {states}")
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
                states == {"ready": "skipped", "research": "skipped", "chain": "skipped", "gate": "success"} and features in reason and named in reason,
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
    steps = ("canary_deploy", "canary", "promote", "release", "stable_deploy", "notice")
    runs = [training_contract.chain_run_id(RESEARCH, "HAI_1", step) for step in steps]
    environments = [rig.environment(before + index) for index in range(7)]
    require(
        [item["serve" if "serve" in item else "feast" if "feast" in item else "promote"]["RUN_ID"] for item in environments] == [RESEARCH, *runs],
        f"runs: {environments}",
    )
    canary_request = json.loads(environments[1]["serve"]["SERVING_REQUEST"])
    require(
        canary_request
        == {"hai_type": "HAI_1", "deploy_mode": "canary", "candidate_version": "4", "percent": 10, "canary_ttl_hours": 24, "research_run": RESEARCH},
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
    refused release), the promotion stands, no rollout runs, the notice says the promotion did not roll out and the DAG run fails naming the release."""
    rig = Rig()
    for model in training_contract.RESEARCH_MODELS:
        trained(rig, model)
    staged_for_the_dag(rig)
    rig.ecs.plan = {"feast": 1}
    before = rig.tasks_started()
    with world(rig, "research_dag", dag_params()) as current:
        states = current.run_dag("research_dag.py")
    require(states["chain"] == "failed" and states["gate"] == "failed", f"states: {states}")
    require("HAI_1 release" in str(current.results["chain"]), f"the failure does not name the release step: {current.results['chain']}")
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
    """The graph rules accept the shipped research DAG (ready, research, chain, then the gate that runs after a failure) and refuse a missing, extra or
    misplaced task, a gate that does not run after a failure and a tail after the gate."""
    require("research_dag" in graph.GRAPH_DAGS, "the research DAG is not graph-checked")
    reference = graph.reference_graph("research_dag")
    require(set(reference) == {"ready", "research", "chain", "gate"}, f"the reference graph holds {sorted(reference)}")
    require(graph.validate_transform_graph(reference, "research_dag") == [], "the reference graph of the research DAG is refused")

    def rules(broken: dict[str, Any]) -> set[str]:
        return {violation.rule for violation in graph.validate_transform_graph(broken, "research_dag")}

    require("missing_task" in rules({name: node for name, node in reference.items() if name != "ready"}), "a research DAG without ready was accepted")
    require("unexpected_task" in rules({**reference, "extra": graph.TaskNode(frozenset({"chain"}))}), "a research DAG with an extra task was accepted")
    require("upstream" in rules({**reference, "chain": graph.TaskNode(frozenset({"ready"}))}), "a chain that does not follow research was accepted")
    require(
        "trigger_rule" in rules({**reference, "gate": graph.TaskNode(frozenset({"chain"}), "all_success")}), "a gate that stops after a failure was accepted"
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
    "a_held_canary_promotes_nothing_deploys_nothing_more_and_tells_the_owner": a_held_canary_promotes_nothing_deploys_nothing_more_and_tells_the_owner,
    "a_canary_result_of_another_candidate_is_a_hold_and_a_failure": a_canary_result_of_another_candidate_is_a_hold_and_a_failure,
    "a_missing_or_unreadable_canary_result_holds": a_missing_or_unreadable_canary_result_holds,
    "one_type_failing_stops_only_its_chain": one_type_failing_stops_only_its_chain,
    "a_failed_release_or_rollout_is_announced_as_not_rolled_out": a_failed_release_or_rollout_is_announced_as_not_rolled_out,
    "one_types_binding_failure_stops_only_its_chain": one_types_binding_failure_stops_only_its_chain,
    "bad_research_records_are_failures_and_launch_nothing": bad_research_records_are_failures_and_launch_nothing,
    "the_chain_is_the_same_for_a_retry": the_chain_is_the_same_for_a_retry,
    "research_dag_tasks_hold_the_pool_slots_of_the_jobs_they_launch": research_dag_tasks_hold_the_pool_slots_of_the_jobs_they_launch,
    "research_dag_form_and_graph": research_dag_form_and_graph,
    "graph_rules_cover_the_research_dag": graph_rules_cover_the_research_dag,
    "each_promotion_model_starts_the_research_on_its_base": each_promotion_model_starts_the_research_on_its_base,
    "training_dag_starts_the_research_after_its_release": training_dag_starts_the_research_after_its_release,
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
