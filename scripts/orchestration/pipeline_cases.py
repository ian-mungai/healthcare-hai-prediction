"""Cases for the first DAG (``pipeline_dag``): its stage selection, its join of every child run and its wait for the model routes after the features base.

The Airflow package is not installed here, so these cases model exactly two things. First, the Airflow API: ``Cluster`` is an in-memory stand-in of the four
Airflow 3 REST routes the DAG runtime calls (create a DAG run, read a DAG run, read a DAG, list the task instances of a run). It keeps each run's state,
moves it from queued to running to its end over fake clock ticks, never starts a run of a paused DAG and, when a run succeeds, creates the runs that the shipped
DAGs create after it (features base to the six model features runs, a model features run to its drift run, a drift run to the training runs that it asks
for on the types that drifted, none when a run holds an ID of m1, m2, m4 or m6 with other settings, the training run of one of those four to its research
run). A case can fail one mapped trigger or the decision of a drift run. Second, the scheduler: ``schedule`` runs the built tasks in order under the only two
trigger rules the DAG may use, ``all_success`` (a task runs when every upstream task succeeded; after a failed one it ends ``upstream_failed``) and
``all_done`` (it always runs). The DAG uses no skip, no branch and no other rule (a case checks its file and its tasks), so no state other than success, failed
and upstream failed exists in a pipeline run and none of the rules that the real scheduler applies to a skipped task can change an outcome. The real scheduler,
the API server and the host pool are not run.
"""

from __future__ import annotations

import base64
import copy
import functools
import hashlib
import hmac
import http.client
import io
import itertools
import json
import logging
import re
import socket
import threading
import time
from collections.abc import Callable, Collection, Sequence
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from orchestration import graph
from orchestration import training_contract as contract
from scripts.orchestration import trigger_dag
from scripts.orchestration.airflow_api_fake import DAG_OF_MODEL, ApiServer, Cluster, token_problem
from scripts.orchestration.ecs_adapter_cases import require
from scripts.orchestration.ecs_chain_cases import SIGNING, load_dag

ROOT = Path(__file__).resolve().parents[2]
PIPELINE = "pipeline_b0b0b0b0"
HEX = "b0b0b0b0"
STAGES = list(contract.PIPELINE_STAGES)
STAGE_DAGS = dict(contract.PIPELINE_STAGE_DAGS)
FORM = {"mode": "real", "run_kind": "bootstrap", "capture_root": "raw/", "start_from": "ingestion"}
BASE = f"features_{HEX}"
TRAINING_GROUP = ("m1", "m2", "m4", "m6")


def stage_run(layer: str) -> str:
    return contract.chain_layer_run(layer, PIPELINE)


def runtime_of(loaded: dict[str, Any]) -> Any:
    return loaded["dag_runtime"]


class TaskTimeout(BaseException):
    """What Airflow raises in a task that reaches its ``execution_timeout``. It is no ``Exception`` there either, so no task makes it an error of its own."""


def run_pipeline(
    cluster: Cluster,
    start: str = "ingestion",
    run_id: str = PIPELINE,
    bind: Callable[[], None] | None = None,
    poll: int | None = None,
) -> tuple[dict[str, str], dict[str, Any], dict[str, str]]:
    """Evaluate the first DAG's tasks under the scheduler model against ``cluster``: the task states, the task results and the run state of the DAG run.
    ``bind`` is what the binding task does (the cases log it; the image scenarios' check passes the real binding). A task that still waits at its
    ``execution_timeout`` ends there, with no word on what it waited for. ``poll`` is the pause between two polls of a wait in seconds, when a case reaches
    a limit of hours in fewer polls than the runtime's own pause gives."""
    loaded = load_dag("pipeline_dag.py")
    runtime = runtime_of(loaded)
    nodes = loaded["operators"]
    params = {**FORM, "run_id": run_id, "start_from": start}
    states: dict[str, str] = {}
    results: dict[str, Any] = {}
    steps: list[str] = []
    ends = [0.0]  # when the ``execution_timeout`` of the task that runs ends it

    def sleep(seconds: float) -> None:
        cluster.sleep(seconds)
        if cluster.now >= ends[0]:
            raise TaskTimeout("the task reached its execution_timeout")

    def run_step(template: str) -> str:
        steps.append(template)
        if bind is not None:
            bind()
        cluster.log.append(("step", template, cluster.sleeps))
        return template

    def task_states(names: tuple[str, ...]) -> dict[str, str | None]:
        return {name: states.get(name) for name in names}

    patched = {"get_current_context": lambda: {"params": params}, "run_step": run_step, "task_states": task_states}
    with (
        mock.patch.object(runtime, "airflow_call", cluster),
        mock.patch.object(runtime, "CLOCK", cluster.clock),
        mock.patch.object(runtime, "SLEEP", sleep),
        mock.patch.object(runtime, "POLL_SECONDS", poll or runtime.POLL_SECONDS),
        mock.patch.object(runtime, "run_step", run_step),
        mock.patch.object(runtime, "task_states", task_states),
    ):
        for node in nodes:
            function = node.function
            if function is None:
                continue
            before = [states[item.task_id] for item in node.upstream]
            rule = node.settings.get("trigger_rule") or "all_success"
            if rule != "all_done" and any(state != "success" for state in before):
                states[node.task_id] = "upstream_failed" if any(state in ("failed", "upstream_failed") for state in before) else "skipped"
                continue
            ends[0] = cluster.now + node.settings["execution_timeout"].total_seconds()
            try:
                with mock.patch.dict(function.__globals__, patched):
                    results[node.task_id] = function()
                states[node.task_id] = "success"
            except (Exception, TaskTimeout) as error:
                results[node.task_id] = f"{type(error).__name__}: {error}"
                states[node.task_id] = "failed"
    leaves = [node.task_id for node in nodes if not any(node in other.upstream for other in nodes)]
    run_state = "failed" if any(states[leaf] in ("failed", "upstream_failed") for leaf in leaves) else "success"
    return states, results, {"run": run_state, "steps": ",".join(steps)}


def whole(cluster: Cluster, **options: Any) -> tuple[dict[str, str], dict[str, Any], dict[str, str]]:
    return run_pipeline(cluster, **options)


def first_log(cluster: Cluster, kind: str, *match: Any) -> int:
    for index, item in enumerate(cluster.log):
        if item[0] == kind and item[1 : 1 + len(match)] == match:
            return index
    return -1


OTHER_PIPELINE = "pipeline_a1a1a1a1"


def stage_conf_of(layer: str) -> dict[str, str]:
    """The settings the first DAG starts a stage's DAG with, written out here from the forms (not read from the DAG file)."""
    conf = {"run_id": stage_run(layer), "mode": "real"}
    if layer == "ingestion":
        conf |= {"run_kind": "bootstrap", "capture_root": "raw/"}
    if layer == "gold":
        conf["silver_snapshot_run"] = stage_run("silver")
    if layer == "features":
        conf["gold_snapshot_run"] = stage_run("gold")
    return conf


def seed(cluster: Cluster, layer: str, state: str, conf: Any = "right") -> tuple[str, str]:
    """A run of a stage's DAG that exists already, in ``state`` (``success``, ``failed`` or ``running``, which then ends as ``cluster`` says), started with
    ``conf`` (the settings the first DAG would use unless another value is given). Returns its key."""
    key = (STAGE_DAGS[layer], stage_run(layer))
    cluster.create(*key, "earlier", stage_conf_of(layer) if conf == "right" else conf)
    if state != "running":
        cluster.runs[key]["state"], cluster.runs[key]["left"] = state, 0
    if state == "success" and layer == "features":
        cluster.spawn(*key)
    return key


def wrong_confs(layer: str) -> dict[str, Any]:
    """Each way a run of this stage's DAG can have been started that the first DAG would not have started it: another logical run, another mode, another value
    of each other parameter of the form (the producer run of the stage before it, the ingestion form's run kind and capture root), a parameter the form of the
    first DAG does not set, a missing run ID and no settings at all."""
    right = stage_conf_of(layer)
    other = contract.chain_layer_run(layer, OTHER_PIPELINE)
    wrong: dict[str, Any] = {
        "run_id": {**right, "run_id": other},
        "mode": {**right, "mode": "fixture"},
        "run_id missing": {name: value for name, value in right.items() if name != "run_id"},
        "no settings": None,
        "extra parameter": {**right, "unexpected": "x"},
    }
    if layer == "ingestion":
        wrong |= {"run_kind": {**right, "run_kind": "monthly"}, "capture_root": {**right, "capture_root": f"ingestion_test/{stage_run('ingestion')}/"}}
    if layer in ("gold", "features"):
        producer = "silver_snapshot_run" if layer == "gold" else "gold_snapshot_run"
        before = "silver" if layer == "gold" else "gold"
        wrong[producer] = {**right, producer: contract.chain_layer_run(before, OTHER_PIPELINE)}
        wrong[f"{producer} missing"] = {name: value for name, value in right.items() if name != producer}
    return wrong


# --- the graph ---------------------------------------------------------------------------------------------------------------------------------------------


def the_pipeline_graph_has_no_skip_no_branch_and_only_the_two_exact_rules() -> None:
    loaded = load_dag("pipeline_dag.py")
    nodes = {node.task_id: node for node in loaded["operators"]}
    order = ["check_dags", "run_ingestion", "bind_code", "run_bronze", "run_silver", "run_gold", "run_features", "await_downstream", "gate"]
    require(list(nodes) == order, f"wrong tasks: {list(nodes)}")
    require(nodes["check_dags"].upstream == [], "the first task has an upstream task")
    for before, after in zip(order, order[1:], strict=False):
        require(nodes[after].upstream == [nodes[before]], f"{after} does not follow only {before}")
    rules = {name: node.settings.get("trigger_rule") or "all_success" for name, node in nodes.items()}
    require(rules.pop("gate") == "all_done" and set(rules.values()) == {"all_success"}, f"the trigger rules are {rules}: only the gate may run after a failure")
    require(all(node.settings.get("retries") == 0 for node in nodes.values()), "a task retries")
    text = (ROOT / "dags/pipeline_dag.py").read_text()
    for forbidden in ("none_failed", "NONE_FAILED", "Branch", "AirflowSkipException", "TriggerDagRunOperator", "skip_when_already_exists"):
        require(forbidden not in text, f"the first DAG file uses {forbidden}: a skipped task has rules of its own that a failure must never meet")
    settings = loaded["dag"].settings
    require(settings["dag_id"] == "pipeline_dag" == contract.PIPELINE_DAG and settings["schedule"] is None and settings["max_active_runs"] == 1, f"{settings}")
    limits = [nodes[name].settings.get("execution_timeout") for name in order if name != "gate"]
    require(all(isinstance(limit, timedelta) and limit > timedelta(0) for limit in limits), f"a task has no deadline: {limits}")
    run_limit = settings.get("dagrun_timeout")
    require(isinstance(run_limit, timedelta) and run_limit >= sum(limits, timedelta(0)), f"the run deadline does not cover its tasks: {run_limit}")


def the_pipeline_form_and_constants_match_the_contract() -> None:
    loaded = load_dag("pipeline_dag.py")
    params = loaded["dag"].settings["params"]
    require(tuple(layer for layer, _, _ in loaded["STAGES"]) == contract.PIPELINE_STAGES, "the DAG and the contract list different stages")
    require({layer: dag for layer, dag, _ in loaded["STAGES"]} == contract.PIPELINE_STAGE_DAGS, "the DAG and the contract name different stage DAGs")
    require(params["start_from"] == (("ingestion",), {"type": "string", "enum": list(contract.PIPELINE_STAGES)}), f"{params['start_from']}")
    require(params["run_id"][1]["pattern"] == f"^{contract.run_id_pattern(contract.PIPELINE_RUN)}$", f"{params['run_id']}")
    text = (ROOT / "dags/pipeline_dag.py").read_text()
    require(f'dag_id="{contract.PIPELINE_DAG}"' in text and text.count('"pipeline') == 1, "the first DAG file spells its name anywhere but its literal dag_id")
    active = contract.PIPELINE_ACTIVE_DAGS
    require(len(set(active)) == len(active) and contract.PIPELINE_DAG in active and "bronze_dag" in active, f"the activation inventory: {active}")
    shipped = {path.stem for path in (ROOT / "dags").glob("*.py")}
    require(set(active) <= shipped, f"the inventory names DAGs that are not shipped: {sorted(set(active) - shipped)}")


def the_bronze_stage_waits_as_long_as_the_bronze_dag_may_run() -> None:
    """The first DAG's wait for the bronze run and the bronze DAG's own run deadline are the contract's one value, and that value covers every task of the
    bronze DAG, so the first DAG never gives up on a bronze run that is inside its own deadline."""
    bronze = load_dag("bronze_dag.py")
    pipeline = load_dag("pipeline_dag.py")
    child = bronze["dag"].settings["dagrun_timeout"]
    wait = pipeline["STAGE_LIMITS"]["bronze"]
    require(child == wait == contract.BRONZE_RUN_LIMIT, f"the deadlines are not the contract's one value: {child}, {wait}")
    jobs = [node.settings["execution_timeout"] for node in bronze["operators"]]
    require(len(jobs) == 3 and sum(jobs, timedelta(0)) < child, f"the bronze run deadline {child} does not cover its jobs {jobs}")


def every_wait_of_the_first_dag_ends_before_its_task_is_killed() -> None:
    """Each task that waits for another DAG's run has 15 minutes more than its wait, so the wait's own message is what a run that takes too long leaves."""
    pipeline = load_dag("pipeline_dag.py")
    tasks = {node.task_id: node.settings["execution_timeout"] for node in pipeline["operators"]}
    waits = {f"run_{layer}": pipeline["STAGE_LIMITS"][layer] for layer in contract.PIPELINE_STAGES} | {"await_downstream": pipeline["ROUTES_LIMIT"]}
    short = {name: (str(wait), str(tasks[name])) for name, wait in waits.items() if tasks[name] - wait < timedelta(minutes=15)}
    require(not short, f"Airflow can end these tasks before their own wait does (wait, task): {short}")


def graph_of(loaded: dict[str, Any]) -> dict[str, graph.TaskNode]:
    """The plain graph of a DAG file built under the stand-ins: each task's upstream set and trigger rule, as ``graph_from_dag`` reads them from Airflow."""
    return {
        node.task_id: graph.TaskNode(
            frozenset(item.task_id for item in node.upstream), str(getattr(rule := node.settings.get("trigger_rule") or "all_success", "value", rule))
        )
        for node in loaded["operators"]
    }


def the_first_dags_are_graph_checked_and_the_rules_refuse_a_broken_graph() -> None:
    """The graph rules name ``pipeline_dag`` (nine tasks in one chain, the gate the only leaf and the only task that runs after a failure) and ``bronze_dag``
    (the stage job, the inventory job, then the load job, which is the only leaf), accept the shipped files and refuse each way of breaking either graph."""
    order = ["check_dags", "run_ingestion", "bind_code", "run_bronze", "run_silver", "run_gold", "run_features", "await_downstream", "gate"]
    for dag_id, tasks in ((contract.PIPELINE_DAG, order), ("bronze_dag", ["bronze_stage", "source_objects", "bronze_load"])):
        require(dag_id in graph.GRAPH_DAGS, f"{dag_id} is not graph-checked: {graph.GRAPH_DAGS}")
        reference = graph.reference_graph(dag_id)
        require(list(reference) == tasks, f"the reference graph of {dag_id} holds {list(reference)}")
        require(graph.validate_transform_graph(reference, dag_id) == [], f"the reference graph of {dag_id} is refused")
        shipped = graph_of(load_dag(f"{dag_id}.py"))
        require(
            graph.validate_transform_graph(shipped, dag_id) == [],
            f"the shipped {dag_id} breaks the graph rules: {graph.validate_transform_graph(shipped, dag_id)}",
        )
        require(shipped == reference, f"the shipped {dag_id} and its reference graph differ")

        def rules(broken: dict[str, graph.TaskNode], dag_id: str = dag_id) -> set[str]:
            return {violation.rule for violation in graph.validate_transform_graph(broken, dag_id)}

        require("missing_task" in rules({name: node for name, node in reference.items() if name != tasks[0]}), f"{dag_id} without {tasks[0]} was accepted")
        require("unexpected_task" in rules({**reference, "extra": graph.TaskNode(frozenset({tasks[-1]}))}), f"{dag_id} with an extra task was accepted")
        require("leaf" in rules({**reference, "tail": graph.TaskNode(frozenset({tasks[-1]}))}), f"{dag_id} with a tail task was accepted")
        require(
            "upstream" in rules({**reference, tasks[-1]: graph.TaskNode(frozenset({tasks[-3]} if len(tasks) > 2 else ()), reference[tasks[-1]].trigger_rule)}),
            f"{dag_id} with a skipped edge was accepted",
        )
        require("cycle" in rules({**reference, tasks[0]: graph.TaskNode(frozenset({tasks[-1]}))}), f"{dag_id} with a cycle was accepted")
    reference = graph.reference_graph(contract.PIPELINE_DAG)

    def pipeline_rules(broken: dict[str, graph.TaskNode]) -> set[str]:
        return {violation.rule for violation in graph.validate_transform_graph(broken, contract.PIPELINE_DAG)}

    require(
        "trigger_rule" in pipeline_rules({**reference, "gate": graph.TaskNode(reference["gate"].upstream, "all_success")}),
        "a gate that stops after a failure was accepted",
    )
    for name in order[:-1]:
        require(
            "trigger_rule" in pipeline_rules({**reference, name: graph.TaskNode(reference[name].upstream, "none_failed")}),
            f"{name} under none_failed was accepted: a stage must never run after a failed one",
        )
        require(
            "trigger_rule" in pipeline_rules({**reference, name: graph.TaskNode(reference[name].upstream, "all_done")}), f"{name} under all_done was accepted"
        )
    require(
        "upstream"
        in pipeline_rules(
            {**reference, "bind_code": graph.TaskNode(frozenset({"check_dags"}), "all_success"), "run_ingestion": graph.TaskNode(frozenset({"bind_code"}))}
        ),
        "the code binding before ingestion was accepted",
    )
    bronze = graph.reference_graph("bronze_dag")
    require(
        "upstream"
        in {
            violation.rule for violation in graph.validate_transform_graph({**bronze, "bronze_stage": graph.TaskNode(frozenset({"bronze_load"}))}, "bronze_dag")
        },
        "bronze jobs in the reverse order were accepted",
    )


# --- stage selection and the join --------------------------------------------------------------------------------------------------------------------------


def a_whole_run_creates_stages_in_order_and_binds_before_bronze() -> None:
    cluster = Cluster()
    states, results, summary = whole(cluster)
    require(summary["run"] == "success" and set(states.values()) == {"success"}, f"a whole run did not pass: {states} {results}")
    require(cluster.created_by("api") == [(STAGE_DAGS[layer], stage_run(layer)) for layer in STAGES], f"the stages created were {cluster.created_by('api')}")
    for before, after in zip(STAGES, STAGES[1:], strict=False):
        ended = first_log(cluster, "end", STAGE_DAGS[before], stage_run(before), "success")
        created = first_log(cluster, "create", STAGE_DAGS[after], stage_run(after))
        require(0 <= ended < created, f"{after} was created before {before} ended: {cluster.log}")
    bound, bronze = first_log(cluster, "step", "bind_code"), first_log(cluster, "create", "bronze_dag", stage_run("bronze"))
    ingestion = first_log(cluster, "end", "ingestion_dag", stage_run("ingestion"), "success")
    require(
        ingestion < bound < bronze and summary["steps"] == "bind_code", f"the binding ran at {bound}, ingestion ended at {ingestion}, bronze began at {bronze}"
    )
    conf = {item[1]: cluster.runs[(item[1], item[2])]["conf"] for item in cluster.log if item[0] == "create" and item[3] == "api"}
    require(
        conf["ingestion_dag"] == {"run_id": stage_run("ingestion"), "mode": "real", "run_kind": "bootstrap", "capture_root": "raw/"}
        and conf["bronze_dag"] == {"run_id": stage_run("bronze"), "mode": "real"}
        and conf["silver_transform_dag"] == {"run_id": stage_run("silver"), "mode": "real"}
        and conf["gold_transform_dag"] == {"run_id": stage_run("gold"), "mode": "real", "silver_snapshot_run": stage_run("silver")}
        and conf["features_base_dag"] == {"run_id": stage_run("features"), "mode": "real", "gold_snapshot_run": stage_run("gold")},
        f"a stage got the wrong settings: {conf}",
    )


def each_start_runs_exactly_the_selected_stages_and_binds_first() -> None:
    for index, start in enumerate(STAGES):
        cluster = Cluster()
        states, results, summary = whole(cluster, start=start)
        require(summary["run"] == "success" and set(states.values()) == {"success"}, f"start {start}: {states} {results}")
        selected = STAGES[index:]
        require(
            cluster.created_by("api") == [(STAGE_DAGS[layer], stage_run(layer)) for layer in selected], f"start {start}: created {cluster.created_by('api')}"
        )
        for layer in STAGES[:index]:
            require(
                "not run" in str(results[f"run_{layer}"]) and not any(item[1] == STAGE_DAGS[layer] for item in cluster.log if item[0] == "create"),
                f"start {start}: {layer} ran",
            )
        require(summary["steps"] == "bind_code", f"start {start}: the binding ran {summary['steps']!r}")
        bound = first_log(cluster, "step", "bind_code")
        first_child = first_log(
            cluster, "create", STAGE_DAGS[selected[0] if start != "ingestion" else "bronze"], stage_run(selected[0] if start != "ingestion" else "bronze")
        )
        require(0 <= bound < first_child, f"start {start}: the binding ran at {bound}, after the first selected stage began at {first_child}")
    refused = Cluster()
    for bad in ("metadata", "training", "", "Silver", "none"):
        states, results, _ = whole(refused, start=bad)
        require(
            states["check_dags"] == "failed" and "start_from" in str(results["check_dags"]) and states["run_ingestion"] == "upstream_failed",
            f"{bad!r}: {states} {results}",
        )
    require(not refused.created_by("api") and not refused.created_by("dag"), "an invalid start created a run")


def a_failed_stage_stops_the_run_and_no_later_child_exists() -> None:
    for index, layer in enumerate(STAGES):
        cluster = Cluster()
        cluster.failing.add((STAGE_DAGS[layer], stage_run(layer)))
        states, results, summary = whole(cluster)
        require(summary["run"] == "failed" and states[f"run_{layer}"] == "failed" and "failed" in str(results[f"run_{layer}"]), f"{layer}: {states} {results}")
        later = [*(["bind_code"] if index == 0 else []), *(f"run_{item}" for item in STAGES[index + 1 :]), "await_downstream"]
        for name in later:
            require(states[name] == "upstream_failed", f"{layer} failed and {name} is {states[name]}")
        require(index == 0 or states["bind_code"] == "success", f"{layer} failed and the binding is {states['bind_code']}")
        require(states["gate"] == "failed" and "run_" in str(results["gate"]), f"{layer} failed and the gate {states['gate']}: {results['gate']}")
        created = {dag for dag, _ in cluster.created_by("api")}
        require(created == {STAGE_DAGS[item] for item in STAGES[: index + 1]}, f"{layer} failed and the stages created were {sorted(created)}")
        require(not cluster.created_by("dag") or layer != "features", f"{layer} failed and runs were created after it: {cluster.created_by('dag')}")


def an_existing_child_is_joined_by_its_real_outcome_and_never_recreated() -> None:
    """The run starts at the stage whose child exists, so no earlier wait can end that child: a success is adopted, a running child is waited for until it
    ends (and the next stage begins only after that end), a failed child fails the stage and nothing after it is created."""
    for index, layer in enumerate(STAGES):
        later = {STAGE_DAGS[item] for item in STAGES[index + 1 :]}
        for existing in ("success", "running", "failed"):
            cluster = Cluster()
            key = seed(cluster, layer, existing)
            if existing == "failed":
                cluster.failing.add(key)
            states, results, summary = whole(cluster, start=layer)
            require(key not in set(cluster.created_by("api")), f"{layer}/{existing}: the existing child was created again")
            require(("POST", f"/api/v2/dags/{key[0]}/dagRuns") not in cluster.calls, f"{layer}/{existing}: the parent asked to create the run that exists")
            if existing == "failed":
                require(
                    summary["run"] == "failed" and states[f"run_{layer}"] == "failed" and "failed" in str(results[f"run_{layer}"]),
                    f"{layer}/failed: {states} {results}",
                )
                require(not later & {dag for dag, _ in cluster.created_by("api")}, f"{layer}/failed: a later child was created")
                again, _, after = whole(cluster, start=layer)
                require(
                    after["run"] == "failed" and again[f"run_{layer}"] == "failed" and not (later & {dag for dag, _ in cluster.created_by("api")}),
                    f"{layer}/failed: a repeat passed or started a later child",
                )
            else:
                require(summary["run"] == "success" and set(states.values()) == {"success"}, f"{layer}/{existing}: {states} {results}")
            if existing == "running":
                ended = first_log(cluster, "end", *key, "success")
                require(cluster.sleeps > 0 and ended >= 0, f"{layer}/running: the parent did not wait for the running child: {cluster.log}")
                if index + 1 < len(STAGES):
                    following = STAGES[index + 1]
                    created = first_log(cluster, "create", STAGE_DAGS[following], stage_run(following))
                    require(ended < created, f"{layer}/running: {following} was created before the running child ended: {cluster.log}")


def a_running_child_that_ends_failed_stops_the_run_before_the_next_stage() -> None:
    """The case that the wait for a running child has to pass: the child is running when the stage task first reads it and ends failed later, so a join that
    returns at the first read goes on to create the next stage and passes."""
    for index, layer in enumerate(STAGES):
        cluster = Cluster()
        key = seed(cluster, layer, "running")
        cluster.failing.add(key)
        states, results, summary = whole(cluster, start=layer)
        require(
            summary["run"] == "failed" and states[f"run_{layer}"] == "failed" and "failed" in str(results[f"run_{layer}"]),
            f"{layer}: a running child that failed did not fail the stage: {states} {results}",
        )
        require(cluster.runs[key]["state"] == "failed" and first_log(cluster, "end", *key, "failed") >= 0, f"{layer}: the child did not end failed")
        require(not cluster.created_by("api"), f"{layer}: a stage was created after a child that failed: {cluster.created_by('api')}")
        require(states["gate"] == "failed" and all(states[f"run_{item}"] == "upstream_failed" for item in STAGES[index + 1 :]), f"{layer}: {states}")


def an_existing_child_started_with_another_configuration_is_refused_by_name() -> None:
    """A run that exists under the stage's run ID is adopted only when it was started with the settings the first DAG would start it with. Each wrong
    configuration, for each stage and each state the child is in, fails the stage task with a message that names the DAG, the run and the parameter and gives
    no value, neither the found one nor the expected one, before any wait, creates no run and leaves the child as it was."""
    for index, layer in enumerate(STAGES):
        for existing in ("success", "running", "failed"):
            for name, conf in wrong_confs(layer).items():
                cluster = Cluster()
                key = seed(cluster, layer, existing, conf)
                before = dict(cluster.runs[key])
                states, results, summary = whole(cluster, start=layer)
                where = f"{layer}/{existing}/{name}"
                message = str(results[f"run_{layer}"])
                require(summary["run"] == "failed" and states[f"run_{layer}"] == "failed", f"{where}: the run was not refused: {states} {message}")
                required = [item for item in sorted(stage_conf_of(layer)) if item not in contract.DAG_PARAM_DEFAULTS[STAGE_DAGS[layer]]]
                problem = {
                    "no settings": "; ".join(f"{item}: missing" for item in required),
                    "extra parameter": "a parameter that the pipeline does not set",
                }.get(name, f"{name.removesuffix(' missing')}: {'missing' if name.endswith(' missing') else 'another value'}")
                require(
                    key[0] in message and key[1] in message and message.endswith(f"so it is not reused: {problem}") and "unexpected" not in message,
                    f"{where}: the refusal does not name the child and exactly {problem!r}: {message}",
                )
                require(cluster.runs[key] == before and cluster.sleeps == 0, f"{where}: the refused child was changed or waited for")
                require(not cluster.created_by("api"), f"{where}: a run was created after the refusal: {cluster.created_by('api')}")
                require(
                    states["gate"] == "failed" and all(states[f"run_{item}"] == "upstream_failed" for item in STAGES[index + 1 :]),
                    f"{where}: the chain went on: {states}",
                )


def a_child_started_by_hand_with_the_defaults_left_out_is_adopted() -> None:
    """A run started in the Airflow form names only what differs from the defaults, and Airflow stores what was named: such a run is the same run."""
    for layer in STAGES:
        required = {name: value for name, value in stage_conf_of(layer).items() if name not in contract.DAG_PARAM_DEFAULTS[STAGE_DAGS[layer]]}
        cluster = Cluster()
        seed(cluster, layer, "success", required)
        states, results, summary = whole(cluster, start=layer)
        require(summary["run"] == "success" and set(states.values()) == {"success"}, f"{layer}: a run with the defaults left out was refused: {results}")


def the_defaults_table_is_the_forms_and_every_stage_parameter_is_set() -> None:
    """``DAG_PARAM_DEFAULTS`` holds exactly the defaults that each DAG file's form declares (read from the files), and the settings the first DAG gives each
    stage's DAG name exactly the parameters of that DAG's form: no parameter the child's behaviour depends on is left to a default or to chance."""
    for dag_id, defaults in contract.DAG_PARAM_DEFAULTS.items():
        form = load_dag(f"{dag_id}.py")["dag"].settings["params"]
        declared = {name: call[0][0] for name, call in form.items() if call[0]}
        require(declared == defaults, f"{dag_id}: the form declares the defaults {declared}, the table holds {defaults}")
    shipped = {path.stem for path in (ROOT / "dags").glob("*.py")}
    unlisted = shipped - set(contract.DAG_PARAM_DEFAULTS)
    require(
        unlisted == {"drift_live_check_dag", "model_promotion_dag", "serving_deploy_dag", "ingestion_retry_dag"},
        f"DAG files with no defaults: {sorted(unlisted)}",
    )
    for layer in STAGES:
        form = load_dag(f"{STAGE_DAGS[layer]}.py")["dag"].settings["params"]
        require(set(form) == set(stage_conf_of(layer)), f"{layer}: the form names {sorted(form)}, the first DAG sets {sorted(stage_conf_of(layer))}")
    cluster = Cluster()
    whole(cluster)
    for layer in STAGES:
        sent = cluster.runs[(STAGE_DAGS[layer], stage_run(layer))]["conf"]
        require(sent == stage_conf_of(layer), f"{layer}: the first DAG started the stage with {sent}, not {stage_conf_of(layer)}")


def a_repeated_run_of_finished_children_creates_nothing_new() -> None:
    cluster = Cluster()
    whole(cluster)
    created = len(cluster.log)
    states, _, summary = whole(cluster)
    require(summary["run"] == "success" and set(states.values()) == {"success"}, f"a repeat of a finished run: {states}")
    require(not [item for item in cluster.log[created:] if item[0] == "create"], "a repeat of a finished run created a run")


# --- the routes after the features base --------------------------------------------------------------------------------------------------------------------


def the_pipeline_waits_for_every_model_route_before_it_ends() -> None:
    cluster = Cluster()
    cluster.slow[
        ("training_dag", contract.model_training_run_id(contract.model_drift_run_id(contract.model_features_run_id(stage_run("features"), "m4")), "m4"))
    ] = 9
    states, results, summary = whole(cluster)
    require(summary["run"] == "success" and set(states.values()) == {"success"}, f"{states} {results}")
    base = stage_run("features")
    for model in contract.MODELS:
        features = contract.model_features_run_id(base, model)
        drift = contract.model_drift_run_id(features)
        expected = [(DAG_OF_MODEL[model], features), ("drift_monitoring_dag", drift)]
        training = contract.model_training_run_id(drift, model)
        expected.append(("training_dag", training))
        if model in contract.RESEARCH_MODELS:
            expected.append(("research_dag", contract.research_dag_run_id(training)))
        for dag, run in expected:
            require(cluster.runs[(dag, run)]["state"] == "success", f"{model}: {dag} {run} is {cluster.runs.get((dag, run))}")
    last_end = max(index for index, item in enumerate(cluster.log) if item[0] == "end")
    require(results["await_downstream"] and first_log(cluster, "end", "research_dag") >= 0, "the route has no research end")
    parent_done = len(cluster.log)
    require(last_end < parent_done and all(run["state"] == "success" for run in cluster.runs.values()), "a child run is still open when the pipeline ended")
    require(
        not any(dag == "metadata_ingest_dag" for dag, _ in cluster.runs) and not any("metadata_ingest_dag" in path for _, path in cluster.calls),
        "the pipeline read or waited for the catalog",
    )
    require(results["gate"] == "accepted", f"the gate result is {results['gate']}")


def render_template(value: Any, params: dict[str, str]) -> Any:
    """A task setting of a DAG file with its Jinja expressions evaluated for ``params``: the three forms the DAG files use (``params.name`` and the two run ID
    functions of the contract)."""
    if not isinstance(value, str) or "{{" not in value:
        return value
    inner = re.fullmatch(r"\{\{ (.+) \}\}", value)
    if inner is None:
        raise AssertionError(f"a template with more than one expression: {value}")
    text = inner.group(1)
    if text.startswith("params."):
        return params[text.removeprefix("params.")]
    call = re.fullmatch(r"(model_features_run_id|model_drift_run_id)\(params\.run_id(?:, '(m[1-6])')?\)", text)
    if call is None:
        raise AssertionError(f"an expression the case cannot evaluate: {text}")
    if call.group(1) == "model_features_run_id":
        return contract.model_features_run_id(params["run_id"], call.group(2))
    return contract.model_drift_run_id(params["run_id"])


def the_route_settings_are_what_the_dags_send() -> None:
    """``training_contract.route_run_conf`` names the settings of each run of a model's route. It is held to the DAG files here: the base DAG's trigger of each
    model's features run, each model DAG's trigger of its drift run, the drift DAG's request for the training run and the research request of the contract."""
    base = stage_run("features")
    loaded = load_dag("features_base_dag.py")
    triggers = [node for node in loaded["operators"] if node.settings.get("trigger_dag_id")]
    require({node.settings["trigger_dag_id"] for node in triggers} == set(contract.FEATURE_DAGS), "the base DAG does not trigger each model's features DAG")
    for node in triggers:
        model = contract.FEATURE_DAGS[node.settings["trigger_dag_id"]]
        sent = {name: render_template(value, {"run_id": base, "mode": "real"}) for name, value in node.settings["conf"].items()}
        require(sent == contract.route_run_conf("features", base, model)[0], f"{model}: the base DAG sends {sent}")
        require(render_template(node.settings["trigger_run_id"], {"run_id": base}) == sent["run_id"], f"{model}: the trigger run ID is not the run's")
    for dag_id, model in contract.FEATURE_DAGS.items():
        features = contract.model_features_run_id(base, model)
        (node,) = [item for item in load_dag(f"{dag_id}.py")["operators"] if item.settings.get("trigger_dag_id")]
        sent = {name: render_template(value, {"run_id": features, "mode": "real"}) for name, value in node.settings["conf"].items()}
        require(sent == contract.route_run_conf("drift", base, model)[0], f"{model}: its features DAG sends {sent}")
    drift_dag = load_dag("drift_monitoring_dag.py")
    for model in contract.MODELS:
        features = contract.model_features_run_id(base, model)
        drift = contract.model_drift_run_id(features)
        types = ["HAI_1", "HAI_3"]
        (request,) = drift_dag["training_requests"](drift, "aws", model, features, types)
        fixed, free = contract.route_run_conf("training", base, model)
        require(request["conf"] == {**fixed, "hai_types": types} and free == ("hai_types",), f"{model}: the drift DAG requests {request['conf']}")
        if model in contract.RESEARCH_MODELS:
            (research,) = contract.research_requests(model, request["trigger_run_id"], base, "primary", contract.HAI_TYPES, "aws")
            fixed, free = contract.route_run_conf("research", base, model)
            sent = {**contract.DAG_PARAM_DEFAULTS["research_dag"], **research["conf"]}  # attempt 1 is left out of a request: the form's default is what runs
            require(all(sent[name] == value for name, value in fixed.items()), f"{model}: the research request sends {research['conf']}")
            require(set(research["conf"]) == (set(fixed) | set(free)) - {"research_attempt"}, f"{model}: the research request sets {sorted(research['conf'])}")
            require(free == ("hai_types",), f"{model}: the research settings the first DAG does not compare are {free}")


# The model whose run of each route step proves the settings check. m3 trains alone, so its decision does not refuse a training run that exists.
SETTINGS_MODEL = {"features": "m1", "drift": "m1", "training": "m3", "research": "m1"}


def names_only(message: str, setting: str, *absent: str) -> bool:
    """Whether a route's refusal names ``setting`` once and ends there, so it gives no value, neither the found one nor the expected one, and the whole message
    holds none of the ``absent`` texts."""
    named = any(part.endswith(f"was started with other settings than its route's: {setting}") for part in message.split("; "))
    return named and message.count(setting) == 1 and not any(text in message for text in ("expected", "found", *absent))


def a_route_run_started_with_other_settings_fails_the_pipeline_naming_it() -> None:
    """The first DAG waits for each model's route runs, so it reads them as it reads a stage: a run of a route that exists under the right ID but was started
    with another value of a setting that the base run and the model fix (the run it reads, the MLflow lane, the trigger, the base run) ends that route failed,
    naming the step and the setting and no value, after every other route ended. The types come from data: a run that holds the types the drift run
    asked for passes. A training run is checked on m3, whose training no decision reserves, so the trigger finds the run that exists."""
    base = stage_run("features")
    wrong = {
        "features": ("base_snapshot_run", contract.chain_layer_run("features", OTHER_PIPELINE)),
        "drift": ("mlflow", "local"),
        "training": ("trigger", "manual"),
        "research": ("base_run", contract.chain_layer_run("features", OTHER_PIPELINE)),
    }
    for step, (name, value) in wrong.items():
        model = SETTINGS_MODEL[step]
        keys = route_of(model)
        cluster = Cluster()
        fixed, _ = contract.route_run_conf(step, base, model)
        cluster.create(*keys[step], "earlier", {**fixed, name: value})
        states, results, summary = whole(cluster, start="features")
        message = str(results["await_downstream"])
        require(
            summary["run"] == "failed" and states["await_downstream"] == "failed" and states["gate"] == "failed",
            f"{step}: the route run was reused: {states} {message}",
        )
        require(
            f"{model} {step}" in message and keys[step][1] in message and names_only(message, f"{name}: another value", value),
            f"{step}: the refusal names too little or a value: {message}",
        )
        others = [item for item in contract.MODELS if item != model]
        require(
            all(cluster.runs[(DAG_OF_MODEL[item], contract.model_features_run_id(base, item))]["state"] == "success" for item in others),
            f"{step}: the other routes were not followed to their end",
        )
    types = ["HAI_1"]
    for step, free in (
        ("training", {"hai_types": types}),
        ("research", {"hai_types": types}),
        ("research", {"hai_types": types, "research_attempt": 1}),
    ):
        model, keys = "m1", route_of("m1")
        cluster = Cluster()
        cluster.trained_types = types  # what the base trains, which the run that exists already holds
        fixed, _ = contract.route_run_conf(step, base, model)
        cluster.create(*keys[step], "earlier", {**fixed, **free})
        if step == "training":
            reserved_earlier(cluster, keys[step], {**fixed, **free})
        states, results, summary = whole(cluster, start="features")
        require(summary["run"] == "success", f"{step}: a setting the DAG takes from data stopped the run: {states} {results}")


PROVIDER_LINEAGE_CONF = {
    "parentRunId": "0198f3a2-6b1c-7d4e-9a10-2c5b8e7f4d31",
    "parentJobName": "features_base_dag.trigger_m1",
    "parentJobNamespace": "hai-prediction-aws",
    "rootParentRunId": "0198f3a2-1111-7222-8333-444455556666",
    "rootParentJobName": "features_base_dag",
    "rootParentJobNamespace": "hai-prediction-aws",
}


def a_route_run_with_the_lineage_providers_parent_facets_is_followed_and_every_other_setting_stays_checked() -> None:
    """When OpenLineage is active, a trigger task can add its parent-run facets under the setting ``openlineage`` to the run it starts
    (apache-airflow-providers-standard 1.21.0, ``TriggerDagRunOperator``: ``openlineage_inject_parent_info`` is on by default). A live pipeline run failed
    all six routes on that setting. A route run that carries it is followed to its end, as the same run without it would be. Any other setting
    the route does not name, and a wrong value of a setting it names, still fail the route naming it, with or without the facets."""
    base = stage_run("features")
    for step, model in SETTINGS_MODEL.items():
        keys = route_of(model)
        fixed, _ = contract.route_run_conf(step, base, model)
        cluster = Cluster()
        cluster.create(*keys[step], "earlier", {**fixed, "openlineage": PROVIDER_LINEAGE_CONF})
        states, results, summary = whole(cluster, start="features")
        require(summary["run"] == "success", f"{step}: a route run with the provider's lineage setting failed the pipeline: {states} {results}")
        for name, value in (("extra_setting", "supplied_value_7f3a"), ("lineage", PROVIDER_LINEAGE_CONF)):
            cluster = Cluster()
            cluster.create(*keys[step], "earlier", {**fixed, "openlineage": PROVIDER_LINEAGE_CONF, name: value})
            states, results, summary = whole(cluster, start="features")
            message = str(results["await_downstream"])
            require(
                summary["run"] == "failed"
                and f"{model} {step}" in message
                and names_only(message, "a parameter that the pipeline does not set", "extra_setting", str(value)),
                f"{step}: another setting beside the lineage setting was not refused: {states} {message}",
            )
        wrong = {"features": "base_snapshot_run", "drift": "mlflow", "training": "trigger", "research": "base_run"}[step]
        cluster = Cluster()
        cluster.create(*keys[step], "earlier", {**fixed, "openlineage": PROVIDER_LINEAGE_CONF, wrong: "other-value"})
        states, results, summary = whole(cluster, start="features")
        message = str(results["await_downstream"])
        require(
            summary["run"] == "failed" and f"{model} {step}" in message and names_only(message, f"{wrong}: another value", "other-value", "does not set"),
            f"{step}: a wrong value beside the lineage setting was not refused by name: {states} {message}",
        )
    runtime = runtime_of(load_dag("pipeline_dag.py"))
    stage = stage_conf_of("gold")
    require(
        runtime.conf_problem(stage, {**stage, "openlineage": PROVIDER_LINEAGE_CONF}) is None,
        "a stage run with the lineage setting differs from the stage's settings",
    )
    require(runtime.conf_problem(stage, {**stage, "openlineage": "x"}) is None, "the content of the lineage setting is compared")
    require(
        runtime.conf_problem(stage, {**stage, "Openlineage": "x"}) is not None,
        "a setting whose name only resembles the lineage setting was left out of the check",
    )


def route_of(model: str = "m1") -> dict[str, tuple[str, str]]:
    """The run of each step of one model's route after the features base of the whole pipeline run: its DAG and its run ID."""
    base = stage_run("features")
    features = contract.model_features_run_id(base, model)
    drift = contract.model_drift_run_id(features)
    training = contract.model_training_run_id(drift, model)
    return {
        "features": (DAG_OF_MODEL[model], features),
        "drift": ("drift_monitoring_dag", drift),
        "training": ("training_dag", training),
        "research": ("research_dag", contract.research_dag_run_id(training)),
    }


TRIGGER_OF = {"training": ("drift", "trigger_training"), "research": ("training", "trigger_research")}


def child_conf(step: str, model: str = "m1") -> dict[str, Any]:
    """The settings the DAG before a route step sends with its trigger (the form's types included), as a child that the trigger made would hold them."""
    base = stage_run("features")
    if step == "training":
        fixed, _ = contract.route_run_conf("training", base, model)
        return {**fixed, "hai_types": list(contract.HAI_TYPES)}
    (request,) = contract.research_requests(model, route_of(model)["training"][1], base, "primary", contract.HAI_TYPES, "aws")
    return dict(request["conf"])


def duplicate_child(
    cluster: Cluster, step: str, state: str, conf: dict[str, Any] | None = None, ticks: int | None = None, model: str = "m1"
) -> tuple[str, str]:
    """A training or research run of ``model`` that exists before the DAG before it tries to trigger it, so that the trigger finds a duplicate. ``state`` is
    ``failed``, or ``running`` (it then ends as ``cluster`` says after ``ticks`` polls). A failed training run failed after its launch, so the launch store
    holds its claim with its settings. A training run of the group was reserved for its settings by the earlier decision that started it."""
    key = route_of(model)[step]
    if ticks is not None:
        cluster.slow[key] = ticks
    settings = child_conf(step, model) if conf is None else conf
    cluster.create(*key, "earlier", settings)
    if step == "training":
        reserved_earlier(cluster, key, settings)
    if state == "failed":
        cluster.runs[key]["state"], cluster.runs[key]["left"] = "failed", 0
        if step == "training":
            cluster.claims[key[1]] = dict(settings)
    return key


def require_duplicate_untouched(cluster: Cluster, step: str, key: tuple[str, str], conf: dict[str, Any], label: str, model: str = "m1") -> None:
    """The instance of the trigger task before the step that found the child there ended skipped (a duplicate: one mapped instance with a map index of 0 or
    more, not a trigger that mapped no request), and the child was neither created again nor reset. The drift run of m1, whose check is the last one that the
    four and m3 need, asks for their five training runs, so only the instance of ``model`` is skipped."""
    task = TRIGGER_OF[step][1]
    dag, run = route_of("m1" if step == "training" else model)[TRIGGER_OF[step][0]]
    states = ["skipped" if item == model else "success" for item in (*TRAINING_GROUP, "m3")] if step == "training" else ["skipped"]
    require(cluster.task_states[(dag, run, task)] == states and (dag, run, task) not in cluster.unmapped, f"{label}: the trigger was not a duplicate")
    require(
        sum(1 for item in cluster.log if item[0] == "create" and item[1:3] == key) == 1 and cluster.runs[key]["conf"] == conf,
        f"{label}: the child was created again or changed",
    )


def each_step(check: Callable[[str], None]) -> None:
    """Run ``check`` for the training step and the research step, and fail with what each one found, so that neither step hides the other's failure."""
    problems = []
    for step in ("training", "research"):
        try:
            check(step)
        except AssertionError as error:
            problems.append(str(error)[:400])
    require(not problems, " | ".join(problems))


def a_skipped_duplicate_trigger_of_a_failed_child_fails_its_route() -> None:
    """A trigger that finds its child run already there ends skipped, as a trigger that has no request does. The pipeline tells them apart: a duplicate is
    followed to the child, and a child that failed fails its route (and so the pipeline) after every route ended, naming the model, the step and the run."""

    def check(step: str) -> None:
        cluster = Cluster()
        key = duplicate_child(cluster, step, "failed")
        states, results, summary = whole(cluster, start="features")
        message = str(results["await_downstream"])
        require(
            summary["run"] == "failed" and states["await_downstream"] == "failed" and states["gate"] == "failed",
            f"{step}: the pipeline passed over a failed child: {states} {message}",
        )
        require(f"m1 {step}" in message and key[1] in message and "failed" in message, f"{step}: the failure names too little: {message}")
        require_duplicate_untouched(cluster, step, key, child_conf(step), step)
        others = [item for item in contract.MODELS if item != "m1"]
        require(
            all(cluster.runs[(DAG_OF_MODEL[item], contract.model_features_run_id(stage_run("features"), item))]["state"] == "success" for item in others),
            f"{step}: the other routes were not followed to their end",
        )

    each_step(check)


def a_skipped_duplicate_trigger_of_a_running_child_waits_for_its_end() -> None:
    """A child that is still running when the DAG before it finds it is waited for: the pipeline succeeds only after the child succeeded and fails when it
    ends failed. A child that never ends fails the routes' wait at its limit (30 hours of polls), and the child is left as it is."""

    def check(step: str) -> None:
        cluster = Cluster()
        key = duplicate_child(cluster, step, "running", ticks=40)
        states, results, summary = whole(cluster, start="features")
        require(summary["run"] == "success" and set(states.values()) == {"success"}, f"{step}: the wait for a running child failed: {states} {results}")
        require(cluster.runs[key]["state"] == "success", f"{step}: the pipeline ended while its child was {cluster.runs[key]['state']}")
        require(first_log(cluster, "end", *key) >= 0 and cluster.sleeps >= 40, f"{step}: the pipeline did not wait for the child")
        require_duplicate_untouched(cluster, step, key, child_conf(step), step)

        cluster = Cluster()
        cluster.failing.add(route_of()[step])
        key = duplicate_child(cluster, step, "running", ticks=40)
        states, results, summary = whole(cluster, start="features")
        message = str(results["await_downstream"])
        require(summary["run"] == "failed" and states["await_downstream"] == "failed", f"{step}: a running child that failed passed: {states} {message}")
        require(f"m1 {step}" in message and key[1] in message and "failed" in message, f"{step}: the failure names too little: {message}")
        require(not [item for item in cluster.runs.values() if item["state"] in ("queued", "running")], f"{step}: the pipeline ended with an open run")

        cluster = Cluster()
        key = duplicate_child(cluster, step, "running", ticks=10**6)
        states, results, summary = whole(cluster, start="features")
        message = str(results["await_downstream"])
        require(summary["run"] == "failed" and states["await_downstream"] == "failed", f"{step}: a child that never ends passed: {states} {message}")
        require("still running after" in message and f"m1 ({step} run {key[1]}" in message, f"{step}: the wait failure names too little: {message}")
        require(cluster.now >= 30 * 3600 and cluster.runs[key]["state"] == "running", f"{step}: the wait ended before its limit or the child changed")
        require_duplicate_untouched(cluster, step, key, child_conf(step), step)

    each_step(check)


def a_duplicate_trigger_of_a_child_with_other_settings_fails_its_route() -> None:
    """The check of a route run's settings holds for a child that the trigger found instead of created: a training run of another trigger (m3, whose
    launch no decision reserves) and a research run of another base run fail their route naming the step and the setting and no value, and are not
    reused, reset or created again. A group model's training run that an earlier decision reserved with the same scope and that runs with another trigger is
    kept by the decision's trigger, and its route fails naming the setting the same way."""
    other = contract.chain_layer_run("features", OTHER_PIPELINE)
    wrong = {"training": ("trigger", "manual"), "research": ("base_run", other)}

    def check(step: str) -> None:
        name, value = wrong[step]
        model = SETTINGS_MODEL[step]
        cluster = Cluster()
        conf = {**child_conf(step, model), name: value}
        key = duplicate_child(cluster, step, "failed" if step == "research" else "running", conf, model=model)
        states, results, summary = whole(cluster, start="features")
        message = str(results["await_downstream"])
        require(
            summary["run"] == "failed" and states["await_downstream"] == "failed" and states["gate"] == "failed",
            f"{step}: the child with other settings was reused: {states} {message}",
        )
        require(
            f"{model} {step}" in message and key[1] in message and names_only(message, f"{name}: another value", value),
            f"{step}: the refusal names too little or a value: {message}",
        )
        require_duplicate_untouched(cluster, step, key, conf, step, model)
        if step == "research":
            return
        cluster = Cluster()
        conf = {**child_conf(step), name: value}
        key = duplicate_child(cluster, step, "running", conf)
        states, results, summary = whole(cluster, start="features")
        message = str(results["await_downstream"])
        drift = route_of()["drift"]
        require(summary["run"] == "failed" and states["gate"] == "failed", f"m1: the pipeline passed: {states} {message}")
        require(cluster.task_states[(*drift, "trigger_training")][0] == "skipped", f"m1: the trigger did not find the run there: {cluster.task_states}")
        require(cluster.runs[key]["conf"] == conf and {training_key(item) for item in ("m2", "m4", "m6")} <= set(cluster.runs), f"m1: {sorted(cluster.runs)}")
        require(
            f"m1 {step}" in message and key[1] in message and names_only(message, f"{name}: another value", value),
            f"m1: the route failure does not name the setting of the run it found: {message}",
        )

    each_step(check)


def a_research_run_with_another_population_lane_or_attempt_is_refused() -> None:
    """The population, the MLflow lane and the attempt of a research run are fixed by the training route and the request (``primary``, ``aws``, attempt 1,
    which a form leaves out), so a research run that exists with another value of one fails its route by name. Only the types are the DAG's own choice."""
    problems = []
    for name, value in (("population", "sensitivity"), ("mlflow", "local"), ("research_attempt", 2)):
        cluster = Cluster()
        key = duplicate_child(cluster, "research", "running", {**child_conf("research"), name: value})
        states, results, summary = whole(cluster, start="features")
        message = str(results["await_downstream"])
        if summary["run"] != "failed" or states["await_downstream"] != "failed" or states["gate"] != "failed":
            problems.append(f"{name}: a research run with another value was reused")
        elif not ("m1 research" in message and key[1] in message and names_only(message, f"{name}: another value", repr(value))):
            problems.append(f"{name}: the refusal names too little: {message[:300]}")
    require(not problems, " | ".join(problems))


def a_run_that_does_not_say_whether_it_started_the_next_run_fails_its_route() -> None:
    """A drift run says by its ``trigger_training`` task whether it started training, and a training run by its ``trigger_research`` task whether it started the
    research. A run whose task listing lacks that task cannot be told from one that started nothing, so its route fails and says so."""
    base = stage_run("features")
    features = contract.model_features_run_id(base, "m1")
    drift = contract.model_drift_run_id(features)
    training = contract.model_training_run_id(drift, "m1")
    for step, key in (("drift", ("drift_monitoring_dag", drift, "trigger_training")), ("training", ("training_dag", training, "trigger_research"))):
        cluster = Cluster()
        cluster.silent.add(key)
        states, results, summary = whole(cluster)
        message = str(results["await_downstream"])
        require(summary["run"] == "failed" and states["await_downstream"] == "failed", f"{step}: the pipeline passed: {states} {message}")
        require(f"m1 {step}" in message and "did not say whether" in message and key[2] in message, f"{step}: the failure names too little: {message}")


def a_skipped_research_trigger_ends_only_the_route_of_a_model_that_starts_no_research() -> None:
    """The training run of a model that research waits for shows a skipped ``trigger_research``, as it does when its research request is gone. Its route
    fails: only a model outside the research group starts no research. The routes of those models end done in every passing case."""
    base = stage_run("features")
    training = contract.model_training_run_id(contract.model_drift_run_id(contract.model_features_run_id(base, "m1")), "m1")
    cluster = Cluster()
    cluster.no_request.add(training)
    states, results, summary = whole(cluster)
    message = str(results["await_downstream"])
    require(summary["run"] == "failed" and states["await_downstream"] == "failed", f"the pipeline passed without the research of m1: {states} {message}")
    require("m1 training" in message and "started no research" in message and "trigger_research is skipped" in message, f"the failure: {message}")
    require(not [key for key in cluster.runs if key[0] == "research_dag" and "ols" in key[1]], f"a research run of m1 exists: {list(cluster.runs)}")


def training_key(model: str) -> tuple[str, str]:
    return ("training_dag", contract.trained_run_id(stage_run("features"), model))


def research_key(model: str) -> tuple[str, str]:
    return ("research_dag", contract.research_dag_run_id(training_key(model)[1]))


def a_drifted_type_trains_every_model_and_each_route_is_awaited() -> None:
    """One type drifted: all six models train it, each is followed to its end (a group model to its research), and the pipeline ends only after the slowest
    of them ended, so no route ends early on the skip of its own drift run."""
    for slow in contract.MODELS:
        cluster = Cluster()
        cluster.trained_types = ["HAI_6"]
        cluster.slow[research_key(slow) if slow in TRAINING_GROUP else training_key(slow)] = 30
        states, results, summary = whole(cluster)
        require(summary["run"] == "success" and set(states.values()) == {"success"}, f"{slow}: {states} {results}")
        for model in contract.MODELS:
            require(cluster.claims.get(training_key(model)[1], {}).get("hai_types") == ["HAI_6"], f"{slow}: {model} trained {cluster.claims}")
            for key in (training_key(model), research_key(model))[: 1 + (model in TRAINING_GROUP)]:
                require(cluster.runs.get(key, {}).get("state") == "success", f"{slow}: {model}: {key} is {cluster.runs.get(key)}")
        require(not open_runs(cluster), f"{slow}: the pipeline ended with the open runs {open_runs(cluster)}")


def a_route_follows_the_training_that_another_models_drift_run_started() -> None:
    """The drift run of m3, which trains alone, ends before the check of the judge m1, so it waits. The drift run of m1 then starts the training of m3 beside
    the four, and the route of m3 follows that run to its end: the pipeline passes when it passed and fails naming it when it failed."""
    for state in ("success", "failed"):
        cluster = Cluster()
        cluster.slow[training_key("m3")] = 30
        cluster.failing |= {training_key("m3")} if state == "failed" else set()
        states, results, summary = whole(cluster)
        message = str(results["await_downstream"])
        waited = cluster.decisions[drift_key("m3")] == {"outcome": "waited", "requests": 0, "quiet": False}
        asked = [request["trigger_run_id"] for request in cluster.returned[(*drift_key("m1"), "decide")]]
        require(waited and training_key("m3")[1] in asked, f"m3 did not wait or m1 did not ask for it: {cluster.decisions}, {asked}")
        require(cluster.runs[training_key("m3")]["state"] == state and not open_runs(cluster), f"m3 was not followed to its end: {message}")
        require(summary["run"] == state, f"the training of m3 is {state} and the pipeline is {summary['run']}: {states} {message}")
        require(state == "success" or f"m3 training: run {training_key('m3')[1]}" in message, f"the failed training of m3 is not named: {message}")


def a_promotion_route_requires_its_own_training_run() -> None:
    """When a drift run started the training of a model, a route whose own training run never appears fails: it does not end as a skip."""
    for missing in contract.MODELS:
        cluster = Cluster()
        create = cluster.create

        def withhold(
            dag: str,
            run: str,
            by: str,
            conf: dict[str, Any] | None = None,
            lost: tuple[str, str] = training_key(missing),
            create: Callable[..., bool] = create,
        ) -> bool:
            return True if (dag, run) == lost else create(dag, run, by, conf)

        with mock.patch.object(cluster, "create", withhold):
            states, results, summary = whole(cluster)
        message = str(results["await_downstream"])
        require(summary["run"] == "failed" and f"{missing} training" in message and "never created" in message, f"{missing}: {states} {message}")


def a_base_without_drift_ends_every_route_with_no_training() -> None:
    """No type drifted: the pipeline ends in success, no model trains and no research runs."""
    cluster = Cluster()
    cluster.trained_types = []
    states, results, summary = whole(cluster)
    require(summary["run"] == "success", f"{states} {results}")
    started = sorted(run for dag, run in cluster.runs if dag in ("training_dag", "research_dag"))
    require(not started, f"runs started although nothing drifted: {started}")
    require(str(results["await_downstream"]).count("trained no type") == len(contract.MODELS), f"{results['await_downstream']}")


def a_failed_promotion_drift_check_holds_the_promotion_routes() -> None:
    """A failed drift check of one group model, m6 included, holds the training of all four. Every group route fails naming that model's drift check and
    nothing is left running. The models that train alone train when the failed model judges no type (m6). When it is a judge they do not, and their routes
    fail naming its check and the new base run."""
    for failed in TRAINING_GROUP:
        cluster = Cluster()
        cluster.failing.add(("drift_monitoring_dag", contract.model_drift_run_id(contract.model_features_run_id(stage_run("features"), failed))))
        states, results, summary = whole(cluster)
        message = str(results["await_downstream"])
        require(summary["run"] == "failed" and states["await_downstream"] == "failed", f"{failed}: {states} {message}")
        for model in TRAINING_GROUP:
            require(f"{model} drift" in message, f"{failed}: the route of {model} is not named: {message}")
            require(training_key(model) not in cluster.runs, f"{failed}: {model} trained")
            require(model == failed or f"{failed} did not pass its drift check" in message, f"{failed}: the held routes name no cause: {message}")
        judge = failed in cluster.judges
        require(message.count("new base run") >= (5 if judge else 3), f"{failed}: the held routes do not say that they need a new base run: {message}")
        for model in ALONE:
            require((training_key(model) in cluster.runs) != judge, f"{failed}: {model} {'trained' if judge else 'did not train'}")
            require((f"{model} drift" in message) == judge, f"{failed}: the route of {model} says something else: {message}")
        require(not [run for run in cluster.runs.values() if run["state"] in ("queued", "running")], f"{failed}: the pipeline ended with an open run")


def four_group_training_runs_that_exist_are_followed() -> None:
    """All four group training runs exist already, so the last drift run's trigger instances for them are all duplicates, beside the one that starts m3:
    every route follows its run."""
    cluster = Cluster()
    for model in TRAINING_GROUP:
        fixed, _ = contract.route_run_conf("training", stage_run("features"), model)
        cluster.create(*training_key(model), "earlier", {**fixed, "hai_types": list(contract.HAI_TYPES)})
        reserved_earlier(cluster, training_key(model), {**fixed, "hai_types": list(contract.HAI_TYPES)})
    cluster.slow.update({training_key(model): 12 for model in TRAINING_GROUP})
    states, results, summary = whole(cluster, start="features")
    require(summary["run"] == "success", f"{states} {results}")
    last = route_of()["drift"]
    require(cluster.task_states[(*last, "trigger_training")] == [*["skipped"] * 4, "success"], f"{cluster.task_states}")
    require(all(cluster.runs[research_key(model)]["state"] == "success" for model in TRAINING_GROUP), "a group route did not reach research")


def drift_key(model: str) -> tuple[str, str]:
    return ("drift_monitoring_dag", contract.model_drift_run_id(contract.model_features_run_id(stage_run("features"), model)))


def features_key(model: str) -> tuple[str, str]:
    return (DAG_OF_MODEL[model], contract.model_features_run_id(stage_run("features"), model))


def open_runs(cluster: Cluster) -> list[tuple[str, str]]:
    return sorted(key for key, run in cluster.runs.items() if run["state"] in ("queued", "running"))


def a_partial_trigger_failure_waits_for_the_training_runs_it_created() -> None:
    """One mapped trigger of the last drift run fails after the others created their training runs. The pipeline waits for the created runs to end, then
    fails naming the trigger failure. No route says that nothing trains."""
    for missing in TRAINING_GROUP:
        cluster = Cluster()
        cluster.refused.add(training_key(missing))
        created = [model for model in TRAINING_GROUP if model != missing]
        cluster.slow.update({training_key(model): 30 for model in created})
        states, results, summary = whole(cluster)
        message = str(results["await_downstream"])
        require(summary["run"] == "failed" and states["await_downstream"] == "failed", f"{missing}: {states} {message}")
        require(not open_runs(cluster), f"{missing}: the pipeline ended with the open runs {open_runs(cluster)}: {message}")
        require(all(cluster.runs[training_key(model)]["state"] == "success" for model in created), f"{missing}: {message}")
        require("trigger_training is failed" in message and drift_key("m1")[1] in message, f"{missing}: the trigger failure is not named: {message}")
        require("none of" not in message and "no type" not in message, f"{missing}: a route says that nothing trains: {message}")
        require(f"no training run {training_key(missing)[1]}" in message, f"{missing}: the missing training run is not named: {message}")


def a_partial_trigger_failure_wait_ends_at_the_pipeline_deadline() -> None:
    """The wait that ends at the deadline still names the trigger failure, the route that had already failed and the runs to clear."""
    cluster = Cluster()
    cluster.refused.add(training_key("m2"))
    cluster.slow[training_key("m4")] = 10**6
    states, results, summary = whole(cluster)
    message = str(results["await_downstream"])
    require(summary["run"] == "failed" and "still running after" in message and training_key("m4")[1] in message, f"{states} {message}")
    require(cluster.now >= 30 * 3600, f"the wait ended before its limit: {message}")
    require("trigger_training is failed" in message and drift_key("m1")[1] in message, f"the timeout drops the trigger failure: {message}")
    require(f"no training run {training_key('m2')[1]}" in message, f"the timeout drops the route that had failed: {message}")
    require(runs_to_clear("a deadline", message) == [drift_key("m1"), (contract.PIPELINE_DAG, PIPELINE)], f"the timeout names other runs to clear: {message}")


def a_deadline_while_a_peer_drift_run_is_open_keeps_the_failed_decision() -> None:
    """The wait that ends at the deadline names the drift run whose decision failed, unless somebody cleared it during the wait and it went on."""
    ordered = sorted(TRAINING_GROUP, key=lambda model: drift_key(model)[1])
    first, last = ordered[0], ordered[-1]
    cluster = Cluster()
    cluster.failed_decides.add(drift_key(first))
    cluster.slow[drift_key(last)] = 10**6
    states, results, summary = whole(cluster)
    message = str(results["await_downstream"])
    require(summary["run"] == "failed" and "still running after" in message and drift_key(last)[1] in message, f"{states} {message}")
    require(f"drift run {drift_key(first)[1]}" in message and "decide task failed" in message, f"the timeout drops the failed decision: {message}")
    require(runs_to_clear("a deadline", message) == [drift_key(first), (contract.PIPELINE_DAG, PIPELINE)], f"the timeout names other runs to clear: {message}")
    repaired = RealDecisions(DRIFTED)
    repaired.failed_decides.add(drift_key(first))
    repaired.slow[drift_key(last)] = 10**6
    repaired.events[100] = [repaired.failed_decides.clear, lambda: repaired.clear(*drift_key(first))]
    message = str(whole(repaired, start="features")[1]["await_downstream"])
    require("still running after" in message and repaired.runs[drift_key(first)]["state"] == "success", f"the cleared drift run did not go on: {message}")
    require("failures so far" not in message and "clear every task" not in message, f"the timeout names a drift run that went on: {message}")


PROMPT = 3600  # a route that fails promptly ends within an hour of polls; the routes' wait is 30 hours


def reserved_earlier(cluster: Cluster, key: tuple[str, str], conf: dict[str, Any]) -> None:
    """The reservation that an earlier drift decision of the group wrote for the training run ``key`` with the settings ``conf``, as a run of the group that
    exists before this decision was started by one. A model outside the group has none."""
    if conf.get("model") in contract.RESEARCH_MODELS:
        cluster.reservations[key[1]] = Cluster.scope_of(conf)


def foreign_training(model: str, **changes: Any) -> dict[str, Any]:
    fixed, _ = contract.route_run_conf("training", stage_run("features"), model)
    return {**fixed, "hai_types": ["HAI_3"], **changes}


def a_run_that_takes_a_group_run_id_trains_nothing() -> None:
    """A manual start holds one group model's training run ID with HAI_3 while the base trains HAI_1, before the drift runs decide. No decision reserved it,
    so its launch preflight refuses it and it ends failed without a launch. The last drift run reserves the four runs and triggers the other three, which
    train HAI_1; the trigger keeps the failed run, so the taken model trains nothing, its route fails naming the run, and the run is left as it is."""
    for taken in TRAINING_GROUP:
        cluster = Cluster()
        cluster.trained_types = ["HAI_1"]
        key, conf = training_key(taken), foreign_training(taken, trigger="manual")
        cluster.create(*key, "operator", dict(conf))
        states, results, summary = whole(cluster)
        message = str(results["await_downstream"])
        require(summary["run"] == "failed" and states["await_downstream"] == "failed", f"{taken}: {states} {message}")
        require(f"{taken} training" in message and key[1] in message, f"{taken}: the failed route does not name the run: {message}")
        require(cluster.runs[key]["state"] == "failed" and cluster.runs[key]["conf"] == conf and key[1] not in cluster.claims, f"{taken}: {cluster.runs[key]}")
        for model in TRAINING_GROUP:
            if model != taken:
                require(cluster.claims[training_key(model)[1]]["hai_types"] == ["HAI_1"], f"{taken}: {model} trained {cluster.claims}")
            require(cluster.reservations[training_key(model)[1]]["hai_types"] == ["HAI_1"], f"{taken}: {model} reserved {cluster.reservations}")


def a_queued_training_run_with_the_exact_settings_is_reused_by_the_decision() -> None:
    """A training run holds one group model's training run ID with the very settings the decision gives and is still queued when the last drift run decides, so
    the launch store has no launch of it yet (an earlier decision of the group started it). It trains exactly the request, so the decision starts the other
    three, the trigger keeps that run, and once it leaves the queue the four train the same types and every route passes."""
    for taken in TRAINING_GROUP:
        cluster = Cluster()
        key, conf = training_key(taken), foreign_training(taken, hai_types=list(contract.HAI_TYPES))
        cluster.queued.add(key)
        cluster.create(*key, "operator", dict(conf))
        trigger = cluster.trigger

        def released(
            dag: str,
            run: str,
            task: str,
            child_dag: str,
            children: list[tuple[str, dict[str, Any]]],
            key: tuple[str, str] = key,
            cluster: Cluster = cluster,
            trigger: Callable[..., None] = trigger,
        ) -> None:
            trigger(dag, run, task, child_dag, children)
            if child_dag == "training_dag":
                cluster.queued.discard(key)

        with mock.patch.object(cluster, "trigger", released):
            states, results, summary = whole(cluster)
        require(summary["run"] == "success" and set(states.values()) == {"success"}, f"{taken}: {states} {results}")
        require(cluster.created_by("operator") == [key], f"{taken}: {cluster.created_by('operator')}")
        group = {training_key(model) for model in TRAINING_GROUP}
        trainings = sorted(set(cluster.created_by("dag")) & group)
        require(trainings == sorted(group - {key}), f"{taken}: the trigger created {trainings}")
        require(cluster.runs[key]["conf"] == conf and cluster.claims[key[1]] == conf, f"{taken}: the kept run was changed: {cluster.runs[key]}")
        for model in TRAINING_GROUP:
            require(cluster.claims[training_key(model)[1]]["hai_types"] == list(contract.HAI_TYPES), f"{taken}: {model} trained {cluster.claims}")
            require(cluster.runs[research_key(model)]["state"] == "success", f"{taken}: the research of {model} did not pass: {cluster.runs}")


def the_stand_in_judges_a_group_run_as_the_decision_does() -> None:
    """The stand-in judges a launch claim and a reservation as the real drift decision and launch preflight do: the same HAI types in another order are the
    same settings, other types are not, and a run that Airflow alone holds does not stop the decision. The real decision (``monitoring.dag_cases``) accepts
    the same reversed reservation."""
    from monitoring import dag_cases

    world = dag_cases.PromotionBase()
    expected = dag_cases.training_conf_of(world, "m6")
    reversed_types = {**expected, "hai_types": list(reversed(expected["hai_types"]))}
    require(len(expected["hai_types"]) > 1, f"the types {expected['hai_types']} have no other order")
    dag_cases.put_reservation(world, "m6", dag_cases.reserved_scope(world, "m6", hai_types=reversed_types["hai_types"]), "drift_ols_c693ea4b")
    for model in ("m1", "m2", "m6"):
        world.run(model)
    require(len(world.run("m4")) == len(TRAINING_GROUP), "the real decision refused a reservation of the same types in another order")
    run = str(expected["run_id"])
    cases = {
        "a claim of the same types in another order": ("claims", reversed_types, False),
        "a reservation of the same types in another order": ("reservations", Cluster.scope_of(reversed_types), False),
        "a claim of other types": ("claims", {**expected, "hai_types": ["HAI_3"]}, True),
        "a reservation of other types": ("reservations", Cluster.scope_of({**expected, "hai_types": ["HAI_3"]}), True),
    }
    for label, (held, value, refuses) in cases.items():
        cluster = Cluster()
        getattr(cluster, held)[run] = value
        require(cluster.refuses_group_run(expected) == refuses, f"{label}: the stand-in {'accepts' if refuses else 'refuses'} it")
    cluster = Cluster()
    cluster.create("training_dag", run, "earlier", {**expected, "hai_types": ["HAI_3"], "trigger": "manual"})
    require(not cluster.refuses_group_run(expected), "a run that Airflow alone holds stopped the stand-in's decision")
    require(cluster.launch_refused(run, expected), "the stand-in launched a run of the group with no reservation")
    cluster.reservations[run] = Cluster.scope_of(reversed_types)
    require(not cluster.launch_refused(run, expected), "the stand-in refused the launch of the reserved settings in another order")
    require(cluster.launch_refused(run, {**expected, "hai_types": ["HAI_1"]}), "the stand-in launched other settings under a reserved run")


def a_start_after_the_reservation_trains_nothing() -> None:
    """The last drift run reserved the four runs, and a manual start of one group model with other types takes its run ID before the trigger creates it.
    The trigger keeps that run; its launch is refused, so it ends failed with no claim, the other three train the types of the base and the pipeline fails
    naming the taken run."""
    for taken in TRAINING_GROUP:
        cluster = Cluster()
        cluster.trained_types = ["HAI_1"]
        key, manual = training_key(taken), foreign_training(taken, trigger="manual")

        trigger = cluster.trigger

        def takes_the_run(
            dag: str,
            run: str,
            task: str,
            child_dag: str,
            children: list[tuple[str, dict[str, Any]]],
            key: tuple[str, str] = key,
            manual: dict[str, Any] = manual,
            cluster: Cluster = cluster,
            trigger: Callable[..., None] = trigger,
        ) -> None:
            if child_dag == "training_dag" and cluster.reservations:
                cluster.create(*key, "manual", dict(manual))
            trigger(dag, run, task, child_dag, children)

        with mock.patch.object(cluster, "trigger", takes_the_run):
            states, results, summary = whole(cluster)
        message = str(results["await_downstream"])
        require(summary["run"] == "failed" and key[1] in message, f"{taken}: {states} {message}")
        require(
            cluster.runs[key]["state"] == "failed" and key[1] not in cluster.claims, f"{taken}: the taken run trained: {cluster.runs[key]} {cluster.claims}"
        )
        for model in TRAINING_GROUP:
            if model != taken:
                require(cluster.claims[training_key(model)[1]]["hai_types"] == ["HAI_1"], f"{taken}: {model} trained {cluster.claims}")


def runs_that_exist_are_not_followed_after_a_failed_decision() -> None:
    """All four training runs exist with the settings the decision would give, and the last drift run's decide fails: no trigger reused them, so no route
    follows them."""
    cluster = Cluster()
    last = max(TRAINING_GROUP, key=lambda model: drift_key(model)[1])
    cluster.failed_decides.add(drift_key(last))
    for model in TRAINING_GROUP:
        cluster.slow[training_key(model)] = 10**6
        cluster.create(*training_key(model), "earlier", foreign_training(model, hai_types=list(contract.HAI_TYPES)))
    states, results, summary = whole(cluster)
    message = str(results["await_downstream"])
    require(summary["run"] == "failed" and cluster.now < PROMPT and "still running after" not in message, f"{cluster.now}: {states} {message}")
    require("decide task failed" in message and drift_key(last)[1] in message, f"{message}")
    require(not {research_key(model) for model in TRAINING_GROUP} & set(cluster.runs), f"a group model's research ran: {message}")


def a_reused_training_run_with_other_types_fails_its_route() -> None:
    """A training run with other HAI types appears after the decision and before the trigger, also that of a model that trains alone (whose
    launch no decision reserves). The trigger reuses it, and the route refuses it naming the setting of the types: it is not followed."""
    for model in ("m1", "m2", "m4", "m6", "m3"):
        cluster = Cluster()
        cluster.trained_types = ["HAI_1"]
        key, conf = training_key(model), foreign_training(model)
        trigger = cluster.trigger

        def raced(
            dag: str,
            run: str,
            task: str,
            child_dag: str,
            children: list[tuple[str, dict[str, Any]]],
            key: tuple[str, str] = key,
            conf: dict[str, Any] = conf,
            cluster: Cluster = cluster,
            trigger: Callable[..., None] = trigger,
        ) -> None:
            if key[1] in [child for child, _ in children]:
                cluster.create(*key, "operator", dict(conf))
            trigger(dag, run, task, child_dag, children)

        with mock.patch.object(cluster, "trigger", raced):
            states, results, summary = whole(cluster)
        message = str(results["await_downstream"])
        require(summary["run"] == "failed" and states["await_downstream"] == "failed", f"{model}: the pipeline passed: {states} {message}")
        require(
            f"{model} training" in message and names_only(message, "hai_types: another value", "HAI_"),
            f"{model}: the route does not name the types: {message}",
        )
        others = [item for item in TRAINING_GROUP if item != model]
        require(all(cluster.runs[research_key(item)]["state"] == "success" for item in others), f"{model}: the other routes were not followed: {message}")


def a_research_run_with_other_types_fails_its_route() -> None:
    """A research run that exists under a group model's research ID with other HAI types than its training run holds is reused by the trigger and
    refused by the route."""
    for model in TRAINING_GROUP:
        cluster = Cluster()
        cluster.trained_types = ["HAI_1"]
        conf, _ = contract.route_run_conf("research", stage_run("features"), model)
        cluster.create(*research_key(model), "operator", {**conf, "hai_types": ["HAI_2"]})
        states, results, summary = whole(cluster)
        message = str(results["await_downstream"])
        require(summary["run"] == "failed", f"{model}: research on other types passed: {states} {message}")
        require(f"{model} research" in message and names_only(message, "hai_types: another value", "HAI_"), f"{model}: {message}")


def a_trigger_whose_record_cannot_be_read_fails_the_wait() -> None:
    """The route learns which training runs the triggers started, and for which types, from the fields that Airflow keeps of each trigger instance. An instance
    that ended without such a record, or whose record names no run, holds no types or was cut to a text, fails the wait by name: no run is followed
    unchecked."""
    damages: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {
        "no record": lambda _: {},
        "no run": lambda fields: {**fields, "trigger_run_id": None},
        "no types": lambda fields: {**fields, "conf": {}},
        "types that are no list": lambda fields: {**fields, "conf": {**fields["conf"], "hai_types": "HAI_1"}},
        "a cut record": lambda fields: {**fields, "conf": "Truncated. You can change this behaviour"},
    }
    for label, damage in damages.items():
        cluster = Cluster()
        trigger = cluster.trigger

        def damaged(dag: str, run: str, task: str, *given: Any, held: Cluster = cluster, original: Any = trigger, change: Any = damage) -> None:
            original(dag, run, task, *given)
            if task == "trigger_training":
                held.rendered[(dag, run, task)] = [change(fields) for fields in held.rendered[(dag, run, task)]]

        with mock.patch.object(cluster, "trigger", damaged):
            states, results, summary = whole(cluster)
        message = str(results["await_downstream"])
        reason = "200 to the read of the runs that trigger_training started in drift_monitoring_dag run "
        require(summary["run"] == "failed" and reason in message, f"{label}: {states} {message}")


def a_failed_decision_of_one_promotion_drift_run_waits_for_the_training_of_the_others() -> None:
    """The decision of a group drift run that ends before the last one fails after its drift check passed. The last drift run still finds all four drift
    checks passed and starts the four training runs, so every group route follows its training run and research to their end, then fails."""
    cluster = Cluster()
    first = min(TRAINING_GROUP, key=lambda model: drift_key(model)[1])
    cluster.failed_decides.add(drift_key(first))
    cluster.slow.update({training_key(model): 30 for model in TRAINING_GROUP})
    states, results, summary = whole(cluster)
    message = str(results["await_downstream"])
    require(summary["run"] == "failed" and states["await_downstream"] == "failed", f"{states} {message}")
    require(not open_runs(cluster), f"the pipeline ended with the open runs {open_runs(cluster)}: {message}")
    require(all(cluster.runs.get(training_key(model), {}).get("state") == "success" for model in TRAINING_GROUP), f"{message}")
    require(drift_key(first)[1] in message and "none of" not in message, f"{message}")


def a_failed_decision_that_starts_no_training_fails_every_promotion_route() -> None:
    last = "m1"
    cluster = Cluster()
    cluster.failed_decides.add(drift_key(last))
    states, results, summary = whole(cluster)
    message = str(results["await_downstream"])
    require(summary["run"] == "failed" and drift_key(last)[1] in message, f"{states} {message}")
    for model in TRAINING_GROUP:
        require(f"no training run {training_key(model)[1]}" in message and training_key(model) not in cluster.runs, f"{model}: {message}")


DRIFT_TASKS = ("drift_run", "decide", "trigger_training")


class RealDecisions(Cluster):
    """The API stand-in of a base whose drift runs run the real ``decide``, on this API and on the bucket that the checks published to. Its scheduler
    runs one task of a drift run in each poll (the check ends after the polls of the run), so other runs and a person act between two tasks. As Airflow's
    scheduler, it looks only at tasks that are not finished: one that ended and was not cleared stays as it is. ``before`` is told the model just before its
    ``decide`` starts, ``events`` has what a person does before a poll and ``at_reads`` what one does just before a call of the first DAG, by the number of
    the call in ``reads``. ``cleared`` has the number of the next call when each run was cleared last. ``earlier`` makes of the requests and the decision of
    a ``decide`` what an earlier version of the task left."""

    def __init__(self, types: Judged) -> None:
        from monitoring import dag_cases

        super().__init__()
        self.world = dag_cases.PromotionBase(dag_cases.judged(**types), base=stage_run("features"))
        self.world.airflow = self
        self.bucket, self.denying = dag_cases.BUCKET, dag_cases.DeniedReads
        self.before: Callable[[str], object] = lambda model: None
        self.events: dict[int, list[Callable[[], object]]] = {}
        self.at_reads: dict[int, list[Callable[[], object]]] = {}
        self.reads: list[str] = []
        self.cleared: dict[tuple[str, str], int] = {}
        self.deciding = False
        self.earlier: Callable[[list[dict[str, Any]], Any], tuple[list[dict[str, Any]], Any]] | None = None
        self.logs: dict[str, str] = {}  # the error of the last ``decide`` of each model that failed, as its task log shows it

    def __call__(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
        if not self.deciding:
            for event in self.at_reads.pop(len(self.reads), ()):
                event()
            self.reads.append(path)
        return super().__call__(method, path, body)

    def missed(self) -> bool:
        """Whether the first DAG, which ended now, could not know of a clear: it came later, or after the last read of the state of that drift run."""
        unread = [run for (dag, run), at in self.cleared.items() if f"/api/v2/dags/{dag}/dagRuns/{run}" not in self.reads[at:]]
        return bool(self.events or self.at_reads or unread)

    def sleep(self, seconds: float) -> None:
        for event in self.events.pop(self.sleeps, ()):
            event()
        super().sleep(seconds)

    def pending(self, dag: str, run: str, task: str) -> bool:
        return self.task_states.get((dag, run, task), [None]) == [None]

    def advance(self, key: tuple[str, str]) -> None:
        """One poll of a drift run that runs: its first task that has not run or was cleared. The run ends with its last one, failed when a task failed."""
        model = next((item for item in contract.MODELS if drift_key(item) == key), None)
        held = self.runs[key]
        if model is None or held["state"] in ("success", "failed") or key[0] in self.paused:
            super().advance(key)
            return
        held["state"] = "running"
        task = next((item for item in DRIFT_TASKS if self.pending(*key, item)), None)
        if task == "drift_run":
            held["left"] -= 1
            if held["left"] > 0:
                return
            self.world.drift_task(model, "success")
        elif task == "decide":
            self.decide(model, key)
        elif task == "trigger_training":
            requests = self.returned[(*key, "decide")]
            for request in requests:
                if request["conf"]["model"] in TRAINING_GROUP:
                    self.reservations.setdefault(request["trigger_run_id"], self.scope_of(request["conf"]))
            if requests:
                self.trigger(*key, task, "training_dag", [(request["trigger_run_id"], request["conf"]) for request in requests])
            else:
                self.skip_unmapped(*key, task)
        if not any(self.pending(*key, item) for item in DRIFT_TASKS):
            ended = {state for item in DRIFT_TASKS for state in self.task_states[(*key, item)]}
            held["state"] = "failed" if ended & {"failed", "upstream_failed"} else "success"
            self.log.append(("end", *key, held["state"], self.sleeps))

    def decide(self, model: str, key: tuple[str, str]) -> None:
        """The real ``decide`` task, whose failure ends the drift run."""
        self.before(model)
        self.deciding = True
        try:
            if key in self.failed_decides:
                raise RuntimeError("a cause that the case removes")
            self.world.ask(model)
        except RuntimeError as error:
            self.logs[model] = str(error)
            if self.pending(*key, "trigger_training"):
                self.fail_decide(*key)
            self.task_states[(*key, "decide")] = ["failed"]
        finally:
            self.deciding = False

    def decided(self, dag: str, run: str, requests: list[dict[str, Any]], decision: Any) -> None:
        super().decided(dag, run, *(self.earlier(requests, decision) if self.earlier else (requests, decision)))

    def clear(self, dag: str, run: str, *tasks: str, left: int = 1) -> None:
        """Somebody clears these tasks of a drift run, or every task of it when none is named. Airflow puts a run that ended back in the queue, and its check
        then ends after ``left`` polls. A cleared task is a new attempt, and Airflow keeps what a task left with its attempt, so what ``decide`` left is
        gone."""
        self.cleared[(dag, run)] = len(self.reads)
        for task in tasks or DRIFT_TASKS:
            self.task_states[(dag, run, task)] = [None]
            self.unmapped.discard((dag, run, task))
            self.rendered.pop((dag, run, task), None)
            self.returned.pop((dag, run, task), None)
            self.decisions.pop((dag, run) if task == "decide" else ("", ""), None)
        held = self.runs[(dag, run)]
        held["queued_at"] = f"synthetic {self.now}, cleared at call {len(self.calls)}"
        held |= {"state": "queued", "left": held["left"] if held["state"] in ("queued", "running") else left}

    def clear_checks(self, *siblings: str) -> None:
        """Somebody clears the check of each of ``siblings`` alone, whose runs do not decide again. The first of these checks ends long before the next."""
        for index, model in enumerate(siblings):
            self.clear(*drift_key(model), "drift_run", left=3 + 27 * index)

    def delete_drift_run(self, model: str, *, denied: bool) -> None:
        """Somebody deletes the drift run of ``model`` after its check passed. With ``denied``, S3 also denies the read of its marker."""
        dag, run = drift_key(model)
        if denied:
            del self.world.s3.objects[(self.bucket, f"drift/{run}/_complete.json")]
            self.world.s3 = self.denying(self.world.s3)
        del self.runs[(dag, run)]


# How the Production models of a base judge its types, as the changes to a base of three judges (m1, m2 and m4) without drift (``dag_cases.judged``).
type Judged = dict[str, tuple[str | None, str]]
QUIET: Judged = {}
DRIFTED: Judged = {"HAI_6": ("m4", "drifted")}
DRIFTED_WITHOUT_M1: Judged = {**DRIFTED, "HAI_1": ("m2", "no_new_window")}  # m2 and m4 are the judges
LAST = "m1"  # the model whose drift run ends last in these cases
EVERY, ALONE = contract.MODELS, ("m3", "m5")  # all models, and the ones that train alone
type Act = Callable[["RealDecisions"], object]  # what somebody does in Airflow
type Failure = tuple[RealDecisions, str, dict[str, Any]]  # the API, the text of the failed tasks and the options of the failed pipeline run


def last_decides_alone(types: Judged, event: Act = lambda _: None) -> RealDecisions:
    """A base whose last drift run decides after the other five ended. ``event`` happens once, just before that decision."""
    cluster = RealDecisions(types)
    cluster.slow[drift_key(LAST)] = 9

    def at_the_last(model: str) -> None:
        if model == LAST:
            cluster.before = lambda _: None
            event(cluster)

    cluster.before = at_the_last
    return cluster


def settle(cluster: RealDecisions) -> None:
    """Let the scheduler work until everything that a person planned is done and no run is open."""
    for number in sorted(cluster.at_reads):
        for event in cluster.at_reads.pop(number):
            event()
    while cluster.events or open_runs(cluster):
        cluster.sleep(60)


def text_of(states: dict[str, str], results: dict[str, Any]) -> str:
    return " ".join(str(results[task]) for task, state in states.items() if state == "failed")


def failure(cluster: RealDecisions, *parts: str, **options: Any) -> Failure:
    """The first DAG runs with ``options`` and fails, and the text of its failed tasks has ``parts``. Return what a person then has."""
    states, results, summary = run_pipeline(cluster, **options)
    text = text_of(states, results)
    require(summary["run"] == "failed" and all(part in text for part in parts), f"the first DAG ended {summary['run']} and does not say {parts}: {text}")
    return cluster, text, options


WHOLE = re.compile(r"clear every task of (\w+ run \w+(?:(?:, of | and of )\w+ run \w+)*)")


def runs_to_clear(label: str, text: str) -> list[tuple[str, str]]:
    """The DAG runs that a printed text says to clear whole. It says so once, names no run twice and asks for no clear of a single task."""
    named = WHOLE.findall(text)
    others = re.findall(r"\bclear (?!every task of |the pipeline run again)", text)
    require(len(named) == 1 and not others, f"{label}: the text does not name the runs to clear whole exactly once and nothing else to clear: {text}")
    runs = re.findall(r"(\w+) run (\w+)", named[0])
    require(len(set(runs)) == len(runs), f"{label}: the text names a run twice: {text}")
    return runs


# The step that a text gives a person whose pipeline run fails again. Without these words in the text that was printed, nobody clears it a second time.
AGAIN = "If the pipeline run then fails again with this text, because it ended before a drift run was cleared, clear the pipeline run again"
type Clears = Sequence[tuple[tuple[str, str], int]]  # drift runs to clear, each with a number of polls or of a call


def copied(found: Failure) -> Failure:
    """The same failure again, with an API of its own. The context variable of the launch store's stand-in cannot be copied and holds nothing between calls."""
    cluster, text, options = found
    kept = [cluster.world.held.adapter.at_send] if cluster.world.held else []
    return copy.deepcopy(cluster, {id(item): item for item in kept}), text, options


def the_clears_end_in_success(where: str, found: Failure, trained: Collection[str], before: Clears = (), polls: Clears = (), reads: Clears = ()) -> None:
    """Follow the text of ``found`` to its end and do nothing else. The runs in ``before`` are cleared before the pipeline run, each with its number of polls
    after it. The others are cleared at a poll (``polls``) or just before an API call (``reads``) of the pipeline run, counted from its clear, or after it
    ended. The first DAG ends in success, no run is left failed or open and exactly the models in ``trained`` have a training run, each created once. Only
    a pipeline run that could not know of a clear may fail once more, and it is cleared again only when its own text says so (``AGAIN``)."""
    cluster, _, options = copied(found)
    cluster.cleared.clear()
    for key, waits in before:
        cluster.clear(*key)
        for _ in range(waits):
            cluster.sleep(60)
    for planned, start, clears in ((cluster.events, cluster.sleeps, polls), (cluster.at_reads, len(cluster.reads), reads)):
        for key, number in clears:
            planned.setdefault(start + number, []).append(functools.partial(cluster.clear, *key))
    states, results, summary = run_pipeline(cluster, **options)
    missed = cluster.missed()
    settle(cluster)
    if summary["run"] != "success":
        second = text_of(states, results)
        require(missed, f"{where}: the first DAG failed although it read every drift run after its clear: {second}")
        require(AGAIN in second, f"{where}: the second text does not say to clear the pipeline run again: {second}")
        require((contract.PIPELINE_DAG, PIPELINE) in runs_to_clear(where, second), f"{where}: the second text does not name the pipeline run: {second}")
        states, results, summary = run_pipeline(cluster, **options)
        settle(cluster)
    require(summary["run"] == "success" and set(states.values()) == {"success"}, f"{where}: the first DAG ended {summary['run']}: {results}")
    left = sorted(key for key, held in cluster.runs.items() if held["state"] != "success")
    require(not left, f"{where}: runs are left failed or open: {left}")
    created = sorted(item[2] for item in cluster.log if item[:2] == ("create", "training_dag"))
    require(created == sorted(training_key(model)[1] for model in trained), f"{where}: the training runs created are {created}, not one of {trained}")


def every_order_of_the_clears_ends_in_success(label: str, found: Failure, trained: Collection[str]) -> None:
    """The property of a printed repair: whatever order the runs that its text names are cleared in, each whole, and however many polls the scheduler works
    between two clears, following the text ends in success (``the_clears_end_in_success``)."""
    runs = runs_to_clear(label, found[1])
    require((contract.PIPELINE_DAG, PIPELINE) in runs, f"{label}: the text does not name the pipeline run: {runs}")
    gaps = {1: (0,), 2: (0, 1, 2, 3, 40), 3: (0, 1, 2, 40)}.get(len(runs), (0, 2))
    for order in itertools.permutations(runs):
        at = order.index((contract.PIPELINE_DAG, PIPELINE))
        for waits in itertools.product(gaps, repeat=len(runs) - 1):
            where = f"{label}, cleared in the order {[run for _, run in order]} with {waits} polls between"
            polls = list(zip(order[at + 1 :], itertools.accumulate(waits[at:]), strict=True))
            the_clears_end_in_success(where, found, trained, before=list(zip(order[:at], waits, strict=False)), polls=polls)


def every_moment_of_a_clear_ends_in_success(label: str, found: Failure, trained: Collection[str]) -> None:
    """The same property for a clear between two API calls of the pipeline run, which reads a drift run in several of them. A text that names one drift run is
    followed with its clear at every call. One that names more is followed with the first clear at every fifth call and each other one three calls later, in
    the order of the text and in the reverse one."""
    drifts = [run for run in runs_to_clear(label, found[1]) if run != (contract.PIPELINE_DAG, PIPELINE)]
    cluster, _, options = copied(found)
    start = len(cluster.reads)
    run_pipeline(cluster, **options)
    for call in range(0, len(cluster.reads) - start + 1, 1 if len(drifts) == 1 else 5):
        for order in sorted({tuple(drifts), tuple(reversed(drifts))}):
            clears = [(run, call + 3 * index) for index, run in enumerate(order)]
            the_clears_end_in_success(f"{label}, the pipeline run cleared first and {clears} at these calls of it", found, trained, reads=clears)


def repairable(types: Judged, *parts: str, event: Act = lambda _: None, failed: Collection[str] = (), **causes: Any) -> Failure:
    """A failure of the model routes that a clear repairs, with ``parts`` in its text. ``event`` is what somebody does just before the last ``decide``. The
    ``decide`` of each model in ``failed`` fails. The other ``causes`` are attributes of the stand-in: the training runs whose trigger fails (``refused``)
    and what an earlier version of ``decide`` left (``earlier``). Every cause is gone when the text is followed."""
    cluster = last_decides_alone(types, event)
    cluster.failed_decides.update(drift_key(model) for model in failed)
    vars(cluster).update(causes)
    found = failure(cluster, *parts, start="features")
    cluster.failed_decides.clear()
    vars(cluster).update(refused=set(), earlier=None)
    return found


def by_hand(cluster: RealDecisions, act: Act, *parts: str) -> Failure:
    """The first DAG ends, somebody does ``act`` by hand and, when the scheduler is done, clears the pipeline run: it fails with ``parts`` in its text."""
    run_pipeline(cluster, start="features")
    act(cluster)
    settle(cluster)
    return failure(cluster, *parts, start="features")


def no_decision(requests: list[dict[str, Any]], _: Any) -> tuple[list[dict[str, Any]], Any]:
    return requests, None


def one_request(requests: list[dict[str, Any]], _: Any) -> tuple[list[dict[str, Any]], Any]:
    return requests[:1], None


def clear_decide(cluster: RealDecisions) -> None:
    cluster.clear(*drift_key(LAST), "decide")


# Every failure whose text names runs to clear, with the models that have a training run in the end. The failures of a paused or missing DAG have a case of
# their own, because their text has steps before the clear. A trigger that was not cleared with its ``decide`` starts none of the trainings it asks for.
NONE_DECIDED, UNTRIGGERED = "no drift run decided", "asked for 6 training runs, but its trigger_training task started or found none"
DECIDE, TRIGGER, SKIP = "decide task failed", "trigger_training is failed", (*drift_key(LAST), "decide")
REPAIRS: dict[str, tuple[Callable[[], Failure], tuple[str, ...]]] = {
    "one check cleared alone, a type drifted": (lambda: repairable(DRIFTED, NONE_DECIDED, "waited for", event=lambda held: held.clear_checks("m2")), EVERY),
    "two checks cleared alone, a type drifted": (lambda: repairable(DRIFTED, NONE_DECIDED, event=lambda held: held.clear_checks("m2", "m6")), EVERY),
    "one check cleared alone, no drift": (lambda: repairable(QUIET, NONE_DECIDED, event=lambda held: held.clear_checks("m2")), ()),
    "two checks cleared alone, no drift": (lambda: repairable(QUIET, NONE_DECIDED, event=lambda held: held.clear_checks("m2", "m6")), ()),
    "the last decide failed": (lambda: repairable(DRIFTED, DECIDE, failed=[LAST]), EVERY),
    "the last decide, of a model that judges no type, failed": (lambda: repairable(DRIFTED_WITHOUT_M1, DECIDE, failed=[LAST]), EVERY),
    "an earlier decide failed": (lambda: repairable(DRIFTED, DECIDE, failed=["m2"]), EVERY),
    "two decides failed": (lambda: repairable(DRIFTED, DECIDE, failed=["m2", LAST]), EVERY),
    "the decide of m3, which trains alone, failed": (lambda: repairable(DRIFTED, DECIDE, failed=["m3"]), EVERY),
    "every trigger of the group failed": (lambda: repairable(DRIFTED, TRIGGER, refused={*map(training_key, TRAINING_GROUP)}), EVERY),
    "one trigger of the group failed": (lambda: repairable(DRIFTED, TRIGGER, refused={training_key("m4")}), EVERY),
    "the trigger of m3, which trains alone, failed": (lambda: repairable(DRIFTED, TRIGGER, refused={training_key("m3")}), EVERY),
    "decide cleared alone after it waited": (lambda: by_hand(REPAIRS["one check cleared alone, a type drifted"][0]()[0], clear_decide, UNTRIGGERED), EVERY),
    "decide cleared alone after it failed": (lambda: by_hand(REPAIRS["the last decide failed"][0]()[0], clear_decide, TRIGGER), EVERY),
    "decisions of an earlier version": (lambda: repairable(QUIET, f"{drift_key(LAST)[1]} left no decision", "check of m3 passed", earlier=no_decision), ()),
    "decide set to skipped": (lambda: by_hand(last_decides_alone(QUIET), lambda held: held.task_states.update({SKIP: ["skipped"]}), "left no decision"), ()),
    "a part of the requests": (lambda: repairable(DRIFTED, "started training, but none of its triggers asked for", earlier=one_request), EVERY),
}


OPEN = "m5"  # a model that trains alone and is in no failure of the table: the cases hold its training open to the limit of the routes' wait
OPENED = "the last decide, of a model that judges no type, failed"  # a failure of the group beside which that training runs
LONG_POLL = 300  # the pause of the cases that wait to that limit of 30 hours, which they reach in 360 polls
SAID = re.compile(r"(?:a model route failed|failures so far): (.*?clear the pipeline run again)")  # the failures of a text and its way on


def reopened(found: Failure) -> Failure:
    """The same failure with an API of its own, on which somebody cleared the training run of ``OPEN``, which now runs past the limit of the wait."""
    cluster, text, options = copied(found)
    cluster.cleared.clear()
    cluster.runs[training_key(OPEN)] |= {"state": "running", "left": 10**6}
    return cluster, text, options


def at_the_limit(label: str, found: Failure) -> Failure:
    """The failure ``found`` as the wait prints it at its limit: the pipeline run is cleared while the route of ``OPEN`` is open and stays so. The text names
    that route, and the same failures and the same way on as the text of ``found``. The open run then ends, so the text can be followed."""
    cluster, prompt, options = reopened(found)
    _, late, _ = failure(cluster, "still running after", f"{OPEN} (training run {training_key(OPEN)[1]}", **options, poll=LONG_POLL)
    require(cluster.now >= 30 * 3600, f"{label}: the wait ended before its limit: {late}")
    said = [text.group(1) for text in (SAID.search(prompt), SAID.search(late)) if text is not None]
    require(len(said) == 2 and said[0] == said[1], f"{label}: at the limit the failures and the way on are not those of the failure ({prompt}): {late}")
    cluster.runs[training_key(OPEN)]["left"] = 1
    return cluster, late, options


def every_printed_repair_ends_in_success_in_every_order_of_its_clears() -> None:
    """Each failure of the model routes that a clear repairs names whole runs to clear, the drift runs and the pipeline run, each once. Clearing them in any
    order, with the scheduler working between the clears or between two API calls of the pipeline run, ends in success with each needed training once. So
    it is when the wait prints the failure at its limit, because the training of another model stayed open: that text names the same runs and is followed the
    same way. A failure beside which no model trains has no such text."""
    late = 0
    for label, (build, trained) in REPAIRS.items():
        found = build()
        every_order_of_the_clears_ends_in_success(label, found, trained)
        every_moment_of_a_clear_ends_in_success(label, found, trained)
        if training_key(OPEN) in found[0].runs:
            late += 1
            every_order_of_the_clears_ends_in_success(f"{label}, printed at the limit", at_the_limit(label, found), trained)
    require(late >= 5, f"only {late} failures were printed at the limit")


type Moment = Callable[[RealDecisions, RealDecisions, int], tuple[dict[int, list[Callable[[], object]]], int]]


def limit_text_after(found: Failure, clear: tuple[str, str], moment: Moment, *parts: str) -> Failure:
    """What the wait prints at its limit, with ``parts`` in it, when the pipeline run of ``found`` is cleared while the route of ``OPEN`` stays open and
    somebody clears the drift run ``clear`` whole at ``moment``. A moment is found on the same wait when nobody touches it: it gets the API that the clear
    is planned on, that wait's API and the number of that wait's first call, and returns the plan (``events`` or ``at_reads``) and the number of the poll
    or the call."""
    untouched, _, options = reopened(found)
    first = len(untouched.reads)
    run_pipeline(untouched, **options, poll=LONG_POLL)
    cluster, _, _ = reopened(found)
    plan, number = moment(cluster, untouched, first)
    plan.setdefault(number, []).append(functools.partial(cluster.clear, *clear))
    _, text, _ = failure(cluster, *parts, **options, poll=LONG_POLL)
    require(cluster.now >= 30 * 3600, f"the wait ended before its limit: {text}")
    return cluster, text, options


def record_reads(cluster: RealDecisions, key: tuple[str, str], first: int) -> list[int]:
    """The numbers of the calls, from ``first`` on, that read the record of the DAG run ``key``."""
    return [number for number, path in enumerate(cluster.reads) if number >= first and path == f"/api/v2/dags/{key[0]}/dagRuns/{key[1]}"]


# Moments of a clear of the drift run of ``LAST`` during a wait that goes to its limit. A poll reads the record of a drift run, then its tasks and at its
# end the record once more, so the read before the last one of the wait is the first read of the last poll.
MOMENTS: dict[str, Moment] = {
    "after the first read of its record": lambda cluster, untouched, first: (cluster.at_reads, record_reads(untouched, drift_key(LAST), first)[0] + 1),
    "between two polls, after the failure was read": lambda cluster, untouched, first: (cluster.events, cluster.sleeps + 3),
    "before the last poll": lambda cluster, untouched, first: (cluster.events, untouched.sleeps - 1),
    "in the last poll, after the read of its record": lambda cluster, untouched, first: (
        cluster.at_reads,
        record_reads(untouched, drift_key(LAST), first)[-2:][0] + 1,
    ),
}


def a_drift_run_that_was_repaired_during_the_wait_is_not_named_at_the_limit() -> None:
    """The decision of a drift run failed, and the pipeline run is cleared while an independent route is open to the limit of the wait. Somebody clears the
    drift run during the wait, between the read of its record and the read of its tasks or between two polls, and it ends in success with its trainings.
    The text at the limit names the open route alone: no failure, no model of the group, nothing to clear and no new base run. A drift run that is cleared
    just before the last poll is still open at the limit: the text names it as a run that the wait waits for, and still no failure and nothing to clear."""
    found = REPAIRS[OPENED][0]()
    last, still = drift_key(LAST), ("still running after", training_key(OPEN)[1])
    for when in ("after the first read of its record", "between two polls, after the failure was read"):
        cluster, text, _ = limit_text_after(found, last, MOMENTS[when], *still)
        require(cluster.runs[last]["state"] == "success", f"{when}: the cleared drift run did not end in success: {text}")
        created = sorted(item[2] for item in cluster.log if item[:2] == ("create", "training_dag"))
        require(created == sorted(training_key(model)[1] for model in EVERY), f"{when}: the training runs created are {created}")
        stale = [part for part in ("failures so far", "clear ", "new base run", *(f"{model} (" for model in TRAINING_GROUP)) if part in text]
        require(not stale, f"{when}: the text at the limit says {stale} of a drift run that was repaired: {text}")
    when = "before the last poll"
    cluster, text, _ = limit_text_after(found, last, MOMENTS[when], *still)
    require(f"{LAST} (drift run {last[1]}" in text, f"{when}: the text does not name the drift run as one that the wait waits for: {text}")
    stale = [part for part in ("failures so far", "clear ", "new base run") if part in text]
    require(not stale, f"{when}: the text at the limit says {stale} of a drift run that somebody cleared: {text}")


def a_last_reading_that_did_not_hold_names_the_drift_run_and_no_failure() -> None:
    """The limit of the wait comes while somebody clears a drift run between two reads of the last poll. Nothing of that reading is printed: the text names
    the drift run whose record changed and the pipeline run to clear whole, and no failure, no drift run to clear and no new base run. Followed, it ends in
    success. When those reads also ended in an error, the text names it; an error of a reading that held ends the wait at once."""
    found = REPAIRS[OPENED][0]()
    last, pipeline = drift_key(LAST), (contract.PIPELINE_DAG, PIPELINE)
    cluster, text, options = limit_text_after(found, last, MOMENTS["in the last poll, after the read of its record"])
    stale = [part for part in ("failures so far", "decide task failed", "new base run", "To go on when") if part in text]
    require(not stale, f"the text at the limit says {stale}, which it read before the drift run was cleared: {text}")
    require(f"{last[0]} run {last[1]} changed while" in text, f"the text does not name the drift run that was cleared during the last reads: {text}")
    require(runs_to_clear("a reading that did not hold", text) == [pipeline], f"the text names other runs to clear than the pipeline run: {text}")
    cluster.runs[training_key(OPEN)]["left"] = 1
    settle(cluster)
    states, results, summary = run_pipeline(cluster, **options)
    require(summary["run"] == "success" and set(states.values()) == {"success"}, f"the pipeline run, cleared as its text says, ended failed: {results}")
    created = sorted(item[2] for item in cluster.log if item[:2] == ("create", "training_dag"))
    require(created == sorted(training_key(model)[1] for model in EVERY), f"the training runs created are {created}")
    denied = f"the Airflow API answered 403 to the task list of {drift_key('m3')[0]} run {drift_key('m3')[1]}"
    refused = ClearedAgain()
    refused.restless, refused.denied = False, drift_key("m3")
    states, results, summary = whole(refused)
    require(
        summary["run"] == "failed" and denied in str(results["await_downstream"]) and refused.now < PROMPT, f"a denied read did not end the wait: {results}"
    )
    hidden = ClearedAgain()
    hidden.denied = drift_key("m3")
    hidden.trained_types = []
    text = str(whole(hidden)[1]["await_downstream"])
    require(hidden.now >= 30 * 3600 and f"run {drift_key('m1')[1]} changed while" in text, f"the wait did not end at its limit naming the drift run: {text}")
    require(denied in text, f"the text at the limit does not name the error that the last reads ended in: {text}")
    require(runs_to_clear("a denied read", text) == [pipeline] and "failures so far" not in text, f"the text names a failure or other runs to clear: {text}")


def a_hand_action_that_no_clear_repairs_needs_a_new_base_run() -> None:
    """Somebody deleted a sibling's drift run after its check passed, or cleared a sibling's check alone and it failed. No clear leads on from there: the first
    DAG fails, says that a new base run is needed and names no run to clear, and no group model trains. The last ``decide`` waited for a deleted run whose
    marker S3 denies, failed by name on one whose marker it read and was over after the failed check. When the sibling is a judge no model trains; the models
    that train alone train after the failed check of one that judges no type."""
    judge, other = drift_key("m2"), drift_key("m6")

    def failed_check(key: tuple[str, str]) -> Act:
        return lambda cluster: (cluster.task_states.update({(*key, "drift_run"): ["failed"]}), cluster.runs[key].update(state="failed"))

    events: dict[str, tuple[Act, str | None, tuple[str, ...]]] = {
        "a deleted run whose marker S3 denies": (lambda cluster: cluster.delete_drift_run("m2", denied=True), "waited", ()),
        "a deleted run": (lambda cluster: cluster.delete_drift_run("m2", denied=False), None, ()),
        "a check of a judge cleared alone that failed": (failed_check(judge), "over", ()),
        "a check of m6 cleared alone that failed": (failed_check(other), "over", ALONE),
    }
    for label, (event, outcome, trained) in events.items():
        held = [model for model in contract.MODELS if model not in trained]
        cluster, text, _ = failure(last_decides_alone(DRIFTED, event), "new base run", *(f"{model} drift: " for model in held), start="features")
        require("clear " not in text, f"{label}: the text names something to clear: {text}")
        found = tuple(model for model in contract.MODELS if training_key(model) in cluster.runs)
        require(found == trained and all(cluster.runs[training_key(model)]["state"] == "success" for model in found), f"{label}: {found} trained: {text}")
        if outcome is None:
            require("was deleted after its check passed" in cluster.logs[LAST], f"{label}: the last decide did not fail by name: {cluster.logs}")
        else:
            left = {"outcome": outcome, "requests": len(trained), "quiet": False}
            require(cluster.decisions[drift_key(LAST)] == left, f"{label}: {cluster.decisions}")


def a_decision_for_the_whole_group_ends_or_trains_every_route() -> None:
    """The last ``decide``, or the six that ran at once after every check had passed, decided for the base: with no type to train the routes end in success
    with no training, and with one type all six train it once, whichever decision asked first. So it is when somebody cleared a whole sibling run just before
    the last ``decide``, which waited for it: the cleared run decides after its check, and the first DAG, which reads a drift run again in every poll, waits
    for it. A decision with an outcome that no ``decide`` leaves, without its number of requests, or that does not say whether a type trains, fails the
    wait by name."""
    ways: tuple[tuple[str, list[str], Act | None], ...] = (
        ("one decision", [LAST], lambda _: None),
        ("six decisions at once", list(EVERY), None),
        ("a sibling run cleared whole", ["m2"], lambda held: held.clear(*drift_key("m2"), left=30)),
    )
    for types, trained in ((QUIET, ()), (DRIFTED, EVERY)):
        for how, deciders, event in ways:
            label = f"{how}, {'a type drifted' if trained else 'no drift'}"
            cluster = RealDecisions(types) if event is None else last_decides_alone(types, event)
            states, results, summary = whole(cluster, start="features")
            require(summary["run"] == "success" and set(states.values()) == {"success"}, f"{label}: {states} {results}")
            decided = [model for model in EVERY if cluster.decisions[drift_key(model)]["outcome"] == "decided"]
            require(decided == deciders, f"{label}: {cluster.decisions}")
            created = sorted(item[2] for item in cluster.log if item[:2] == ("create", "training_dag"))
            require(created == sorted(training_key(model)[1] for model in trained), f"{label}: the training runs created are {created}")
            require(all(cluster.claims[training_key(model)[1]]["hai_types"] == ["HAI_6"] for model in trained), f"{label}: {cluster.claims}")
            ended = str(results["await_downstream"]).count("trained no type")
            require(ended == (0 if trained else len(EVERY)), f"{label}: {results['await_downstream']}")
    cluster = RealDecisions(QUIET)
    whole(cluster, start="features")
    good = {"outcome": "decided", "requests": 0, "quiet": True}
    malformed = [{**good, "quiet": quiet} for quiet in ("yes", 1, 1.0)] + [{**good, "requests": requests} for requests in (False, 0.0, "0", -1)]
    for left in ({**good, "outcome": "synthetic"}, *malformed, *({key: good[key] for key in good if key != name} for name in good)):
        cluster.decisions[drift_key(LAST)] = left
        message = str(whole(cluster, start="features")[1]["await_downstream"])
        require("200 to the read of the decision of decide" in message and drift_key(LAST)[1] in message, f"{left}: {message}")


def a_decide_cleared_alone_changes_no_finished_request() -> None:
    """All trainings of a base ran and the pipeline passed. m2 decided while m6 was open, so its trigger started m3 and m5 alone. Somebody clears one
    ``decide`` alone: it decides again and can ask for more runs, and its trigger, which was not cleared, stays as it ended. The pipeline run, cleared, reads
    from the record of each trigger which run it started, follows the same six trainings, ends in success and creates none."""
    for model in EVERY:
        cluster = RealDecisions(DRIFTED)
        cluster.slow |= {drift_key("m6"): 12, drift_key("m2"): 7}
        require(whole(cluster, start="features")[2]["run"] == "success", "the first pipeline failed")
        first = [request["conf"]["model"] for request in cluster.returned[(*drift_key("m2"), "decide")]]
        require(first == list(ALONE), f"m2 asked for {first} before the check of m6 passed")
        created = [item for item in cluster.log if item[0] == "create"]
        cluster.clear(*drift_key(model), "decide")
        settle(cluster)
        again = [request["conf"]["model"] for request in cluster.returned[(*drift_key(model), "decide")]]
        require(model != "m2" or sorted(again) == list(EVERY), f"the cleared decide of m2 asked for {again}")
        states, results, summary = whole(cluster, start="features")
        require(summary["run"] == "success" and set(states.values()) == {"success"}, f"the decide of {model} was cleared alone: {results}")
        require([item for item in cluster.log if item[0] == "create"] == created, f"the decide of {model} was cleared alone and a run was created")


def a_quiet_base_ends_the_models_that_train_alone_well_beside_a_failed_check() -> None:
    """No type drifted, and the check of m6, which judges no type, failed before the last decision or before every other one. The decision that no type trains
    holds for m3 and m5 although the model that found it cannot train: their routes end well. The four fail, because the check of one of them did not pass."""

    def failed_check(cluster: RealDecisions) -> None:
        cluster.task_states[(*drift_key("m6"), "drift_run")] = ["failed"]
        cluster.runs[drift_key("m6")]["state"] = "failed"

    def failed_first() -> RealDecisions:
        cluster = RealDecisions(QUIET)
        ended = cluster.world.drift_task

        def end_check(model: str, state: str) -> str:
            if model != "m6":
                return ended(model, state)
            cluster.task_states |= {(*drift_key(model), task): ["upstream_failed"] for task in ("decide", "trigger_training")}
            cluster.unmapped.add((*drift_key(model), "trigger_training"))
            return ended(model, "failed")

        vars(cluster.world)["drift_task"] = end_check
        return cluster

    for label, cluster in (("before the last decision", last_decides_alone(QUIET, failed_check)), ("first", failed_first())):
        text = failure(cluster, "m6 did not pass its drift check", *(f"{model} drift: " for model in TRAINING_GROUP), start="features")[1]
        wrong = [model for model in ALONE if f"{model} drift: " in text]
        require(not wrong, f"the check of m6 failed {label}: no type drifted and the routes of {wrong} failed: {text}")
        require(not [key for key in cluster.runs if key[0] == "training_dag"], f"{label}: a training ran on a base without drift")


def a_replay_of_a_pipeline_whose_trainings_exist_reads_no_decision() -> None:
    """The drift runs of a pipeline that trained were decided by an earlier version of ``decide``, which left no decision. The pipeline is run again: it follows
    the trainings that the triggers created or found, reads no decision, creates nothing and ends in success."""
    cluster = RealDecisions(DRIFTED)
    cluster.earlier = no_decision
    require(whole(cluster, start="features")[2]["run"] == "success", "the first pipeline failed")
    cluster.calls.clear()
    created = [item for item in cluster.log if item[0] == "create"]
    states, results, summary = whole(cluster, start="features")
    require(summary["run"] == "success" and set(states.values()) == {"success"}, f"{states} {results}")
    require(not [path for _, path in cluster.calls if path.endswith("/decision")], "a decision was read although every training run exists")
    require([item for item in cluster.log if item[0] == "create"] == created, "the replay created a run")


def a_failure_on_a_model_route_fails_the_pipeline_after_every_route_ended() -> None:
    base = stage_run("features")

    def run_of(model: str, step: str) -> tuple[str, str]:
        features = contract.model_features_run_id(base, model)
        drift = contract.model_drift_run_id(features)
        training = contract.model_training_run_id(drift, model)
        return {
            "features": (DAG_OF_MODEL[model], features),
            "drift": ("drift_monitoring_dag", drift),
            "training": ("training_dag", training),
            "research": ("research_dag", contract.research_dag_run_id(training)),
        }[step]

    for model, step in (("m2", "features"), ("m1", "drift"), ("m4", "training"), ("m2", "research")):
        cluster = Cluster()
        cluster.failing.add(run_of(model, step))
        states, results, summary = whole(cluster)
        require(summary["run"] == "failed" and states["await_downstream"] == "failed" and states["gate"] == "failed", f"{model}/{step}: {states}")
        require(
            model in str(results["await_downstream"]) and step in str(results["await_downstream"]),
            f"{model}/{step}: the failure does not name the route: {results['await_downstream']}",
        )
        other = [key for key in cluster.runs if cluster.runs[key]["state"] in ("queued", "running")]
        require(not other, f"{model}/{step}: the pipeline ended with open runs {other}")
        require(
            sum(1 for key in cluster.runs if key[0] == "drift_monitoring_dag") == 6 or step == "features", f"{model}/{step}: other routes were not followed"
        )
    cluster = Cluster()
    cluster.failing.add(run_of("m1", "research"))
    cluster.failing.add(run_of("m3", "drift"))
    states, results, _ = whole(cluster)
    require("m1" in str(results["await_downstream"]) and "m3" in str(results["await_downstream"]), f"two failed routes: {results['await_downstream']}")


class ClearedAgain(Cluster):
    """A drift run that somebody clears after every read of it and that has ended in the same state again by the next one (``restless``). ``denied`` is a
    run whose task list Airflow refuses to give."""

    restless = True
    denied: tuple[str, str] | None = None

    def __call__(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
        if self.denied is not None and path.startswith(f"/api/v2/dags/{self.denied[0]}/dagRuns/{self.denied[1]}/taskInstances"):
            self.calls.append((method, path))
            return 403, {}
        answer = super().__call__(method, path, body)
        if self.restless and path.endswith(f"/dagRuns/{drift_key('m1')[1]}"):
            self.runs[drift_key("m1")]["queued_at"] = f"synthetic, cleared after call {len(self.calls)}"
        return answer


def a_model_route_that_never_appears_or_never_ends_fails_visibly() -> None:
    """A wait that reaches its limit ends with an error of its own that names the run, before Airflow ends the task without a word: the wait of the model
    routes, also when a drift run is cleared again and again, and the wait of every stage. A run that never appears fails its route after the time that a
    run may take to appear. That time counts from the first of the polls in a row that found the run missing: a run that appeared, was deleted and is made
    again later than that time after its first absence is waited for, and so is a drift run that appears between the two reads of the poll that fails it."""
    base = stage_run("features")
    cluster = Cluster()
    model = "m5"
    features = contract.model_features_run_id(base, model)
    orig = cluster.spawn

    def withhold(dag: str, run: str) -> None:
        if dag == "features_base_dag":
            for item in contract.MODELS:
                if item != model:
                    cluster.create(DAG_OF_MODEL[item], contract.model_features_run_id(run, item), "dag")
            return
        orig(dag, run)

    with mock.patch.object(cluster, "spawn", withhold):
        states, results, summary = whole(cluster)
    require(summary["run"] == "failed" and "never created" in str(results["await_downstream"]) and features in str(results["await_downstream"]), f"{results}")
    twice = RealDecisions(QUIET)
    key, conf = (DAG_OF_MODEL[model], features), contract.route_run_conf("features", base, model)[0]

    def withhold_at_first(dag: str, run: str) -> None:
        if dag != "features_base_dag":
            Cluster.spawn(twice, dag, run)
            return
        for item in contract.MODELS:
            if item != model:
                twice.create(DAG_OF_MODEL[item], contract.model_features_run_id(run, item), "dag", contract.route_run_conf("features", run, item)[0])
        twice.slow[key] = 10**6
        twice.events[twice.sleeps + 5] = [lambda: twice.create(*key, "dag", conf)]
        twice.events[twice.sleeps + 6] = [lambda: twice.runs.pop(key), twice.slow.clear]
        twice.events[twice.sleeps + 14] = [lambda: twice.create(*key, "dag", conf)]

    with mock.patch.object(twice, "spawn", withhold_at_first):
        states, results, summary = whole(twice)
    require(summary["run"] == "success", f"a run that was missing, appeared and was missing again did not get the time to appear anew: {results}")
    drift = drift_key(model)

    def late(appears: int | None = None, leaves: int | None = None, returns: int | None = None) -> tuple[RealDecisions, str, str]:
        """A base whose features run of ``model`` starts no drift run, with the state and the error of the first DAG. Somebody starts the drift run just
        before the call ``appears`` of the first DAG, deletes it before the call ``leaves`` and starts it again before the call ``returns``."""
        cluster = RealDecisions(QUIET)
        for number in (appears, returns):
            if number is not None:
                cluster.at_reads[number] = [lambda: cluster.create(*drift, "dag", contract.route_run_conf("drift", base, model)[0])]
        if leaves is not None:
            cluster.at_reads[leaves] = [lambda: cluster.runs.pop(drift)]
        with mock.patch.object(cluster, "spawn", lambda dag, run: None if (dag, run) == key else Cluster.spawn(cluster, dag, run)):
            _, results, summary = whole(cluster)
        return cluster, summary["run"], str(results["await_downstream"])

    never, state, text = late()
    require(state == "failed" and "never created" in text and drift[1] in text, f"a drift run that never appears: {text}")
    poll = record_reads(never, features_key("m1"), 0)[-1]  # a poll starts at the first route's first run
    appears = next(number for number in record_reads(never, drift, 0) if number > poll) + 1
    seen, state, text = late(appears)
    require(state == "success", f"a drift run that appeared between the two reads of the poll that fails it was not waited for: {text}")
    leaves, _, returns = [number for number in record_reads(seen, features_key("m1"), 0) if number > appears][:3]
    _, state, text = late(appears, leaves, returns)
    require(state == "success", f"a drift run that only the second read found did not get the time to appear anew: {text}")
    slow = Cluster()
    slow.slow[(DAG_OF_MODEL["m6"], contract.model_features_run_id(base, "m6"))] = 10**6
    states, results, summary = whole(slow)
    require(summary["run"] == "failed" and "still running" in str(results["await_downstream"]) and "m6" in str(results["await_downstream"]), f"{results}")
    ended = []
    for ticks in (2, 3):
        restless = ClearedAgain(ticks)
        restless.trained_types = []
        states, results, summary = whole(restless)
        ended.append(str(results["await_downstream"]))
        require(summary["run"] == "failed" and "reached its limit of" in ended[-1] and restless.now >= 30 * 3600, f"cleared again and again: {ended}")
    require(all(f"run {drift_key('m1')[1]} changed while" in text for text in ended), f"the drift run that is cleared is not named: {ended}")
    for layer in STAGES:
        stuck = Cluster()
        stuck.slow[(STAGE_DAGS[layer], stage_run(layer))] = 10**6
        states, results, summary = whole(stuck)
        said = str(results[f"run_{layer}"])
        require(states[f"run_{layer}"] == "failed" and f"{stage_run(layer)} is still running after" in said, f"{layer}: {said}")
        require(stuck.created_by("api")[-1] == (STAGE_DAGS[layer], stage_run(layer)), f"a stage was created after {layer}, which never ended")


# --- failed reads of the Airflow API ------------------------------------------------------------------------------------------------------------------------


class Interrupted(Cluster):
    """The cluster behind an API that fails for a while: every call for which ``fails`` is true, given its number since the first wait and the poll it falls in,
    ends as ``fault`` says instead of with its answer. A ``fault`` is an exception to raise or a status to answer. With ``served`` the cluster does what the
    call asks before the answer is lost. The first task's check of the DAGs is not a wait, so its calls always pass."""

    def __init__(self, fault: Exception | int, fails: Callable[[int, int], bool], served: bool = False) -> None:
        super().__init__()
        self.fault, self.fails, self.served = fault, fails, served
        self.waited, self.failed = 0, 0

    def __call__(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
        if not self.waited and "/dagRuns" not in path:
            return super().__call__(method, path, body)
        self.waited += 1
        if not self.fails(self.waited, self.sleeps):
            return super().__call__(method, path, body)
        self.failed += 1
        if self.served:
            super().__call__(method, path, body)
        if isinstance(self.fault, Exception):
            raise self.fault
        return self.fault, {}


# What a restart or a slow API server gives a waiting task: no connection, no answer in time, half an answer or a server error.
LOST: tuple[Exception | int, ...] = (ConnectionRefusedError("refused"), TimeoutError("timed out"), http.client.IncompleteRead(b""), 502, 503)
UNLOGGED = mock.patch.object(logging.getLogger("orchestration.dag_runtime"), "disabled", True)  # these cases log a warning for each failed read
TOLERATED = 10  # failed reads in a row that a wait outlives, written out here


def states_of(cluster: Cluster) -> dict[tuple[str, str], str]:
    return {key: str(run["state"]) for key, run in cluster.runs.items()}


@UNLOGGED
def an_api_outage_inside_a_wait_does_not_fail_the_pipeline() -> None:
    """The API is away for ten polls in a row, wherever in the run that begins. The pipeline ends as it does without the outage, with the same child runs, each
    created once."""
    clean = Cluster()
    states, _, _ = whole(clean)
    require(set(states.values()) == {"success"}, f"the run without an outage: {states}")

    def away_from(start: int) -> Callable[[int, int], bool]:
        return lambda _, poll: start <= poll < start + TOLERATED

    for start in range(clean.sleeps):
        fault = LOST[start % len(LOST)]
        cluster = Interrupted(fault, away_from(start))
        states, results, summary = whole(cluster)
        require(summary["run"] == "success", f"{fault!r} for {TOLERATED} polls from poll {start}: {states} {results}")
        require(cluster.failed >= TOLERATED, f"the outage at poll {start} hit {cluster.failed} calls")
        require(states_of(cluster) == states_of(clean), f"the outage at poll {start} left other runs: {states_of(cluster)}")
        created = [item[1:3] for item in cluster.log if item[0] == "create"]
        require(len(created) == len(set(created)), f"the outage at poll {start} created a run twice: {created}")


@UNLOGGED
def one_lost_answer_at_any_call_of_a_wait_changes_nothing() -> None:
    """Each call of the waits, one after the other, loses its answer once, also in the middle of a step that reads several things and also when the API had
    already done what the call asked (a run it created). The pipeline ends with the task states, the message and the child runs that it has with every
    answer: for a run that passes, and for one whose first group drift run fails its decision after its drift check passed."""

    def only(number: int) -> Callable[[int, int], bool]:
        return lambda call, _: call == number

    for failed_decides in (set(), {drift_key(min(TRAINING_GROUP, key=lambda model: drift_key(model)[1]))}):
        clean = Interrupted(503, lambda *_: False)
        clean.failed_decides |= failed_decides
        expected = whole(clean)
        require(expected[2]["run"] == ("failed" if failed_decides else "success"), f"the run with every answer: {expected}")
        for served in (False, True):
            for number in range(1, clean.waited + 1):
                cluster = Interrupted(LOST[number % len(LOST)], only(number), served)
                cluster.failed_decides |= failed_decides
                found = whole(cluster)
                require(cluster.failed == 1 and found == expected, f"call {number} lost (served {served}): {found}")
                require(states_of(cluster) == states_of(clean), f"call {number} lost (served {served}): {states_of(cluster)}")


@UNLOGGED
def an_api_that_stays_away_fails_the_wait_by_name() -> None:
    """One failed read more than a wait outlives ends it: the stage fails and names the count and the last failure. The routes' wait also names the route
    that had failed. A wait whose limit passes during an outage ends at its limit."""
    for fault in LOST:
        cluster = Interrupted(fault, lambda _, poll: poll >= 1)
        states, results, summary = whole(cluster)
        message = str(results["run_ingestion"])
        require(summary["run"] == "failed" and states["run_ingestion"] == "failed", f"{fault!r}: {states}")
        require(cluster.failed == TOLERATED + 1 and f"{TOLERATED + 1} times in a row" in message, f"{fault!r}: {cluster.failed} failed reads, {message}")
        require(message.startswith("ChildRunFailed") and (str(fault) if isinstance(fault, int) else type(fault).__name__) in message, message)
    base = stage_run("features")
    failed = (DAG_OF_MODEL["m5"], contract.model_features_run_id(base, "m5"))
    cluster = Interrupted(503, lambda *_: False)
    cluster.failing.add(failed)
    cluster.slow[(DAG_OF_MODEL["m3"], contract.model_features_run_id(base, "m3"))] = 100
    cluster.fails = lambda _, poll: states_of(cluster).get(failed) == "failed" and poll > 40
    states, results, _ = whole(cluster)
    message = str(results["await_downstream"])
    require(states["await_downstream"] == "failed" and "times in a row" in message and failed[1] in message, message)
    runtime = runtime_of(load_dag("pipeline_dag.py"))
    short = Interrupted(503, lambda *_: True)
    with mock.patch.object(runtime, "airflow_call", short), mock.patch.object(runtime, "CLOCK", short.clock), mock.patch.object(runtime, "SLEEP", short.sleep):
        try:
            runtime.join_child("gold_transform_dag", stage_run("gold"), stage_conf_of("gold"), timedelta(minutes=3))
        except runtime.ChildRunFailed as error:
            require(short.sleeps == 3 and "503" in str(error), f"{short.sleeps} polls: {error}")
        else:
            raise AssertionError("a wait went on past its limit")


class Unhurried(Cluster):
    """The cluster behind an API whose every call takes ``seconds``, except that the calls that start between ``away`` get no answer. It keeps the time at which
    each call started and the runs that an answer said had failed."""

    def __init__(self, seconds: float = 9, away: tuple[float, float] = (0, 0)) -> None:
        super().__init__()
        self.seconds, self.away = seconds, away
        self.started: list[float] = []
        self.seen_failed: set[str] = set()

    def __call__(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
        begin = self.now
        self.started.append(begin)
        self.now += self.seconds
        if self.away[0] <= begin < self.away[1]:
            raise TimeoutError("timed out")
        status, answer = super().__call__(method, path, body)
        if isinstance(answer, dict) and answer.get("state") == "failed":
            self.seen_failed.add(path.rsplit("/", 1)[-1])
        return status, answer


def routes_outcome(cluster: Cluster, limit: timedelta, api: Any = None) -> str:
    """What the wait for the model routes of the features base ends with, against ``cluster``: its result or its error. ``api`` answers in its place."""
    runtime = runtime_of(load_dag("pipeline_dag.py"))
    with mock.patch.multiple(runtime, airflow_call=api or cluster, CLOCK=cluster.clock, SLEEP=cluster.sleep):
        try:
            return str(runtime.join_model_routes(BASE, limit))
        except RuntimeError as error:
            return f"{type(error).__name__}: {error}"


@UNLOGGED
def the_routes_wait_ends_in_the_time_that_its_task_has_left() -> None:
    """The last reading of the routes' wait starts at most one poll after the limit. With calls that take nine seconds each the wait still ends, with its own
    message, inside the time that its task has beyond the limit, wherever in the routes the limit falls. The message names what still runs and every run
    that an answer said had failed. A wait whose last call was lost says so, and so does one whose last reading is too slow to end: with calls of 28 seconds
    (the connection, the head and the body of an answer each just inside the time limit of a call) one reading can take longer than the task has left."""
    margin = load_dag("pipeline_dag.py")["WAIT_MARGIN"].total_seconds()
    absent = Unhurried()
    message = routes_outcome(absent, timedelta(seconds=61))
    require("still running after" in message and absent.now < 61 + margin, f"it ended after {absent.now} s: {message}")
    for decides in (set(), {drift_key(model) for model in TRAINING_GROUP}):

        def routes(limit: float, decides: set[tuple[str, str]] = decides) -> tuple[Unhurried, str]:
            cluster = Unhurried()
            cluster.failed_decides |= decides
            cluster.spawn("features_base_dag", BASE)
            return cluster, routes_outcome(cluster, timedelta(seconds=limit))

        whole_wait, whole_message = routes(30 * 3600)
        require(whole_message.startswith("ChildRunFailed: a model route failed") == bool(decides), f"the wait with every answer in time: {whole_message}")
        for limit in range(9, int(max(whole_wait.started)), 9):
            cluster, message = routes(limit)
            require(cluster.now < limit + margin, f"limit {limit} s: it ended after {cluster.now} s")
            require("still running after" in message or message == whole_message, f"limit {limit} s: {message}")
            untold = [run for run in cluster.seen_failed if run not in message.partition("; failures so far: ")[2]]
            require(not untold, f"limit {limit} s: the wait read that {untold} failed and does not say so: {message}")
    cut = 0
    for limit in range(40 * 3600, 40 * 3600 + 1500, 300):  # one reading of these routes takes about 1400 seconds, so the limit falls in each part of it
        crawling = Unhurried(28)
        crawling.slow |= {research_key(model): 10**6 for model in contract.MODELS} | {training_key(model): 10**6 for model in ("m5", "m6")}
        crawling.spawn("features_base_dag", BASE)
        message = routes_outcome(crawling, timedelta(seconds=limit))
        require("; open routes: m1 (research run " in message, message)
        require(crawling.now < limit + margin, f"slow calls: it ended after {crawling.now} s: {message}")
        cut += "the last reading of the routes was not through 0:10:00" in message
    require(cut > 0, f"no reading was cut: {message}")
    lost = Unhurried(away=(100, 10**6))
    message = routes_outcome(lost, timedelta(seconds=300))
    require("the Airflow API could not be read" in message and lost.now <= 300 + 60 + 9, f"after {lost.now} s: {message}")


@UNLOGGED
def every_end_of_the_routes_wait_names_the_open_and_the_failed_routes() -> None:
    """The routes' wait ends at its limit, at its limit during an outage, after too many failed reads in a row and at a wrong answer. Each message holds the
    cause, every route that still runs with its step and its run, and the route that had failed."""
    failed = contract.model_features_run_id(BASE, "m5")
    open_models = [model for model in contract.MODELS if model != "m5"]
    drifts = [contract.model_drift_run_id(contract.model_features_run_id(BASE, model)) for model in open_models]

    def refused(method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
        return (403, {}) if wrong.now >= 400 else Unhurried.__call__(wrong, method, path, body)

    late, outage, away, wrong = Unhurried(0), Unhurried(0, (400, 10**6)), Unhurried(0, (400, 10**6)), Unhurried(0)
    ends: tuple[tuple[Unhurried, Any, int, str], ...] = (
        (late, late, 600, "still running after"),
        (outage, outage, 600, "could not be read 4 times in a row"),
        (away, away, 10**6, f"could not be read {TOLERATED + 1} times in a row"),
        (wrong, refused, 10**6, "403"),
    )
    for cluster, api, limit, cause in ends:
        cluster.slow |= {("drift_monitoring_dag", run): 10**5 for run in drifts}
        cluster.failing.add((DAG_OF_MODEL["m5"], failed))
        cluster.spawn("features_base_dag", BASE)
        message = routes_outcome(cluster, timedelta(seconds=limit), api)
        unnamed = [run for model, run in zip(open_models, drifts, strict=True) if f"{model} (drift run {run} of drift_monitoring_dag)" not in message]
        require(message.startswith("ChildRunFailed") and cause in message and not unnamed, f"{cause}: the message does not name {unnamed}: {message}")
        require(failed in message.partition("; failures so far: ")[2], f"{cause}: the message does not name the failed route: {message}")


@UNLOGGED
def a_wrong_answer_ends_the_wait_with_what_the_same_reading_found() -> None:
    """The API refuses one read of a poll: the task list of a drift run that the same poll read as failed, and the second read of a drift run that still runs.
    The wait ends at once. Its message holds the refusal, the routes that still run and every failure that this poll read, also of a route after the refusal
    and of the drift run whose next answer was refused. No poll before it had read one of them."""
    first, second, *_ = TRAINING_GROUP
    reads: list[str] = []

    def ending(refuses: Callable[[str], bool]) -> str:
        reads.clear()
        cluster = Unhurried(0)
        cluster.failing |= {drift_key(first), (DAG_OF_MODEL["m5"], contract.model_features_run_id(BASE, "m5"))}
        cluster.slow |= {drift_key(model): 10**5 for model in contract.MODELS if model not in (first, "m5")}
        cluster.spawn("features_base_dag", BASE)

        def api(method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
            reads.append(path)
            return (403, {}) if drift_key(first)[1] in cluster.seen_failed and refuses(path) else cluster(method, path, body)

        message = routes_outcome(cluster, timedelta(hours=30), api)
        require(message.startswith("ChildRunFailed: the Airflow API answered 403"), f"the wait did not end at the refusal: {message}")
        return message

    refused = {
        "the task list of a failed drift run": lambda path: "/taskInstances?" in path and drift_key(first)[1] in path,
        "the second read of a drift run": lambda path: path.endswith(f"/{drift_key(second)[1]}") and reads[reads.index(path) :].count(path) % 2 == 0,
    }
    for what, refuses in refused.items():
        running, _, told = ending(refuses).partition("; failures so far: ")
        require(drift_key(second)[1] in running, f"{what}: the message names no open route: {running}; {told}")
        for failure in (f"drift run {drift_key(first)[1]} failed", contract.model_features_run_id(BASE, "m5")):
            require(failure in told, f"{what}: the message does not name {failure}: {told}")


class Refusing(Unhurried):
    """A cluster in which the run ``fails`` fails (a drift run: its decision, or with ``check`` its drift check), and somebody clears it ``repair`` polls before
    its next end, with ``outage`` polls more before the next answer and ``late`` polls after the first poll that read the failure, in which the other
    routes go on. The API refuses the call with the number ``refused``."""

    def __init__(
        self, fails: tuple[str, str] | None = None, repair: int = 0, outage: int = 0, refused: int | None = None, *, check: bool = False, late: int = 0
    ) -> None:
        super().__init__(0)
        self.late = late
        self.broken, self.repair, self.outage, self.refused_call = fails, repair, outage, refused
        self.count = 0
        self.cleared_at: int | None = None  # the number of the first call after somebody cleared the run
        self.told_repaired = False  # an answer after that said that the run goes on or succeeded
        if fails is not None:
            (self.failed_decides if fails[0] == drift_key("m1")[0] and not check else self.failing).add(fails)
        held_open = features_key("m5") if check or fails == features_key(TRAINING_GROUP[1]) else training_key("m3")  # no model trains after a judge failed
        self.slow |= {held_open: 40} if repair else {drift_key("m5"): 8, training_key("m5"): 8}  # the wait goes on when the run is cleared
        if late:
            self.slow[training_key("m5")] = 60
        self.spawn("features_base_dag", BASE)

    def __call__(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
        self.count += 1
        if self.count - 1 == self.refused_call:
            return 403, {}
        status, answer = super().__call__(method, path, body)
        self.told_repaired |= self.cleared_at is not None and self.broken is not None and path.endswith(f"/{self.broken[1]}")
        return status, answer

    def sleep(self, seconds: float) -> None:
        polls = 1
        failed = self.repair and self.broken is not None and self.cleared_at is None and self.broken[1] in self.seen_failed
        if failed and self.late:
            self.late -= 1
        elif failed and self.broken is not None:
            self.failed_decides.clear()
            self.failing.clear()
            self.runs[self.broken] |= {"state": "running", "queued_at": "synthetic, cleared", "left": self.repair}
            if self.broken[0] == drift_key("m1")[0]:
                self.task_states |= {(*self.broken, task): [None] for task in DRIFT_TASKS}
            self.cleared_at = self.count
            polls += self.outage
        for _ in range(polls):
            super().sleep(seconds)

    def outcome(self) -> str:
        return routes_outcome(self, timedelta(hours=30))


@UNLOGGED
def a_refused_read_names_every_failure_that_was_read_and_no_other() -> None:
    """The API refuses one read of a wait, and any read can be the one. While every run succeeds, the message names the refusal and no failure and no run to
    clear, so a route draws no conclusion from the drift run of a peer that this poll could not read. A features run that failed is named from the read on
    that told it, also when the refusal hits a peer of its model in the same poll. So is a features run that never appeared, from the read on that ends the
    time it had."""
    features = (DAG_OF_MODEL[TRAINING_GROUP[1]], contract.model_features_run_id(BASE, TRAINING_GROUP[1]))
    for fails in (None, features):
        wait = Refusing(fails)
        message = wait.outcome()
        require(message.startswith("ChildRunFailed") == (fails is not None), f"the wait without a refusal, {fails} fails: {message}")
        for call in range(wait.count):
            refusing = Refusing(fails, refused=call)
            message = refusing.outcome()
            what = f"{fails} fails, call {call} was refused: {message}"
            failures = message.partition("; failures so far: ")[2]
            require(message.startswith("ChildRunFailed: the Airflow API answered 403") and all(run in failures for run in refusing.seen_failed), what)
            require(bool(refusing.seen_failed) or (not failures and "clear every task" not in message), what)
    asked: list[str] = []

    def without(refused: int | None) -> str:
        cluster = Refusing(refused=refused)
        cluster.slow.clear()  # so the poll that ends the time of the missing run is the last one
        del cluster.runs[features]
        asked.clear()

        def api(method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
            asked.append(path)
            return cluster(method, path, body)

        return routes_outcome(cluster, timedelta(hours=30), api)

    message, last_read = without(None), len(asked) - 1 - asked[::-1].index(next(path for path in asked if path.endswith(f"/{features[1]}")))
    require("was never created" in message and len(asked) - last_read > 20, f"{len(asked) - last_read} reads came after the last one of the run: {message}")
    first, held = TRAINING_GROUP[0], f"{TRAINING_GROUP[1]} did not pass its drift check"  # the route of the first ended for that before the refused read
    for call in range(last_read + 1, len(asked)):
        message = without(call)
        require("403" in message and "was never created" in message, f"call {call} was refused: {message}")
        require(f"{first} drift: {held}" in message and f"{first} (drift run" not in message, f"call {call} was refused, {first} is told open: {message}")


@UNLOGGED
def a_refused_read_names_no_failure_that_the_same_poll_read_as_repaired() -> None:
    """A run of a route failed, a poll read it, and somebody cleared it. The next polls find it going on or succeeded, at once or after some polls more, and
    the API refuses one of their reads. No message names the failure from the first answer on that shows the repair, although the poll before had read it:
    not for the run of the route itself, whichever step it is, and not for the route of a peer, also when that one had ended for the failure (``late``)."""
    first = min(TRAINING_GROUP, key=lambda model: drift_key(model)[1])
    alone = "m5"
    failures = [drift_key(first), drift_key(first), *((DAG_OF_MODEL[model], contract.model_features_run_id(BASE, model)) for model in (first, alone))]
    failures += [training_key(first), training_key(alone), research_key(first)]
    for number, fails in enumerate(failures):
        check = number == 1
        for repair, outage, late in ((1, 0, 0), (2, 0, 0), (1, 3, 0), (2, 0, 20), (1, 3, 20)):
            if late and fails[1] not in (drift_key(first)[1], contract.model_features_run_id(BASE, first)):
                continue
            wait = Refusing(fails, repair, outage, check=check, late=late)
            message = wait.outcome()
            began = wait.cleared_at
            require(not message.startswith("ChildRunFailed") and began is not None, f"{fails} was repaired: {message}")
            told = 0
            for call in range(began or 0, min((began or 0) + 120, wait.count)):
                refusing = Refusing(fails, repair, outage, call, check=check, late=late)
                message = refusing.outcome()
                what = f"{fails} was repaired ({repair}, {outage}, {late}), call {call} was refused: {message}"
                require(message.startswith("ChildRunFailed: the Airflow API answered 403"), what)
                if refusing.told_repaired:
                    require("failures so far" not in message and "clear every task" not in message, what)
                    told += 1
            require(told > 10, f"{fails}, {repair}, {outage}, {late}: only {told} refused reads came after the repair was read")


@UNLOGGED
def a_failure_that_rests_on_every_drift_run_is_named_while_they_stand_as_they_were_read() -> None:
    """m5 waited for the check of a judge, and that judge asked for every training but m5's. So the route of m5 fails for what all six drift runs did, while the
    training of m3 still runs. The API then refuses one read of the next poll, and any read can be the one: the message still names the failure. When
    somebody cleared the judge's drift run before that poll, the run can still ask for the training of m5, so no message names the failure once an
    answer showed that the run goes on."""
    judge = drift_key("m1")

    def ending(refused: int | None, *, cleared: bool) -> tuple[str, int, bool]:
        """The message of the wait, how many reads the poll after the failure took and whether an answer of that poll showed the judge's drift run."""
        cluster = Unhurried(0)
        cluster.slow |= {judge: 8, training_key("m3"): 60}
        decision_of, sleep = cluster.decision_of, cluster.sleep
        paths: list[str] = []
        polls = 0  # that began after the judge's drift run ended; the first of them reads the failure

        def without_m5(name: str, base: str) -> tuple[str, list[str], bool]:
            outcome, trained, quiet = decision_of(name, base)
            return outcome, [model for model in trained if model != "m5"], quiet

        def next_poll(seconds: float) -> None:
            nonlocal polls
            sleep(seconds)
            polls += polls > 0 or cluster.runs.get(judge, {}).get("state") == "success"
            if polls == 2 and cleared:
                cluster.runs[judge] |= {"state": "running", "queued_at": "synthetic, cleared", "left": 10**5}
                cluster.task_states |= {(*judge, task): [None] for task in DRIFT_TASKS}

        def api(method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
            if polls == 2 or (polls > 2 and refused is None):
                paths.append(path)
                if len(paths) - 1 == refused:
                    return 403, {}
            return cluster(method, path, body) if polls < 3 else (403, {})

        cluster.spawn("features_base_dag", BASE)
        with mock.patch.object(cluster, "decision_of", without_m5), mock.patch.object(cluster, "sleep", next_poll):
            message = routes_outcome(cluster, timedelta(hours=30), api)
        return message, len(paths), any(path.endswith(f"/{judge[1]}") for path in paths[:refused])

    failure = f"every drift check of m5 passed, but no drift run decided that no type trains or started the training run {training_key('m5')[1]}"
    for cleared in (False, True):
        _, reads, _ = ending(None, cleared=cleared)
        shown = 0
        for call in range(reads):
            message, _, read = ending(call, cleared=cleared)
            what = f"cleared: {cleared}, read {call} of {reads} was refused: {message}"
            require(message.startswith("ChildRunFailed: the Airflow API answered 403"), what)
            if not cleared:
                require(failure in message, what)
            elif read:
                shown += 1
                require("failures so far" not in message and "clear every task" not in message, what)
        require(reads > 10 and (shown > 5) == cleared, f"cleared: {cleared}: {reads} reads, {shown} after the judge's drift run was read")


@UNLOGGED
def a_judge_that_started_trainings_while_the_group_waited_is_not_told_as_the_one_that_left_it_out() -> None:
    """m4 is the last judge to pass and asks for the trainings of m3 and m5, while its own group waits for the check of m6. m6 passes last and its decision
    asks for nothing. No drift run decided for the group, so its routes say that, and not that the trigger of m4 left their training runs out."""
    cluster = Cluster()
    cluster.slow |= {drift_key("m4"): 6, drift_key("m6"): 12}
    decision_of = cluster.decision_of
    with mock.patch.object(cluster, "decision_of", lambda name, base: ("waited", [], False) if name == "m6" else decision_of(name, base)):
        states, results, _ = whole(cluster)
    message = text_of(states, results)
    waiting = f"{drift_key('m4')[1]} decided nothing"
    require(training_key("m3") in cluster.runs and not any(training_key(model) in cluster.runs for model in TRAINING_GROUP), f"the runs: {message}")
    require("no drift run decided that no type trains" in message and "none of its triggers asked" not in message, f"{waiting}: {message}")


@UNLOGGED
def the_routes_wait_names_every_failure_it_read_also_behind_ended_routes_and_malformed_lists() -> None:
    """When one model of the drift training group fails its drift check and the decisions of the others fail, the held routes end for the failed check: the
    message still names every drift run that failed. A task list with a row that is no object, and an answer that breaks the reader in any other way, end the
    wait with the cause, the open routes and the failures so far, as every other end does."""
    first, *others = TRAINING_GROUP
    cluster = Unhurried(0)
    cluster.failing.add(drift_key(first))
    cluster.failed_decides |= {drift_key(model) for model in others}
    cluster.spawn("features_base_dag", BASE)
    message = routes_outcome(cluster, timedelta(hours=30))
    told = message.partition("; failures so far: ")[2]
    counts = {model: told.count(f"drift run {drift_key(model)[1]} failed") for model in TRAINING_GROUP}
    require(message.startswith("ChildRunFailed: a model route failed") and set(counts.values()) == {1}, f"failures named {counts}: {message}")
    for failed in ({first}, set(TRAINING_GROUP)):
        shared = Unhurried(0)
        shared.failed_decides |= {drift_key(model) for model in failed}
        shared.spawn("features_base_dag", BASE)
        message = routes_outcome(shared, timedelta(hours=30))
        counts = {model: message.count(f"drift run {drift_key(model)[1]} failed") for model in failed}
        require(set(counts.values()) == {1}, f"the failed decisions of {sorted(failed)} are named {counts} times: {message}")
    lists: tuple[tuple[Any, str], ...] = (
        ({"task_instances": [None], "total_entries": 1}, "the Airflow API answered 200 to the task list"),
        ({"task_instances": [{"task_id": "trigger_training", "map_index": 0, "state": ["failed"]}], "total_entries": 1}, "TypeError"),
    )
    for answer, cause in lists:
        broken = Unhurried(0)

        def malformed(method: str, path: str, body: dict[str, Any] | None = None, answer: Any = answer, broken: Unhurried = broken) -> tuple[int, Any]:
            found = broken(method, path, body)
            return (200, answer) if "/taskInstances?" in path and drift_key(others[0])[1] in path else found

        broken.failing.add(drift_key(first))
        broken.slow |= {drift_key(others[0]): 600, drift_key(others[1]): 10**5}
        broken.spawn("features_base_dag", BASE)
        message = routes_outcome(broken, timedelta(hours=30), malformed)
        running, _, told = message.partition("; failures so far: ")
        require(message.startswith("ChildRunFailed") and cause in message, f"{answer}: {message}")
        require(drift_key(others[1])[1] in running and drift_key(first)[1] in told, f"{answer}: the message names no open or no failed route: {message}")
    runtime = runtime_of(load_dag("pipeline_dag.py"))
    for bug in (RuntimeError("bug"), RecursionError("bug"), KeyError("bug")):
        idle = Unhurried(0)
        broken_step = mock.patch.object(runtime.ModelRoute, "advance", side_effect=bug)
        with mock.patch.multiple(runtime, airflow_call=idle, CLOCK=idle.clock, SLEEP=idle.sleep), broken_step as step:
            try:
                runtime.join_model_routes(BASE, timedelta(hours=30))
            except runtime.ChildRunFailed as error:
                named = type(bug) is RuntimeError or type(bug).__name__ in str(error)
                require(error.__cause__ is bug and step.call_count == len(contract.MODELS) and named, f"{bug!r}: {step.call_count} steps: {error}")
            else:
                raise AssertionError(f"{bug!r} did not end the wait")


@UNLOGGED
def the_time_a_run_may_take_to_appear_is_measured() -> None:
    """A run that never appears fails its route ten minutes after the first read that missed it, also when the reads themselves are slow. An outage between two
    such reads counts as two polls at most, so a run that appears after it is still followed."""
    slow = Unhurried()
    message = routes_outcome(slow, timedelta(hours=30))
    require("was never created" in message and 600 <= slow.now <= 600 + 2 * (6 * 9 + 60), f"it ended after {slow.now} s: {message}")
    outage = Unhurried(seconds=0, away=(60, 660))
    appears = 900

    def tick(seconds: float) -> None:
        Unhurried.sleep(outage, seconds)
        if outage.now >= appears and not outage.runs:
            outage.spawn("features_base_dag", BASE)

    with mock.patch.object(outage, "sleep", tick):
        message = routes_outcome(outage, timedelta(hours=30))
    require(not message.startswith("ChildRunFailed"), f"runs that appeared {appears} s after the start, with an outage of ten polls: {message}")


def a_wrong_answer_ends_a_wait_at_once() -> None:
    """An answer that is not a failed read is not waited out: a refused request, a record of another run and a record without a state fail the stage on the
    first read, with no poll."""
    path = f"/api/v2/dags/ingestion_dag/dagRuns/{stage_run('ingestion')}"
    other = {"dag_id": "ingestion_dag", "dag_run_id": "ingestion_c0c0c0c0", "state": "running"}
    answers: tuple[tuple[int, Any], ...] = ((401, {}), (403, {}), (200, other), (200, {"dag_id": "ingestion_dag"}), (200, []))
    for answer in answers:
        cluster = Cluster()

        def wrong(method: str, asked: str, body: dict[str, Any] | None = None, answer: tuple[int, Any] = answer, cluster: Cluster = cluster) -> tuple[int, Any]:
            return answer if (method, asked) == ("GET", path) else cluster(method, asked, body)

        runtime = runtime_of(load_dag("pipeline_dag.py"))
        with mock.patch.multiple(runtime, airflow_call=wrong, CLOCK=cluster.clock, SLEEP=cluster.sleep):
            try:
                runtime.join_child("ingestion_dag", stage_run("ingestion"), stage_conf_of("ingestion"), timedelta(hours=1))
            except RuntimeError as error:
                require("the Airflow API answered" in str(error) and cluster.sleeps == 0, f"{answer}: {cluster.sleeps} polls, {error}")
            else:
                raise AssertionError(f"{answer} was taken for the run")


# --- activation ---------------------------------------------------------------------------------------------------------------------------------------------


def activation(cluster: Cluster, text: str) -> object:
    """Run the command that a text gives to activate the DAGs, as it is printed, against the stand-in API. Return how the command ended."""
    command = re.search(r"\(\.venv/bin/python -m scripts\.orchestration\.trigger_dag ([^)]*)\)", text)
    require(command is not None, f"the text names no command that activates the DAGs: {text}")

    def read(dag: str) -> dict[str, object] | None:
        return None if dag in cluster.unregistered else {"dag_id": dag, "is_paused": dag in cluster.paused}

    with (
        mock.patch.object(trigger_dag, "read_token_secret", return_value="stand_in"),
        mock.patch.object(trigger_dag, "AirflowApi", return_value=SimpleNamespace(dag=read, unpause=cluster.paused.discard)),
        mock.patch.object(trigger_dag.sys, "stdout", io.StringIO()),
        mock.patch.object(trigger_dag.sys, "stderr", io.StringIO()),
    ):
        try:
            return trigger_dag.main(command[1].split() if command else [])
        except SystemExit as error:  # the command line parser refused the options
            return error.code


def a_paused_or_missing_dag_fails_the_pipeline_before_any_child_starts() -> None:
    """A pipeline run whose DAGs are paused, as a fresh deployment creates them, or that misses the file of one, fails at its first task and creates no
    child. Its text is followed to the end: the file is put back, Airflow lists its DAG, the printed command activates the DAGs and the pipeline run is
    cleared whole, which ends in success with every training once. The command refuses while Airflow does not list the DAG, and unpauses nothing after it."""
    inventory = [dag for dag in contract.PIPELINE_ACTIVE_DAGS if dag != contract.PIPELINE_DAG]
    for missing in ((), ("silver_transform_dag",)):
        label = f"paused DAGs, without the file of {missing}"

        def build(missing: tuple[str, ...] = missing, label: str = label) -> Failure:
            cluster = RealDecisions(DRIFTED)
            cluster.paused.update(dag for dag in inventory if dag not in missing)
            cluster.unregistered.update(missing)
            named = (*(dag for dag in inventory if dag != "metadata_ingest_dag"), *(["not registered"] if missing else []))
            found = failure(cluster, "Put back each file that is missing and wait until Airflow lists its DAG. Then activate the DAGs (", *named)
            states = run_pipeline(cluster)[0]
            require(states["check_dags"] == "failed" and states["run_ingestion"] == "upstream_failed" and not cluster.created_by("api"), f"{label}: {states}")
            if missing:
                require(activation(cluster, found[1]) != 0, f"{label}: the command activated the DAGs although Airflow does not list one of them")
                late = [dag for dag in inventory if inventory.index(dag) > inventory.index(missing[0]) and dag != "metadata_ingest_dag"]
                require(all(dag in cluster.paused for dag in late), f"{label}: a DAG after the one that is not listed was unpaused")
                cluster.unregistered.clear()
                cluster.paused.update(missing)
            require(activation(cluster, found[1]) == 0 and not cluster.paused, f"{label}: the command of the text did not activate the DAGs: {found[1]}")
            return found

        every_order_of_the_clears_ends_in_success(label, build(), contract.MODELS)
    one = Cluster()
    one.paused.add("bronze_dag")
    states, results, _ = whole(one)
    require(
        states["check_dags"] == "failed"
        and "bronze_dag" in str(results["check_dags"])
        and "paused" in str(results["check_dags"])
        and not one.created_by("api"),
        f"{states} {results}",
    )
    gone = Cluster()
    gone.unregistered.add("silver_transform_dag")
    states, results, _ = whole(gone)
    require(
        states["check_dags"] == "failed" and "silver_transform_dag" in str(results["check_dags"]) and "not registered" in str(results["check_dags"]),
        f"{results}",
    )
    optional = Cluster()
    optional.paused.add("metadata_ingest_dag")
    states, _, summary = whole(optional)
    require(summary["run"] == "success", f"a paused catalog DAG stopped the pipeline: {states}")
    late = Cluster()
    late.paused.add("gold_transform_dag")
    runtime = runtime_of(load_dag("pipeline_dag.py"))
    with mock.patch.object(runtime, "airflow_call", late), mock.patch.object(runtime, "CLOCK", late.clock), mock.patch.object(runtime, "SLEEP", late.sleep):
        try:
            runtime.join_child("gold_transform_dag", stage_run("gold"), stage_conf_of("gold"), timedelta(hours=1))
        except runtime.ChildRunFailed as error:
            require("paused" in str(error), f"{error}")
        else:
            raise AssertionError("a child was created under a DAG that was paused after the check")
        late.paused.clear()
        late.create("gold_transform_dag", stage_run("gold"), "earlier", stage_conf_of("gold"))
        late.paused.add("gold_transform_dag")
        try:
            runtime.join_child("gold_transform_dag", stage_run("gold"), stage_conf_of("gold"), timedelta(hours=1))
        except runtime.ChildRunFailed as error:
            require("paused" in str(error) and late.sleeps == 0, f"{error}")
        else:
            raise AssertionError("a queued child of a paused DAG was waited for")
    require(not late.created_by("api"), "a run was created under a paused DAG")


def the_api_stand_in_serves_signed_requests_and_refuses_a_wrong_secret() -> None:
    """The loopback server of the real-image DAG runs: the runtime's own request code joins a stage and a model route through it, and a request signed with
    another secret, a token for another audience or an expired token is refused with 401 before the cluster sees it."""
    runtime = runtime_of(load_dag("pipeline_dag.py"))
    cluster = Cluster()
    with ApiServer(cluster, SIGNING) as api, mock.patch.dict("os.environ", {"AIRFLOW_API_PORT": str(api.port), "AIRFLOW__API_AUTH__JWT_SECRET": SIGNING}):
        with mock.patch.object(runtime, "CLOCK", cluster.clock), mock.patch.object(runtime, "SLEEP", cluster.sleep):
            conf = {"run_id": stage_run("features"), "mode": "real"}
            message = runtime.join_child("features_base_dag", stage_run("features"), conf, timedelta(hours=1))
            require("succeeded" in message and cluster.created_by("api") == [("features_base_dag", stage_run("features"))], f"{message} {cluster.log}")
            routes = runtime.join_model_routes(stage_run("features"), timedelta(hours=30))
            require("m1" in routes and not cluster.created_by("api")[1:], f"the routes were not joined: {routes}")
            _, page = cluster("GET", f"/api/v2/dags/drift_monitoring_dag/dagRuns/{drift_key('m1')[1]}/taskInstances?limit=100")
            plain = {row["task_id"]: row["map_index"] for row in page["task_instances"] if row["task_id"] != "trigger_training"}
            require(plain == {"drift_run": -1, "decide": -1}, f"a plain task of a drift run has the map index -1 in Airflow: {plain}")
        served = [item for item in api.requests if item[2] == 401]
        require(not served and any(item[0] == "POST" and item[2] == 200 for item in api.requests), f"{api.requests}")
        before = len(cluster.calls)
        with mock.patch.dict("os.environ", {"AIRFLOW__API_AUTH__JWT_SECRET": "another-secret"}):
            status, _ = runtime.airflow_call("GET", "/api/v2/dags/bronze_dag")
        require(status == 401 and len(cluster.calls) == before, f"a request signed with another secret reached the cluster: {status}")
        for header in ("", "Bearer", "Basic abc", "Bearer a.b.c"):
            require(token_problem(header, SIGNING, time.time()) is not None, f"the header {header!r} was accepted")
        now = time.time()
        claims = {"sub": "admin", "aud": "apache-airflow", "iat": int(now), "nbf": int(now) - 5, "exp": int(now) + 120}

        def signed(body: dict[str, Any], algorithm: str = "HS512") -> str:
            def part(value: dict[str, Any]) -> str:
                return base64.urlsafe_b64encode(json.dumps(value).encode()).rstrip(b"=").decode()

            head, content = part({"alg": algorithm, "typ": "JWT"}), part(body)
            digest = hmac.new(SIGNING.encode(), f"{head}.{content}".encode(), hashlib.sha512).digest()
            return f"Bearer {head}.{content}.{base64.urlsafe_b64encode(digest).rstrip(b'=').decode()}"

        require(token_problem(signed(claims), SIGNING, now) is None, "a valid token was refused")
        require(token_problem(signed({**claims, "aud": "other"}), SIGNING, now) is not None, "a token for another audience was accepted")
        require(token_problem(signed({**claims, "exp": int(now) - 1}), SIGNING, now) is not None, "an expired token was accepted")
        require(token_problem(signed(claims, "HS256"), SIGNING, now) is not None, "another algorithm was accepted")


def the_bronze_request_the_image_run_stages_passes_the_launch_check() -> None:
    """The bronze DAG's load job launches only on a staged ``bronze_request.json`` that the launch check accepts (``ecs_preflight.bronze_request_reader``). The
    image run does not run the stage job, so its scenario stages that request itself: it must be the shape the stage phase writes, or the DAG fails in the image
    at ``bronze_load`` with a refusal that no pipeline case shows. The request of every bronze DAG step is read here by the launch check, and the key sets the
    stage phase writes and the launch accepts are the same."""
    from orchestration import ecs_preflight
    from scripts.lakehouse import bronze_run
    from scripts.orchestration import real_image_dags as image
    from scripts.orchestration.ecs_run_fixtures import collections_of_table_map

    require(
        bronze_run.REQUEST_KEYS == ecs_preflight.BRONZE_REQUEST_KEYS,
        f"the stage phase writes {bronze_run.REQUEST_KEYS}, the launch accepts {ecs_preflight.BRONZE_REQUEST_KEYS}",
    )
    modes = image.rig_modules().cases
    bucket = modes.BUCKET
    steps = [
        (name, step, step.prepare)
        for name, scenario in image.cases_catalog().items()
        for step in scenario.steps
        if step.dag_id == "bronze_dag" and step.prepare is not None
    ]
    require(bool(steps), "no image scenario stages a bronze request for the bronze DAG")
    for name, step, prepare in steps:
        rig = image.cases_catalog()[name].rig()
        prepare(rig)
        reader = ecs_preflight.bronze_request_reader(rig.stage, bucket, collections_of_table_map())
        try:
            values = reader(step.params["run_id"])
        except Exception as error:
            raise AssertionError(f"{name}: the launch check refused the bronze request that the image run stages: {type(error).__name__}: {error}") from None
        require(values["BRONZE_TARGET"] == "real" and not values["BRONZE_DRY_RUN"], f"{name}: the checked values are {values}")
        # The DAG's three tasks over the same rig, through the shipped step runner: the stage, inventory and load jobs each launch once.
        with modes.world(rig, "bronze_dag", dict(step.params)) as current:
            states = {task: current.step(task) for task in ("bronze_stage", "source_objects", "bronze_load")}
        sent = len([call for call in rig.ecs.calls if call[0] == "run_task"])
        require(
            states == {"bronze_stage": "succeeded", "source_objects": "succeeded", "bronze_load": "succeeded"} and sent == 3,
            f"{name}: the bronze DAG tasks ended {states} with {sent} RunTask calls",
        )
        if step.check is not None:
            step.check(rig, {"run_task_calls": sent})  # the launch records of the three jobs, as the image run checks them


def the_image_scenarios_of_the_first_dag_hold_against_the_stand_in_run() -> None:
    """Every first-DAG step of the real-image scenarios (``real_image_dags.py``) is run here under the scheduler model of this file, against the rig's own
    code binding: the task states, the run state and the checks of the API must hold, and a step run with another start or another failing stage must break
    its checks. The image runs the same steps through Airflow's test runner, so a step that is vacuous or contradicts the DAG shows here first."""
    from scripts.orchestration import real_image_dags as image

    steps = [
        (name, step)
        for name, scenario in image.cases_catalog().items()
        if name.startswith("the_first_dag") or name == "every_host_dag_runs_end_to_end"
        for step in scenario.steps
        if step.dag_id == contract.PIPELINE_DAG
    ]
    require(len(steps) == 39, f"the image scenarios hold {len(steps)} first-DAG steps, expected 39: {[name for name, _ in steps]}")

    def play(name: str, step: Any, **changes: Any) -> None:
        scenario = image.cases_catalog()[name]
        rig = scenario.rig()
        if step.prepare is not None:
            step.prepare(rig)
        api = step.api(rig)
        run = step.params["run_id"]
        options = {"start": step.params["start_from"], **changes}
        if "failing" in options:
            api.failing = {key for key in options.pop("failing")}
        states, results, summary = run_pipeline(api, run_id=run, bind=lambda: rig.preflight.bind_pipeline("pipeline_gate", run), **options)
        wanted = dict(step.states) if step.states else dict.fromkeys(states, "success")
        require(states == wanted, f"{name}: task states {states}, expected {wanted}: {results}")
        require(summary["run"] == step.run_state, f"{name}: the run ended {summary['run']}, not {step.run_state}")
        step.api_after(rig, api)

    for name, step in steps:
        play(name, step)
    by_name = dict(steps)
    broken = (("the_first_dag_starts_from_silver", {"start": "bronze"}), ("the_first_dag_starts_from_gold", {"start": "silver"}))
    for name, options in broken:
        try:
            play(name, by_name[name], **options)
        except AssertionError:
            continue
        raise AssertionError(f"{name} passed with another start: its checks do not look at the stages created")
    try:
        play("every_host_dag_runs_end_to_end", by_name["every_host_dag_runs_end_to_end"], failing=[("silver_transform_dag", stage_run("silver"))])
    except AssertionError:
        return
    raise AssertionError("the whole run passed with a failing silver stage: its checks do not look at the outcome")


# --- the REST helpers ---------------------------------------------------------------------------------------------------------------------------------------


class Rest:
    """A loopback server that answers the four Airflow routes from a table and records each request."""

    def __init__(self, answers: dict[tuple[str, str], tuple[int, Any]]) -> None:
        self.answers = answers
        self.requests: list[dict[str, Any]] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def handle_request(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length) or b"null")
                outer.requests.append({"method": self.command, "path": self.path, "authorization": self.headers.get("Authorization", ""), "body": body})
                status, payload = outer.answers.get((self.command, self.path), (404, {}))
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = handle_request

            def log_message(self, *_: Any) -> None:
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self) -> Rest:
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    @property
    def port(self) -> int:
        return int(self.server.server_address[1])


def the_runtime_reads_runs_pauses_and_task_states_through_the_signed_rest_api() -> None:
    runtime = runtime_of(load_dag("pipeline_dag.py"))

    def listed(*rows: dict[str, Any]) -> tuple[int, Any]:
        return 200, {"task_instances": list(rows), "total_entries": len(rows)}

    record = {"dag_run_id": "bronze_b0b0b0b0", "state": "queued", "queued_at": None, "conf": {"run_id": "bronze_b0b0b0b0"}}
    answers: dict[tuple[str, str], tuple[int, Any]] = {
        ("GET", "/api/v2/dags/bronze_dag/dagRuns/bronze_b0b0b0b0"): (200, {**record, "state": "failed"}),
        ("GET", "/api/v2/dags/bronze_dag/dagRuns/bronze_b1b1b1b1"): (404, {"detail": "not found"}),
        ("GET", "/api/v2/dags/bronze_dag"): (200, {"dag_id": "bronze_dag", "is_paused": True}),
        ("GET", "/api/v2/dags/gold_transform_dag"): (404, {}),
        ("GET", "/api/v2/dags/silver_transform_dag"): (200, {"dag_id": "silver_transform_dag"}),
        ("GET", "/api/v2/dags/drift_monitoring_dag/dagRuns/drift_ols_b0b0b0b0/taskInstances?limit=100"): listed(
            {"task_id": "trigger_training", "state": "skipped", "map_index": -1},
            {"task_id": "decide", "state": "success", "map_index": -1},
        ),
        ("GET", "/api/v2/dags/training_dag/dagRuns/training_ols_b0b0b0b0/taskInstances?limit=100"): listed(
            {"task_id": "trigger_research", "state": "success", "map_index": 0},
            {"task_id": "trigger_research", "state": "skipped", "map_index": 1},
        ),
        ("GET", "/api/v2/dags/drift_monitoring_dag/dagRuns/drift_spatial_b0b0b0b0/taskInstances?limit=100"): listed(
            {"task_id": "trigger_training", "state": "skipped", "map_index": 0}
        ),
        ("GET", "/api/v2/dags/drift_monitoring_dag/dagRuns/drift_trend_b0b0b0b0/taskInstances?limit=100"): listed(
            {"task_id": "trigger_training", "state": "skipped"}
        ),
        ("GET", "/api/v2/dags/training_dag/dagRuns/training_spatial_b0b0b0b0/taskInstances?limit=100"): (200, {"task_instances": [], "total_entries": 5}),
        ("GET", "/api/v2/dags/training_dag/dagRuns/training_ols_b1b1b1b1/taskInstances?limit=100"): listed(),
        ("GET", "/api/v2/dags/training_dag/dagRuns/training_ols_b3b3b3b3/taskInstances?limit=100"): listed({"state": "success", "map_index": 0}),
        ("GET", "/api/v2/dags/training_dag/dagRuns/training_ols_b4b4b4b4/taskInstances?limit=100"): listed(
            {"task_id": "trigger_research", "state": "synthetic", "map_index": 0}
        ),
        ("GET", "/api/v2/dags/training_dag/dagRuns/training_ols_b5b5b5b5/taskInstances?limit=100"): listed({"task_id": "trigger_research", "map_index": 0}),
        ("GET", "/api/v2/dags/training_dag/dagRuns/training_ols_b6b6b6b6/taskInstances?limit=100"): listed(
            {"task_id": "trigger_research", "state": "removed", "map_index": -1}
        ),
        ("GET", "/api/v2/dags/training_dag/dagRuns/training_ols_b7b7b7b7/taskInstances?limit=100"): listed(
            {"task_id": "trigger_research", "state": "awaiting_input", "map_index": -1},
            {"task_id": "final_gate", "state": None, "map_index": -1},
        ),
        ("POST", "/api/v2/dags/bronze_dag/dagRuns"): (409, {}),
    }
    unread = "in a form that this reader does not know"
    environment = {"AIRFLOW_API_PORT": "0", "AIRFLOW__API_AUTH__JWT_SECRET": SIGNING}
    with Rest(answers) as api, mock.patch.dict("os.environ", {**environment, "AIRFLOW_API_PORT": str(api.port)}):
        require((runtime.dag_run("bronze_dag", "bronze_b0b0b0b0") or {}).get("state") == "failed", "a failed run was not read as failed")
        require(runtime.dag_run("bronze_dag", "bronze_b1b1b1b1") is None, "an absent run was not read as absent")
        require(runtime.dag_is_paused("bronze_dag") is True, "a paused DAG was not read as paused")
        for dag, reason in (("gold_transform_dag", "not registered"), ("silver_transform_dag", unread)):
            try:
                runtime.dag_is_paused(dag)
            except RuntimeError as error:
                require(reason in str(error), f"{error}")
            else:
                raise AssertionError(f"{dag} was read as active: {reason}")
        require(runtime.task_outcome("drift_monitoring_dag", "drift_ols_b0b0b0b0", "trigger_training") == "skipped", "a skipped mapped task")
        require(
            runtime.task_outcome("training_dag", "training_ols_b0b0b0b0", "trigger_research") == "success",
            "a mapped task with a success and a skipped instance",
        )
        require(runtime.task_outcome("drift_monitoring_dag", "drift_spatial_b0b0b0b0", "trigger_training") == "duplicate", "a skipped mapped request")
        try:
            runtime.task_outcome("drift_monitoring_dag", "drift_trend_b0b0b0b0", "trigger_training")
        except RuntimeError as error:
            require(unread in str(error), f"{error}")
        else:
            raise AssertionError("a skipped instance without its map index was read as an outcome")
        require(runtime.task_outcome("drift_monitoring_dag", "drift_ols_b0b0b0b0", "decide") == "success", "a plain task")
        require(runtime.task_outcome("drift_monitoring_dag", "drift_ols_b0b0b0b0", "absent_task") is None, "an absent task")
        try:
            runtime.task_outcome("training_dag", "training_spatial_b0b0b0b0", "trigger_research")
        except RuntimeError as error:
            require("incomplete" in str(error), f"{error}")
        else:
            raise AssertionError("an incomplete task list was accepted")
        require(runtime.task_outcome("training_dag", "training_ols_b7b7b7b7", "trigger_research") == "running", "a task that waits for a person's input")
        require(runtime.task_outcome("training_dag", "training_ols_b7b7b7b7", "final_gate") == "running", "a task that is not scheduled yet")
        for run, reason in (
            ("training_ols_b1b1b1b1", "is empty"),
            ("training_ols_b3b3b3b3", unread),
            ("training_ols_b4b4b4b4", unread),
            ("training_ols_b5b5b5b5", unread),
            ("training_ols_b6b6b6b6", "removed"),
        ):
            try:
                outcome = runtime.task_outcome("training_dag", run, "trigger_research")
            except RuntimeError as error:
                require(reason in str(error) and run in str(error), f"{error}")
            else:
                raise AssertionError(f"a task list that {reason} was read as {outcome}")
        require(
            runtime.create_dag_run("bronze_dag", "bronze_b0b0b0b0", {"run_id": "bronze_b0b0b0b0", "mode": "real"}) is False,
            "a 409 was not read as an existing run",
        )
    header, claims, signature = api.requests[0]["authorization"].removeprefix("Bearer ").split(".")
    payload = json.loads(base64.urlsafe_b64decode(claims + "=" * (-len(claims) % 4)))
    expected = base64.urlsafe_b64encode(hmac.new(SIGNING.encode(), f"{header}.{claims}".encode(), hashlib.sha512).digest()).rstrip(b"=").decode()
    require(signature == expected and payload.get("aud") == "apache-airflow", "the token is not signed with the Airflow JWT secret")
    require(all(item["authorization"].startswith("Bearer ") for item in api.requests), "a request went out unsigned")
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    free = sock.getsockname()[1]
    sock.close()
    with mock.patch.dict("os.environ", {**environment, "AIRFLOW_API_PORT": str(free)}):
        try:
            runtime.dag_run("bronze_dag", "bronze_b0b0b0b0")
        except OSError:
            pass
        else:
            raise AssertionError("an unreachable API was read as an absent run")
    with mock.patch.dict("os.environ", {"AIRFLOW_API_PORT": "1"}, clear=True):
        try:
            runtime.dag_run("bronze_dag", "bronze_b0b0b0b0")
        except RuntimeError as error:
            require("JWT secret" in str(error), f"{error}")
        else:
            raise AssertionError("a missing secret was accepted")


CASES: dict[str, Callable[[], None]] = {
    "an_api_outage_inside_a_wait_does_not_fail_the_pipeline": an_api_outage_inside_a_wait_does_not_fail_the_pipeline,
    "one_lost_answer_at_any_call_of_a_wait_changes_nothing": one_lost_answer_at_any_call_of_a_wait_changes_nothing,
    "an_api_that_stays_away_fails_the_wait_by_name": an_api_that_stays_away_fails_the_wait_by_name,
    "the_routes_wait_ends_in_the_time_that_its_task_has_left": the_routes_wait_ends_in_the_time_that_its_task_has_left,
    "every_end_of_the_routes_wait_names_the_open_and_the_failed_routes": every_end_of_the_routes_wait_names_the_open_and_the_failed_routes,
    "a_wrong_answer_ends_the_wait_with_what_the_same_reading_found": a_wrong_answer_ends_the_wait_with_what_the_same_reading_found,
    "a_refused_read_names_every_failure_that_was_read_and_no_other": a_refused_read_names_every_failure_that_was_read_and_no_other,
    "a_refused_read_names_no_failure_that_the_same_poll_read_as_repaired": a_refused_read_names_no_failure_that_the_same_poll_read_as_repaired,
    "a_failure_that_rests_on_every_drift_run_is_named_while_they_stand_as_they_were_read": (
        a_failure_that_rests_on_every_drift_run_is_named_while_they_stand_as_they_were_read
    ),
    "a_judge_that_started_trainings_while_the_group_waited_is_not_told_as_the_one_that_left_it_out": (
        a_judge_that_started_trainings_while_the_group_waited_is_not_told_as_the_one_that_left_it_out
    ),
    "the_routes_wait_names_every_failure_it_read_also_behind_ended_routes_and_malformed_lists": (
        the_routes_wait_names_every_failure_it_read_also_behind_ended_routes_and_malformed_lists
    ),
    "the_time_a_run_may_take_to_appear_is_measured": the_time_a_run_may_take_to_appear_is_measured,
    "a_wrong_answer_ends_a_wait_at_once": a_wrong_answer_ends_a_wait_at_once,
    "every_wait_of_the_first_dag_ends_before_its_task_is_killed": every_wait_of_the_first_dag_ends_before_its_task_is_killed,
    "the_bronze_stage_waits_as_long_as_the_bronze_dag_may_run": the_bronze_stage_waits_as_long_as_the_bronze_dag_may_run,
    "a_run_that_does_not_say_whether_it_started_the_next_run_fails_its_route": a_run_that_does_not_say_whether_it_started_the_next_run_fails_its_route,
    "a_skipped_research_trigger_ends_only_the_route_of_a_model_that_starts_no_research": (
        a_skipped_research_trigger_ends_only_the_route_of_a_model_that_starts_no_research
    ),
    "a_drifted_type_trains_every_model_and_each_route_is_awaited": a_drifted_type_trains_every_model_and_each_route_is_awaited,
    "a_route_follows_the_training_that_another_models_drift_run_started": a_route_follows_the_training_that_another_models_drift_run_started,
    "a_promotion_route_requires_its_own_training_run": a_promotion_route_requires_its_own_training_run,
    "a_base_without_drift_ends_every_route_with_no_training": a_base_without_drift_ends_every_route_with_no_training,
    "a_failed_promotion_drift_check_holds_the_promotion_routes": a_failed_promotion_drift_check_holds_the_promotion_routes,
    "four_group_training_runs_that_exist_are_followed": four_group_training_runs_that_exist_are_followed,
    "a_partial_trigger_failure_waits_for_the_training_runs_it_created": a_partial_trigger_failure_waits_for_the_training_runs_it_created,
    "a_partial_trigger_failure_wait_ends_at_the_pipeline_deadline": a_partial_trigger_failure_wait_ends_at_the_pipeline_deadline,
    "a_deadline_while_a_peer_drift_run_is_open_keeps_the_failed_decision": a_deadline_while_a_peer_drift_run_is_open_keeps_the_failed_decision,
    "a_drift_run_that_was_repaired_during_the_wait_is_not_named_at_the_limit": a_drift_run_that_was_repaired_during_the_wait_is_not_named_at_the_limit,
    "a_last_reading_that_did_not_hold_names_the_drift_run_and_no_failure": a_last_reading_that_did_not_hold_names_the_drift_run_and_no_failure,
    "a_run_that_takes_a_group_run_id_trains_nothing": a_run_that_takes_a_group_run_id_trains_nothing,
    "the_stand_in_judges_a_group_run_as_the_decision_does": the_stand_in_judges_a_group_run_as_the_decision_does,
    "a_start_after_the_reservation_trains_nothing": a_start_after_the_reservation_trains_nothing,
    "a_queued_training_run_with_the_exact_settings_is_reused_by_the_decision": a_queued_training_run_with_the_exact_settings_is_reused_by_the_decision,
    "runs_that_exist_are_not_followed_after_a_failed_decision": runs_that_exist_are_not_followed_after_a_failed_decision,
    "a_reused_training_run_with_other_types_fails_its_route": a_reused_training_run_with_other_types_fails_its_route,
    "a_research_run_with_other_types_fails_its_route": a_research_run_with_other_types_fails_its_route,
    "a_trigger_whose_record_cannot_be_read_fails_the_wait": a_trigger_whose_record_cannot_be_read_fails_the_wait,
    "a_failed_decision_of_one_promotion_drift_run_waits_for_the_training_of_the_others": (
        a_failed_decision_of_one_promotion_drift_run_waits_for_the_training_of_the_others
    ),
    "a_failed_decision_that_starts_no_training_fails_every_promotion_route": a_failed_decision_that_starts_no_training_fails_every_promotion_route,
    "every_printed_repair_ends_in_success_in_every_order_of_its_clears": every_printed_repair_ends_in_success_in_every_order_of_its_clears,
    "a_hand_action_that_no_clear_repairs_needs_a_new_base_run": a_hand_action_that_no_clear_repairs_needs_a_new_base_run,
    "a_decision_for_the_whole_group_ends_or_trains_every_route": a_decision_for_the_whole_group_ends_or_trains_every_route,
    "a_decide_cleared_alone_changes_no_finished_request": a_decide_cleared_alone_changes_no_finished_request,
    "a_quiet_base_ends_the_models_that_train_alone_well_beside_a_failed_check": a_quiet_base_ends_the_models_that_train_alone_well_beside_a_failed_check,
    "a_replay_of_a_pipeline_whose_trainings_exist_reads_no_decision": a_replay_of_a_pipeline_whose_trainings_exist_reads_no_decision,
    "the_route_settings_are_what_the_dags_send": the_route_settings_are_what_the_dags_send,
    "a_skipped_duplicate_trigger_of_a_failed_child_fails_its_route": a_skipped_duplicate_trigger_of_a_failed_child_fails_its_route,
    "a_skipped_duplicate_trigger_of_a_running_child_waits_for_its_end": a_skipped_duplicate_trigger_of_a_running_child_waits_for_its_end,
    "a_duplicate_trigger_of_a_child_with_other_settings_fails_its_route": a_duplicate_trigger_of_a_child_with_other_settings_fails_its_route,
    "a_research_run_with_another_population_lane_or_attempt_is_refused": a_research_run_with_another_population_lane_or_attempt_is_refused,
    "a_route_run_started_with_other_settings_fails_the_pipeline_naming_it": a_route_run_started_with_other_settings_fails_the_pipeline_naming_it,
    "a_route_run_with_the_lineage_providers_parent_facets_is_followed_and_every_other_setting_stays_checked": (
        a_route_run_with_the_lineage_providers_parent_facets_is_followed_and_every_other_setting_stays_checked
    ),
    "the_defaults_table_is_the_forms_and_every_stage_parameter_is_set": the_defaults_table_is_the_forms_and_every_stage_parameter_is_set,
    "a_child_started_by_hand_with_the_defaults_left_out_is_adopted": a_child_started_by_hand_with_the_defaults_left_out_is_adopted,
    "an_existing_child_started_with_another_configuration_is_refused_by_name": an_existing_child_started_with_another_configuration_is_refused_by_name,
    "a_running_child_that_ends_failed_stops_the_run_before_the_next_stage": a_running_child_that_ends_failed_stops_the_run_before_the_next_stage,
    "the_first_dags_are_graph_checked_and_the_rules_refuse_a_broken_graph": the_first_dags_are_graph_checked_and_the_rules_refuse_a_broken_graph,
    "the_pipeline_graph_has_no_skip_no_branch_and_only_the_two_exact_rules": the_pipeline_graph_has_no_skip_no_branch_and_only_the_two_exact_rules,
    "the_pipeline_form_and_constants_match_the_contract": the_pipeline_form_and_constants_match_the_contract,
    "a_whole_run_creates_stages_in_order_and_binds_before_bronze": a_whole_run_creates_stages_in_order_and_binds_before_bronze,
    "each_start_runs_exactly_the_selected_stages_and_binds_first": each_start_runs_exactly_the_selected_stages_and_binds_first,
    "a_failed_stage_stops_the_run_and_no_later_child_exists": a_failed_stage_stops_the_run_and_no_later_child_exists,
    "an_existing_child_is_joined_by_its_real_outcome_and_never_recreated": an_existing_child_is_joined_by_its_real_outcome_and_never_recreated,
    "a_repeated_run_of_finished_children_creates_nothing_new": a_repeated_run_of_finished_children_creates_nothing_new,
    "the_pipeline_waits_for_every_model_route_before_it_ends": the_pipeline_waits_for_every_model_route_before_it_ends,
    "a_failure_on_a_model_route_fails_the_pipeline_after_every_route_ended": a_failure_on_a_model_route_fails_the_pipeline_after_every_route_ended,
    "a_model_route_that_never_appears_or_never_ends_fails_visibly": a_model_route_that_never_appears_or_never_ends_fails_visibly,
    "a_paused_or_missing_dag_fails_the_pipeline_before_any_child_starts": a_paused_or_missing_dag_fails_the_pipeline_before_any_child_starts,
    "the_api_stand_in_serves_signed_requests_and_refuses_a_wrong_secret": the_api_stand_in_serves_signed_requests_and_refuses_a_wrong_secret,
    "the_bronze_request_the_image_run_stages_passes_the_launch_check": the_bronze_request_the_image_run_stages_passes_the_launch_check,
    "the_image_scenarios_of_the_first_dag_hold_against_the_stand_in_run": the_image_scenarios_of_the_first_dag_hold_against_the_stand_in_run,
    "the_runtime_reads_runs_pauses_and_task_states_through_the_signed_rest_api": the_runtime_reads_runs_pauses_and_task_states_through_the_signed_rest_api,
}
