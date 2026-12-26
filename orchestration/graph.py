"""The graph rules of ``transform_dag`` (Airflow plan section 5), checked offline on a plain graph.

The validator never imports Airflow: ``graph_from_dag`` reads any object shaped like an Airflow DAG (``task_dict``, and
per task ``upstream_task_ids``, ``trigger_rule``, ``is_setup`` and ``is_teardown``), so the same rules run on the host
against plain graphs and inside the pinned Airflow image against real DAG objects (failure modes 761, 766 and 823).
Rules: no setup or teardown task; ``release_run`` is the only leaf; no cycle; exactly the section 5 tasks; each work
task's upstream set follows the section 5 order with the default ``all_success`` rule; ``run_record``,
``catalog_release``, ``final_gate`` and ``release_run`` have the section 5 trigger rules and upstream sets. The DAGs of one job (``COLLAPSED_DAGS``) are
the four tasks preflight, job, evidence and gate, the gate is the only leaf and it runs after a failure. A DAG of ``DEPLOYS`` has one more task between the
evidence and the gate: the job that deploys what the first job changed.
A DAG of ``TRIGGERS`` adds one trigger task per DAG it starts (the base DAG its six model DAGs, a model DAG the drift check of its set), each behind the gate
only, and those tasks are its leaves instead of the gate.
The research DAG (``RESEARCH_DAGS``) is ready, research, chain, close and the gate. Close and the gate run after a failure too, and the gate is its only leaf.
The first DAG and the bronze DAG (``FIRST_CHAINS``) are each one chain of their own tasks, in the order of the dict: the last task is the only leaf, every task
follows only the one before it, and every task runs under ``all_success`` but the first DAG's gate, which runs after a failure too.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from orchestration.training_contract import (
    AWAIT_ALONE_TASK,
    CHOOSE_SLOT_TASK,
    FEATURE_DAGS,
    LAUNCH_STEP,
    MODEL_LABELS,
    MODELS,
    RESEARCH_MODELS,
    STABLE_DEPLOY_TASK,
    TRAINING_SLOTS,
    TRAINING_STEPS,
    features_dag_display_name,
    features_trigger_task,
    launch_task,
    model_label,
    model_param_schema,
    model_title,
    trigger_display_name,
)

WORK_CHAIN = (
    "acquire_run",
    "catalog_up",
    "pin_bronze",
    "silver_build",
    "silver_validate",
    "gold_build",
    "gold_validate",
    "cross_layer_checks",
    "verify_bronze",
    "publish_branch",
    "publish_candidates",
    "reconcile_candidates",
    "catalog_backup",
    "commit_publish",
)
WORK_TASKS = (*WORK_CHAIN, "skip_publish", "run_record")
ALL_SUCCESS = "all_success"
EXPECTED_UPSTREAM: dict[str, frozenset[str]] = {
    WORK_CHAIN[0]: frozenset(),
    **{task: frozenset({WORK_CHAIN[index - 1]}) for index, task in enumerate(WORK_CHAIN) if index},
    "skip_publish": frozenset({"publish_branch"}),
    "run_record": frozenset({"commit_publish", "skip_publish"}),
    "catalog_release": frozenset(set(WORK_TASKS) - {"acquire_run"}),
    "final_gate": frozenset({*WORK_TASKS, "catalog_release"}),
    "release_run": frozenset({"final_gate"}),
}
EXPECTED_RULES = {"run_record": "none_failed_min_one_success", "catalog_release": "all_done", "final_gate": "all_done", "release_run": "all_done"}
# The DAGs that are one chain of a job's own tasks, launched through the direct ECS launch library (``dag_runtime.build_job_chain``). The DAGs of
# ``PIPELINE_CHAINS`` still have one task per step.
COLLAPSED_DAGS = frozenset(
    {
        "silver_transform_dag",
        "gold_transform_dag",
        "features_base_dag",
        "features_m1_dag",
        "features_m2_dag",
        "features_m3_dag",
        "features_m4_dag",
        "features_m5_dag",
        "features_m6_dag",
        "serving_deploy_dag",
        "model_promotion_dag",
    }
)
# The one-job DAGs that start other DAGs once their gate passed: each trigger follows the gate only, and the triggers are the leaves instead of the gate.
# The base DAG starts the six model DAGs, and each model DAG starts the drift check of its own set.
TRIGGERS = {"features_base_dag": tuple(features_trigger_task(model) for model in MODELS), **{dag_id: ("trigger_drift",) for dag_id in FEATURE_DAGS}}
COLLAPSED_UPSTREAM = {
    "preflight": frozenset(),
    "job": frozenset({"preflight"}),
    "evidence": frozenset({"job"}),
    "gate": frozenset({"evidence"}),
}
# The one-job DAGs whose gate also waits for a deployment that follows the evidence of the first job (``dag_runtime.build_job_chain``).
DEPLOYS = {"model_promotion_dag": STABLE_DEPLOY_TASK}
PIPELINE_CHAINS = {
    "training_dag": TRAINING_STEPS,
}
# The pipeline chains whose job is launched by one of several launch tasks: ``await_alone`` follows the step before the join step, ``choose_slot`` follows the
# wait, each launch task follows the choice only, and the join step follows the launch tasks and runs when the chosen one succeeded.
SLOT_LAUNCHES = {"training_dag": (LAUNCH_STEP, tuple(launch_task(slot) for slot in TRAINING_SLOTS))}
JOIN_RULE = "none_failed_min_one_success"
# The pipeline chains that start another DAG after their release: a task that builds the request, then the trigger, which is the only leaf.
CHAIN_TRIGGERS = {"training_dag": ("research_request", "trigger_research")}
# The pipeline chains that also start the catalog after their release: one more leaf, directly behind the release, that nothing follows.
CHAIN_STARTS = {"training_dag": "start_metadata"}
# The research DAG: ready (skips until m1, m2, m4 and m6 have trained on the base run), research (the one job), chain (the promotion chain of each type with a
# challenger), close (ends each chain by what is stored) and the gate. Close and the gate run after a failure too, and the gate is the only leaf.
RESEARCH_DAGS = frozenset({"research_dag"})
RESEARCH_UPSTREAM = {
    "ready": frozenset(),
    "research": frozenset({"ready"}),
    "chain": frozenset({"research"}),
    "close": frozenset({"chain"}),
    "gate": frozenset({"close"}),
}
RESEARCH_RULES = {"close": "all_done", "gate": "all_done"}
# The first DAG (check, ingestion, the code binding, bronze, silver, gold, the features base, the wait for every model's route, then the gate that runs after a
# failure too) and the bronze DAG (stage, inventory, load): one chain each, which the last task ends. The first DAG's name is a literal here, as in
# its file; a case keeps it equal to ``training_contract.PIPELINE_DAG``.
FIRST_CHAINS = {
    "pipeline_dag": ("check_dags", "run_ingestion", "bind_code", "run_bronze", "run_silver", "run_gold", "run_features", "await_downstream", "gate"),
    "bronze_dag": ("bronze_stage", "source_objects", "bronze_load"),
}
FIRST_RULES = {"pipeline_dag": {"gate": "all_done"}, "bronze_dag": {}}
# Every shipped DAG that the graph rules cover: the step chains, the first and bronze DAGs, then the one-job chains, then the research DAG.
GRAPH_DAGS = (*PIPELINE_CHAINS, *FIRST_CHAINS, *sorted(COLLAPSED_DAGS), *sorted(RESEARCH_DAGS))


def requirements(dag_id: str) -> tuple[dict[str, frozenset[str]], dict[str, str]]:
    """Return the fixed task dependencies and trigger rules for a supported pipeline."""
    if dag_id == "transform_dag":
        return EXPECTED_UPSTREAM, EXPECTED_RULES
    if dag_id in FIRST_CHAINS:
        chain = FIRST_CHAINS[dag_id]
        return {name: frozenset({chain[index - 1]} if index else ()) for index, name in enumerate(chain)}, FIRST_RULES[dag_id]
    if dag_id in RESEARCH_DAGS:
        return RESEARCH_UPSTREAM, RESEARCH_RULES
    if dag_id in COLLAPSED_DAGS:
        deploy = DEPLOYS.get(dag_id)
        deployed = {} if deploy is None else {deploy: COLLAPSED_UPSTREAM["gate"], "gate": frozenset({deploy})}
        return {**COLLAPSED_UPSTREAM, **deployed, **{name: frozenset({"gate"}) for name in TRIGGERS.get(dag_id, ())}}, {"gate": "all_done"}
    chain = PIPELINE_CHAINS[dag_id]
    upstream = {chain[0]: frozenset(), **{name: frozenset({chain[index - 1]}) for index, name in enumerate(chain) if index}}
    upstream.update({"catalog_release": frozenset(chain), "final_gate": frozenset((*chain, "catalog_release")), "release_run": frozenset({"final_gate"})})
    rules = {name: "all_done" for name in ("catalog_release", "final_gate", "release_run")}
    if dag_id in SLOT_LAUNCHES:
        joined, launches = SLOT_LAUNCHES[dag_id]
        upstream[AWAIT_ALONE_TASK] = upstream[joined]
        upstream[CHOOSE_SLOT_TASK] = frozenset({AWAIT_ALONE_TASK})
        upstream.update(dict.fromkeys(launches, frozenset({CHOOSE_SLOT_TASK})))
        upstream[joined] = frozenset(launches)
        rules[joined] = JOIN_RULE
    if dag_id in CHAIN_TRIGGERS:
        request, trigger = CHAIN_TRIGGERS[dag_id]
        upstream.update({request: frozenset({"release_run"}), trigger: frozenset({request})})
    if dag_id in CHAIN_STARTS:
        upstream[CHAIN_STARTS[dag_id]] = frozenset({"release_run"})
    return upstream, rules


@dataclass(frozen=True)
class TaskNode:
    """One task as the rules see it."""

    upstream: frozenset[str]
    trigger_rule: str = ALL_SUCCESS
    is_setup: bool = False
    is_teardown: bool = False


@dataclass(frozen=True)
class Violation:
    """A broken rule: its code, the task it concerns and what was found."""

    rule: str
    task: str
    detail: str


def reference_graph(dag_id: str = "transform_dag") -> dict[str, TaskNode]:
    """The section 5 graph itself; every rule accepts it."""
    expected, rules = requirements(dag_id)
    return {task: TaskNode(upstream, rules.get(task, ALL_SUCCESS)) for task, upstream in expected.items()}


def graph_from_dag(dag: Any) -> dict[str, TaskNode]:
    """The plain graph of an Airflow DAG object, read through its public attributes only."""
    graph = {}
    for task_id, task in dag.task_dict.items():
        rule = task.trigger_rule
        graph[str(task_id)] = TaskNode(
            frozenset(str(upstream) for upstream in task.upstream_task_ids),
            str(getattr(rule, "value", rule)),
            bool(getattr(task, "is_setup", False)),
            bool(getattr(task, "is_teardown", False)),
        )
    return graph


def cycle_members(graph: dict[str, TaskNode]) -> list[str]:
    """Tasks left after removing every task whose upstream tasks are all removed (Kahn); empty when acyclic."""
    remaining = {task: set(node.upstream) & set(graph) for task, node in graph.items()}
    while True:
        ready = [task for task, upstream in remaining.items() if not upstream]
        if not ready:
            return sorted(remaining)
        for task in ready:
            remaining.pop(task)
        for upstream in remaining.values():
            upstream.difference_update(ready)


def validate_transform_graph(graph: dict[str, TaskNode], dag_id: str = "transform_dag") -> list[Violation]:
    """Every section 5 rule ``graph`` breaks; an empty list means the graph is accepted."""
    expected_upstream, expected_rules = requirements(dag_id)
    violations = [
        Violation("setup_or_teardown", task, "setup task" if node.is_setup else "teardown task")
        for task, node in sorted(graph.items())
        if node.is_setup or node.is_teardown
    ]
    violations += [
        Violation("unknown_upstream", task, f"upstream {name} is not a task")
        for task, node in sorted(graph.items())
        for name in sorted(node.upstream - set(graph))
    ]
    cycle = cycle_members(graph)
    if cycle:
        violations.append(Violation("cycle", cycle[0], f"tasks in or after a cycle: {', '.join(cycle)}"))
    downstream = {upstream for node in graph.values() for upstream in node.upstream}
    leaves = sorted(set(graph) - downstream)
    if dag_id in FIRST_CHAINS:
        last = [FIRST_CHAINS[dag_id][-1]]
    else:
        last = sorted(TRIGGERS.get(dag_id, ())) or (
            sorted([*CHAIN_TRIGGERS[dag_id][1:], *([CHAIN_STARTS[dag_id]] if dag_id in CHAIN_STARTS else [])])
            if dag_id in CHAIN_TRIGGERS
            else ["gate" if dag_id in COLLAPSED_DAGS | RESEARCH_DAGS else "release_run"]
        )
    if leaves != last:
        violations.append(Violation("leaf", ",".join(leaves) or "-", f"{' and '.join(last)} must be the only leaf" + ("s" if len(last) > 1 else "")))
    violations += [Violation("missing_task", task, "required pipeline task absent") for task in expected_upstream if task not in graph]
    violations += [Violation("unexpected_task", task, "not a pipeline task") for task in sorted(set(graph) - set(expected_upstream))]
    for task, expected in expected_upstream.items():
        node = graph.get(task)
        if node is None:
            continue
        if node.upstream != expected:
            missing, extra = sorted(expected - node.upstream), sorted(node.upstream - expected)
            violations.append(Violation("upstream", task, f"missing {missing}, unexpected {extra}"))
        rule = expected_rules.get(task, ALL_SUCCESS)
        if node.trigger_rule != rule:
            violations.append(Violation("trigger_rule", task, f"{node.trigger_rule}, expected {rule}"))
    return violations


# The DAGs with a ``model`` parameter, which show the name of each model beside its key in the trigger form.
MODEL_PARAM_DAGS = ("training_dag", "drift_monitoring_dag", "drift_live_check_dag")
# The DAGs whose text names models: the models that the text of each must show with their names.
DOC_MODELS = {
    **{dag_id: (model,) for dag_id, model in FEATURE_DAGS.items()},
    **dict.fromkeys(MODEL_PARAM_DAGS, MODELS),
    "features_base_dag": MODELS,
    "research_dag": RESEARCH_MODELS,
}


def display_name_violations(dag: Any) -> list[Violation]:
    """Every place where an Airflow DAG shows a model without its display name; reads the DAG's ``dag_id``, names, docs, tags, ``params`` and tasks only.

    A model DAG shows ``Features: m2 Elastic Net`` with the label in its description and doc and the title as a tag. A DAG with a ``model`` parameter shows
    each name in the form. The base DAG shows ``Trigger m2 Elastic Net`` and the label in the doc of each trigger task. Every DAG that names models in its
    doc shows their labels."""
    dag_id = str(dag.dag_id)
    problems: list[str] = []
    doc = str(getattr(dag, "doc_md", None) or "")
    if dag_id in FEATURE_DAGS:
        model = FEATURE_DAGS[dag_id]
        if str(dag.dag_display_name) != features_dag_display_name(model):
            problems.append(f"the DAG shows {dag.dag_display_name!r}, not {features_dag_display_name(model)!r}")
        if model_label(model) not in str(getattr(dag, "description", None) or ""):
            problems.append(f"the description lacks {model_label(model)}")
        if model_title(model) not in set(getattr(dag, "tags", None) or ()):
            problems.append(f"the tags lack {model_title(model)}")
    if dag_id in MODEL_PARAM_DAGS:
        param = dag.params.get_param("model")
        schema = dict(getattr(param, "schema", None) or {})
        # Airflow's Param keeps its help text in ``description``, apart from its JSON schema; a schema description counts too.
        help_text = f"{getattr(param, 'description', None) or ''} {schema.get('description') or ''}"
        expected = model_param_schema()
        if schema.get("enum") != expected["enum"] or schema.get("values_display") != expected["values_display"]:
            problems.append("the model parameter does not show the display name of each model")
        if any(model_label(model) not in help_text for model in MODELS):
            problems.append("the model parameter help lacks a model label")
    if dag_id == "features_base_dag":
        for model in MODELS:
            name = features_trigger_task(model)
            task = dag.task_dict.get(name)
            if task is None:
                problems.append(f"there is no {name} task")
                continue
            if str(task.task_display_name) != trigger_display_name(model):
                problems.append(f"{name} shows {task.task_display_name!r}, not {trigger_display_name(model)!r}")
            if model_label(model) not in str(getattr(task, "doc_md", None) or ""):
                problems.append(f"the doc of {name} lacks {model_label(model)}")
    if dag_id in DOC_MODELS:
        # Markdown shows ``_m2_`` and ``**m2**`` as a bare m2, so emphasis marks at a word's edge are dropped first; ``features_m2_dag`` keeps its underscores.
        shown = re.sub(r"(?<![A-Za-z0-9_])[_*]+(?=\S)|(?<=\S)[_*]+(?![A-Za-z0-9_])", "", doc)
        problems += [
            f"the doc shows {model} without its name" for model in MODELS if re.search(rf"\b{model}\b(?! \({re.escape(MODEL_LABELS[model])}\))", shown)
        ]
    problems += [f"the doc lacks {model_label(model)}" for model in DOC_MODELS.get(dag_id, ()) if model_label(model) not in doc]
    return [Violation("display_name", dag_id, problem) for problem in problems]


def display_name_report(find: Callable[[str], Any]) -> dict[str, dict[str, Any]]:
    """The display name rules on every DAG that shows model keys (``DOC_MODELS``), whether or not the graph rules cover it. ``find`` returns the Airflow DAG
    of an ID, or None; a DAG that is missing is reported as absent."""
    report: dict[str, dict[str, Any]] = {}
    for dag_id in DOC_MODELS:
        dag = find(dag_id)
        found = display_name_violations(dag) if dag is not None else []
        report[dag_id] = {"present": dag is not None, "violations": [{"rule": item.rule, "task": item.task, "detail": item.detail} for item in found]}
    return report
