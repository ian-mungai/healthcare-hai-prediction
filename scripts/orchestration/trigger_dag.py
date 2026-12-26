"""Trigger one ingestion, silver, gold, features, feature store, training, research or serving workflow run on the running stack and wait for its end.

Every wait has a deadline.

Usage::

    .venv/bin/python -m scripts.orchestration.trigger_dag --dag pipeline_dag --mode real --wait-seconds 14400
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag pipeline_dag --mode real --run-id <pipeline run ID> --start-from bronze --wait-seconds 14400
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag bronze_dag --mode real --run-id <bronze run ID> --wait-seconds 14400
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag silver_transform_dag --mode real --wait-seconds 7200
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag ingestion_dag --mode real --run-kind bootstrap --capture-root raw/ --wait-seconds 7200
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag ingestion_dag --mode real --capture-root ingestion_test/<run id>/ --wait-seconds 7200
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag ingestion_retry_dag --mode real --original-run <ingestion run ID> --day 2 --wait-seconds 7200
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag gold_transform_dag --mode real --silver-snapshot-run <silver run id> --wait-seconds 7200
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag features_base_dag --mode real --gold-snapshot-run <gold run id> --wait-seconds 7200
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag training_dag --mode real --model m1 --base-run <base run id> --wait-seconds 14400
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag research_dag --mode real --base-run <base run id> --wait-seconds 14400
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag research_dag --mode real --base-run <base run id> --research-attempt 2 --wait-seconds 14400
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag model_promotion_dag --mode real --hai-type HAI_1 --model-version <version> --wait-seconds 3600
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag serving_deploy_dag --mode real --hai-type HAI_1 --deploy-mode stable --wait-seconds 3600
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag gold_transform_dag --run-id <run id> --status --wait-seconds 60
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag gold_transform_dag --run-id <run id> --settle --wait-seconds 600
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag drift_live_check_dag --mode real --model m2 --hai-type HAI_1 --wait-seconds 3600
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag drift_monitoring_dag --run-id <Airflow run ID> --clear-failed --wait-seconds 600
    .venv/bin/python -m scripts.orchestration.trigger_dag --dag drift_monitoring_dag --mode real --model m6 \\
        --features-run <run> --drift-attempt 2 --wait-seconds 600

A workflow whose job publishes from a producer run requires that run as a run ID, as its form does: gold the silver run, features base the
gold run. A missing or ``latest`` producer run is refused before the secret is read and before any request, and so is a mode the workflow's form
does not accept: after the direct ECS launch every workflow here accepts only ``real`` (model promotion takes promote or rollback as
``--promotion-mode``).

``bronze_dag`` loads one bronze run (a new ``bronze_<hex>`` when ``--run-id`` is absent) and takes no other option. Its run needs the code of its ingestion run
(the same hex), so a new random run ID is refused by the launch preflight by name: name the run of an ingestion run that passed. A hand start activates that DAG
alone.

``pipeline_dag`` is the first DAG, which runs ingestion, bronze, silver, gold and the features base in order and waits for each (a new ``pipeline_<hex>`` run ID
when ``--run-id`` is absent). ``--start-from`` names the first stage to run (one of ``orchestration.training_contract.PIPELINE_STAGES``, ``ingestion`` by
default), and ``--run-kind`` and ``--capture-root`` reach its ingestion stage, checked as for ``ingestion_dag`` (the capture root of a test names an
``ingestion_<hex>`` folder). It takes no producer run: its stages derive their run IDs from its own. The wait ends at ``--wait-seconds``, at most four hours,
and the run goes on in Airflow after it. A hand start first activates every DAG of the pipeline (``orchestration.training_contract.PIPELINE_ACTIVE_DAGS``, the
children before the first DAG), because a fresh deployment creates every DAG paused: it unpauses each DAG that reads paused, once, and reads its pause state
again. It names a DAG that cannot be activated and creates no run. The first DAG itself refuses a run while one of those DAGs is paused.

``drift_live_check_dag`` starts the on-demand live drift check of the Production baseline of ``--model`` and ``--hai-type``. Its form is the run ID (a new
``drift_<model>_<hex>`` when absent), the mode ``real``, the model and the type, and no other option. The run runs the code staged for its own run
(``lakehouse/run_stage/<run ID>/inputs/code.tar.gz`` and ``code.sha256``), so name the run ID of the staged code with ``--run-id``. It starts no other DAG.

``--base-run`` names the run of ``features_base_dag`` whose model set a training or research run uses. The runs of the chain derive from it
(``orchestration/training_contract.py``), so the trigger derives them and refuses any other value: ``training_dag`` takes the training run of its ``--model``
on the features run of that model's set (``--run-id`` and ``--features-run`` may name only those) and sends the base run, so a run of m1, m2, m4 or m6 starts
``research_dag`` itself for the base. Without ``--base-run``, a training run that names ``--features-run`` must be the training run of that features run
(``training_contract.training_chain_problem``), so a run of one base on the features run of another is refused before any call, as the launch preflight
refuses it; ``latest`` names no run. A training run of m1, m2, m4 or m6 must also have the settings of the reservation that the launch store holds under its
run ID, before any call: the drift decision of a base reserves the four training runs of the drift training group before it starts them, the launch preflight
trains a run of the group only with its reserved settings, and a training run of the group on a base with no reservation is refused
(``promotion_chain.reservation_problem``, read from the data bucket with the project profile). The refusal names the reserving drift run and the settings that
differ, never their values. ``research_dag`` takes the research run of the base (``--run-id`` may name only that run). The launch of a run is
terminal once it ended, so a research run that failed cannot start again: ``--research-attempt N`` (2 to 99) starts the research of the same base as a run
of its own, with its own research record and its own promotion chain, and sends the attempt in the conf. Attempt 1, the default, is the run every base has and
sends no attempt. The run ID that is printed is
the research run that ``serving_deploy_dag`` takes as ``--research-run``: a canary needs it, a stable deploy takes none. No other workflow takes ``--base-run``.

``ingestion_dag`` also takes ``--run-kind`` (``bootstrap``, the form's default, or ``monthly``) and ``--capture-root`` (``raw/``, the form's default, or one
``ingestion_test/<run id>/`` folder). Both are checked exactly as the launch preflight checks a publisher request (``require_publisher_request``), before the
secret is read and before any request, and no other workflow takes them. An option left out is left to the form's default.

``ingestion_retry_dag`` retries the files that the monthly run could not fetch. Its form takes no run ID: it takes ``--original-run`` (the ingestion run ID of
the monthly run) and ``--day`` (2 or 3), both required, and ``--capture-root`` as ``ingestion_dag`` does. The retry's own run ID derives from the two
(``ingestion_retry_<hex>_<day>``, ``orchestration.ingestion_schedule.retry_run_id``), so ``--run-id`` may name only that run, and the conf sent carries the
form's parameters and no run ID. Both are checked as the launch preflight checks a retry request, before the secret is read and before any request. A
hand-started retry starts no pipeline run. No other workflow takes these options.

A trigger creates the run before it polls, so a trigger that fails after the create can leave a queued or running run behind. ``--status`` reads the state of
one run (``absent`` when Airflow holds none), its task states and its note, and changes nothing. ``--settle`` pauses the DAG, so the scheduler starts nothing
more of it, marks a run that has not ended failed and reads it again until it is terminal; an absent or ended run is left as it is. Both end at
``--wait-seconds``.

``--marker`` stores a note on the new run, which a run read (``--status``) returns, so that a reader can tell the run from one that another actor created
with the same run ID (that request meets HTTP 409). ``--require-active`` makes a start refuse a DAG that reads paused, and never unpauses one. ``--active``
reads whether the DAG (every DAG of the pipeline for the first DAG) reads active and changes nothing. ``--runs`` reads the same and lists every run of the
DAG with its state, note and submitted conf, and the audit log rows that can record a change of its pause state (``pause_events``: the rows of the closed
list ``PAUSE_EVENTS`` whatever DAG or DAG regex they name), and changes nothing. A listing or filter that cannot be read whole, a run of another DAG and a
row of an event its filter does not name are left out and named in ``unread`` (the closed list ``unread_reasons``); every row read is still printed.
``--runs`` prints ``audit_id``: with ``--since`` and ``--after-id`` (always together) the runs changed in the window from ``--since`` and the audit log
rows whose row ID is above ``--after-id``, whatever their time; with neither, every run and the audit log rows after the ID of the audit log's newest row,
which it reads first of all (the ID it prints). The audit log's row ID is its own order: a time never places an audit row. A filter's newest page that does
not reach ``--after-id`` is not read whole. ``--runs`` also prints ``clock``: each reply the command received, with its Date header's text (null when it held
none or more than one) and this machine's wall clock when it came, so that a reader can measure whether the server's clock and this machine's agree (this
command trusts neither).
``--activate`` is the operator's activation alone: it unpauses each of those DAGs that reads paused, once, creates no run and exits 1 when its final read
of any of them reads paused.

``--clear-failed`` runs the failed tasks of one failed run again, in the same run. A launch that the preflight refuses (a launch hold, a code archive that is
not staged yet) writes no claim, so the run and job launch when the cause is gone; a launch that was claimed and ended is terminal and needs a new run
(``--research-attempt`` for research). The command unpauses the DAG, clears the tasks that failed and the tasks that never ran because of them, and prints the
run's state and the cleared task IDs. It refuses a run that is absent, queued, running or successful and a failed run with no failed task, and clears nothing
then. It takes ``--dag drift_monitoring_dag``, which only a features DAG starts, and the Airflow run ID of a run that a DAG started
(``drift_ols_<hex>``). The trigger starts the drift DAG by hand only with ``--drift-attempt N`` (2 to 99): the launch of a drift run is
terminal once it ended, so the drift check of a model run that failed starts again as a run of its own, with ``--model`` and the model run's ``--features-run``.
The attempt must be above the features run's own, or its ID would be the one of a first drift check. The run ID derives from the features run and the
attempt (``model_drift_run_id``), the conf carries the attempt, the run runs the code staged for its own run
(``lakehouse/run_stage/<run ID>/inputs/code.tar.gz`` and ``code.sha256``) and the training run it may start runs the same code. A later attempt of m1, m2,
m4 or m6 starts no training, because those four train together from their first drift runs only. Attempt 1, the default, is the run the features DAG starts and
is never started by hand.

The session's Airflow token secret is read from Parameter Store into memory (the supervisor stores it at ``up``); a short token is signed from it
and sent only to the loopback API port. Nothing is written but one line of JSON on standard output: the run ID, the end state and the task states.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from collections import Counter
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

from orchestration.ecs_launch import LaunchRefused, S3LaunchStore, launch_record_prefix
from orchestration.ecs_preflight import load_tables, require_publisher_request
from orchestration.ingestion_schedule import RETRY_KIND, retry_run_id
from orchestration.interface import SubmissionRequest
from orchestration.promotion_chain import reservation, reservation_problem
from orchestration.training_contract import DAGS as TRAINING_DAGS
from orchestration.training_contract import (
    HAI_TYPES,
    LAUNCH_LANES,
    MODEL_NAMES,
    MODELS,
    PIPELINE_ACTIVE_DAGS,
    PIPELINE_DAG,
    PIPELINE_RUN,
    PIPELINE_STAGES,
    RESEARCH_MODELS,
    RETRY_FIRST_DAY,
    RETRY_LAST_DAY,
    base_run_of,
    chain_layer_run,
    compose_run_id,
    drift_attempt_of,
    group_training_run,
    model_choices,
    model_features_run_id,
    new_run_hex,
    parameters_for,
    research_attempt_of,
    research_run_id,
    reservation_scope,
    retry_drift_run_id,
    run_id_parts,
    serving_parameters_for,
    trained_run_id,
    training_chain_problem,
    training_family,
)
from orchestration.training_contract import RUN_ID as RUN_ID_PATTERN
from scripts.command_flags import Once
from scripts.infrastructure import secret_store
from scripts.orchestration.airflow_api import TERMINAL_RUN_STATES, AirflowApi, AirflowApiError, PartialListing

REPO_ROOT = Path(__file__).resolve().parents[2]
PLATFORM_FILE = REPO_ROOT / "config/orchestration/platform.json"
# The producer-run parameter each workflow's form requires, by workflow.
PRODUCER_RUNS = {"gold_transform_dag": "silver_snapshot_run", "features_base_dag": "gold_snapshot_run"}
RESEARCH_DAG = "research_dag"
SERVING_DAG = "serving_deploy_dag"
LIVE_DAG = "drift_live_check_dag"
DRIFT_DAG = "drift_monitoring_dag"
# The options of each workflow's form besides the mode and the wait, by the name of their argument. A workflow takes no other option: one that is given and is
# not here is refused before the secret is read, whatever its value and even when it equals the default.
BRONZE_DAG = "bronze_dag"
RETRY_DAG = "ingestion_retry_dag"
ACCEPTED_OPTIONS = {
    BRONZE_DAG: {"run_id"},
    PIPELINE_DAG: {"run_id", "start_from", "run_kind", "capture_root"},
    "ingestion_dag": {"run_id", "run_kind", "capture_root"},
    RETRY_DAG: {"run_id", "original_run", "day", "capture_root"},
    "silver_transform_dag": {"run_id"},
    "gold_transform_dag": {"run_id", "silver_snapshot_run"},
    "features_base_dag": {"run_id", "gold_snapshot_run"},
    "training_dag": {"run_id", "base_run", "features_run", "population", "hai_types", "trigger", "mlflow", "model"},
    "research_dag": {"run_id", "base_run", "research_attempt", "population", "hai_types", "mlflow"},
    "model_promotion_dag": {"run_id", "hai_type", "model_version", "promotion_mode", "mlflow"},
    "serving_deploy_dag": {"run_id", "hai_type", "deploy_mode", "research_run"},
    LIVE_DAG: {"run_id", "model", "hai_type"},
    DRIFT_DAG: {"run_id", "model", "features_run", "drift_attempt", "mlflow"},
}
# The options that have a default. They are unset after parsing, so that the ones the caller gave are known, and take their default afterwards.
OPTION_DEFAULTS: dict[str, Any] = {"population": "primary", "hai_types": list(HAI_TYPES), "trigger": "manual", "mlflow": "aws", "promotion_mode": "promote"}
OPTION_NAMES = (
    "run_id",
    "start_from",
    "silver_snapshot_run",
    "run_kind",
    "capture_root",
    "original_run",
    "day",
    "gold_snapshot_run",
    "base_run",
    "features_run",
    "research_attempt",
    "drift_attempt",
    "population",
    "hai_types",
    "trigger",
    "mlflow",
    "model",
    "hai_type",
    "model_version",
    "promotion_mode",
    "deploy_mode",
    "research_run",
)
FAILED_TASK_STATES = ("failed", "upstream_failed")
# The workflows whose form takes the closed training parameters of the contract (``parameters_for``).
PARAMETER_DAGS = (*TRAINING_DAGS, RESEARCH_DAG)
DAGS = (
    PIPELINE_DAG,
    BRONZE_DAG,
    "ingestion_dag",
    RETRY_DAG,
    "silver_transform_dag",
    "gold_transform_dag",
    "features_base_dag",
    *PARAMETER_DAGS,
    SERVING_DAG,
    LIVE_DAG,
)
# The modes each workflow's form accepts. A workflow the table does not name takes MODES.
FORM_MODES = {dag: ("real",) for dag in DAGS}
MODES = ("real",)
# The form defaults of ingestion_dag, which stand for an option that is left out when the pair is checked.
PUBLISHER_DEFAULTS = {"run_kind": "bootstrap", "capture_root": "raw/"}
RUN_ID = re.compile(RUN_ID_PATTERN)
MARKER = re.compile(r"[A-Za-z0-9_:.-]{1,200}")
SINCE_FORM = "%Y-%m-%dT%H:%M:%SZ"  # the window start of --runs, a UTC time to the second
# The Airflow run ID of a run is its run ID (the research DAG's run that a training run triggers is research_<model>_<hex>, which is a run ID of the form too).
AIRFLOW_RUN_ID = RUN_ID
MAX_WAIT_SECONDS = 4 * 3600
POLL_SECONDS = 2.0
STATUS_CAUSE = re.compile(r"[A-Z]+ /\S*: (status [0-9]{3})(?:: .*)?", re.DOTALL)
DEADLINE_CAUSE = re.compile(r"[A-Z]+ /\S*: the deadline of the read passed")
TRANSPORT_CAUSE = re.compile(r"[A-Z]+ /\S*: ([A-Za-z]+)")
INCOMPLETE_CAUSE = re.compile(r"the task list of run \S+ is incomplete")


class TriggerError(RuntimeError):
    """A refused request or a run that did not end well; the message names the run and the cause, never a secret."""


# The DAGs a hand start activates before it creates its run: the first DAG needs every DAG of the pipeline active, and a fresh deployment creates each paused.
# The first DAG comes last, so it never runs before its children can. Any other workflow activates itself alone.
ACTIVATION = {PIPELINE_DAG: (*(dag for dag in PIPELINE_ACTIVE_DAGS if dag != PIPELINE_DAG), PIPELINE_DAG)}
HAND_START_NAMES = {
    PIPELINE_DAG: PIPELINE_RUN,
    BRONZE_DAG: "bronze",
    "ingestion_dag": "ingestion",
    "silver_transform_dag": "silver",
    "gold_transform_dag": "gold",
    "features_base_dag": "features",
    "research_dag": "research",
    "model_promotion_dag": "promotion",
    SERVING_DAG: "serving",
}


def new_run_id(dag: str, model: str | None = None) -> str:
    """The run ID of a run started by hand: the workflow's name and a fresh random hex (a training run adds its model's name, and so does the live drift
    check, which is a drift run of its model: ``drift_<model>_<hex>``)."""
    if dag == LIVE_DAG:
        if model not in MODELS:
            raise TriggerError(live_refusal())
        return compose_run_id("drift", new_run_hex(), 1, MODEL_NAMES[model])
    if dag == "training_dag":
        if model not in MODELS:
            raise TriggerError(f"refused: a training run needs --model, one of {model_choices()}")
        return compose_run_id("training", new_run_hex(), 1, MODEL_NAMES[model])
    if dag not in HAND_START_NAMES:
        raise TriggerError(f"refused: {dag} has no run ID of its own to make")
    return compose_run_id(HAND_START_NAMES[dag], new_run_hex())


def run_conf(
    dag: str,
    mode: str,
    run_id: str,
    silver_snapshot_run: str | None,
    training: dict[str, Any] | None = None,
    gold_snapshot_run: str | None = None,
    run_kind: str | None = None,
    capture_root: str | None = None,
    start_from: str | None = None,
    original_run: str | None = None,
    day: int | None = None,
) -> dict[str, Any]:
    """The validated configuration of one run. Gold names the committed silver run it reads, features and feature store the gold run; the others name
    none. Ingestion may name its run kind and capture root, which the launch preflight checks again, and the first DAG takes them for its ingestion stage and
    the stage a run starts from. The retry DAG names the original run and the day instead, with the capture root, and no run kind."""
    if dag not in DAGS or not RUN_ID.fullmatch(run_id):
        raise TriggerError(f"refused: unknown workflow or run ID ({dag!r}, {run_id!r})")
    accepted = FORM_MODES.get(dag, MODES)
    if mode not in accepted:
        raise TriggerError(f"refused: {dag} accepts only the mode its form offers ({', '.join(accepted)}), not {mode!r}")
    conf: dict[str, Any] = {"run_id": run_id, "mode": mode}
    given_publisher = {"run_kind": run_kind, "capture_root": capture_root}
    if dag == "ingestion_dag":
        conf |= publisher_conf(dag, mode, run_id, given_publisher)
    elif dag == BRONZE_DAG:
        if run_id_parts(run_id).name != "bronze":
            raise TriggerError(f"refused: {dag} takes a bronze run ID, not {run_id!r}")
        if any(value is not None for value in given_publisher.values()):
            raise TriggerError(
                f"refused: {dag} takes no run kind and no capture root; ingestion_dag and {PIPELINE_DAG} take both, {RETRY_DAG} takes a capture root"
            )
    elif dag == RETRY_DAG:
        if run_kind is not None:
            raise TriggerError(f"refused: {dag} takes no run kind, its kind is {RETRY_KIND}")
        conf |= retry_conf(mode, run_id, original_run, day, capture_root)
    elif dag == PIPELINE_DAG:
        if run_id_parts(run_id).name != PIPELINE_RUN:
            raise TriggerError(f"refused: {dag} takes a {PIPELINE_RUN} run ID, not {run_id!r}")
        conf |= publisher_conf("ingestion_dag", mode, chain_layer_run("ingestion", run_id), given_publisher)
        if start_from is not None:
            if start_from not in PIPELINE_STAGES:
                raise TriggerError(f"refused: the start stage is one of {', '.join(PIPELINE_STAGES)}, not {start_from!r}")
            conf["start_from"] = start_from
    elif any(value is not None for value in given_publisher.values()):
        raise TriggerError(
            f"refused: {dag} takes no run kind and no capture root; ingestion_dag and {PIPELINE_DAG} take both, {RETRY_DAG} takes a capture root"
        )
    if start_from is not None and dag != PIPELINE_DAG:
        raise TriggerError(f"refused: {dag} takes no start stage, only {PIPELINE_DAG} does")
    if dag in (*PARAMETER_DAGS, SERVING_DAG, LIVE_DAG) and (silver_snapshot_run is not None or gold_snapshot_run is not None):
        raise TriggerError("refused: a training, research, serving or live drift workflow reads no silver or gold snapshot run")
    if dag == LIVE_DAG:
        conf.update(live_conf(training or {}))
        return conf
    if dag == SERVING_DAG:
        conf.update(serving_conf(training or {}))
        return conf
    if dag in PARAMETER_DAGS:
        try:
            # A DAG step launches on AWS through the direct launch library, so only the aws MLflow lane is accepted (local is refused by name).
            selected = parameters_for(dag, training or {}, LAUNCH_LANES)
        except ValueError as error:
            raise TriggerError(f"refused: {error}") from None
        if dag == "training_dag" and (problem := training_chain_problem(run_id, selected)):
            raise TriggerError(f"refused: {problem}")
        if dag == "model_promotion_dag":
            conf.update({name: value for name, value in selected.items() if name != "promotion_mode"})
            conf["mode"] = selected["promotion_mode"]
        else:
            conf.update(selected)
        return conf
    if training is not None:
        raise TriggerError("refused: training parameters belong only to training, research and serving workflows")
    given = {"silver_snapshot_run": silver_snapshot_run, "gold_snapshot_run": gold_snapshot_run}
    needed = PRODUCER_RUNS.get(dag)
    for name, value in given.items():
        if name != needed and value is not None:
            raise TriggerError(f"refused: {dag} reads no {name.replace('_', ' ')}")
    if needed is not None:
        value = given[needed]
        flag = "--" + needed.replace("_", "-")
        if value is None or not RUN_ID.fullmatch(value):
            raise TriggerError(f"refused: {dag} needs {flag} as a run ID (not latest), the producer run its job publishes from; got {value!r}")
        conf[needed] = value
    return conf


def serving_conf(given: dict[str, Any]) -> dict[str, str]:
    """The request of a deploy: the type and the mode as the serve family's closed request takes them, and the research run. A canary names a research run
    ID, as the serve preflight needs its record to derive the challenger; a stable deploy names none and leaves ``latest`` to the form."""
    try:
        closed = serving_parameters_for({name: given.get(name) for name in ("hai_type", "deploy_mode")})
    except ValueError as error:
        raise TriggerError(f"refused: serving: {error}") from None
    research = given.get("research_run")
    if closed["deploy_mode"] == "canary":
        if research is None or not RUN_ID.fullmatch(research):
            raise TriggerError(
                f"refused: a canary deploy needs --research-run as a research run ID (not latest), the run whose record names the challenger; got {research!r}"
            )
        return {**closed, "research_run": research}
    if research is not None:
        raise TriggerError("refused: a stable deploy deploys the Production version and takes no research run")
    return {**closed, "research_run": "latest"}


def live_conf(given: dict[str, Any]) -> dict[str, str]:
    """The form of the live drift check: the model and the HAI type of the Production baseline it checks, each of the contract (the form's own choices)."""
    model, hai_type = given.get("model"), given.get("hai_type")
    if model not in MODELS or hai_type not in HAI_TYPES:
        raise TriggerError(live_refusal())
    return {"model": str(model), "hai_type": str(hai_type)}


def live_refusal() -> str:
    return f"refused: the live drift check needs --model, one of {model_choices()}, and --hai-type, one of {', '.join(HAI_TYPES)}"


def base_run_plan(
    dag: str, base_run: str | None, model: str | None, run_id: str | None, features_run: str | None, research_attempt: int | None = None
) -> tuple[str | None, str | None, dict[str, str]]:
    """The run ID, the features run and the extra conf that a base run fixes for a training or research run.

    The training run of a model on a base run, the features run of its set and the research run are the runs the features, drift and training DAGs derive
    from the base run, so a run that names any other ID would belong to no chain. A value left out is derived; a value that is named must be the derived one.
    The research run is also derived from the research attempt, which only ``research_dag`` takes and which needs the base run it derives from.
    """
    if research_attempt is not None and dag != RESEARCH_DAG:
        raise TriggerError(f"refused: {dag} takes no research attempt, only {RESEARCH_DAG} does")
    if research_attempt is not None and base_run is None:
        raise TriggerError("refused: a research attempt needs --base-run, the base run whose research run it derives")
    if base_run is None:
        return run_id, features_run, {}
    if dag not in (*TRAINING_DAGS[:1], RESEARCH_DAG):
        raise TriggerError(f"refused: {dag} takes no base run, only training_dag and research_dag do")
    if not RUN_ID.fullmatch(base_run):
        raise TriggerError(f"refused: --base-run must be the run ID of a features base run (features_<hex>), not {base_run!r}")
    if dag == RESEARCH_DAG:
        try:
            derived, features, extra = research_run_id(base_run, 1 if research_attempt is None else research_attempt), features_run, {}
        except ValueError as error:
            raise TriggerError(f"refused: --research-attempt: {error}") from None
    else:
        if model not in MODELS:
            raise TriggerError(f"refused: --base-run needs --model, one of {model_choices()}, to derive the training run")
        derived, features, extra = trained_run_id(base_run, model), model_features_run_id(base_run, model), {"base_run": base_run}
        if features_run is not None and features_run != features:
            raise TriggerError(f"refused: with --base-run the features run is the one of the model's set, {features}, not {features_run!r}")
    if run_id is not None and run_id != derived:
        raise TriggerError(f"refused: with --base-run the run ID is the derived run {derived}, not {run_id!r}")
    return derived, features, extra


def publisher_conf(dag: str, mode: str, run_id: str, given: dict[str, str | None]) -> dict[str, str]:
    """The run kind and capture root that were named, after the pair that the run would use passes the preflight's own check of a publisher request."""
    pair = {name: PUBLISHER_DEFAULTS[name] if value is None else value for name, value in given.items()}
    request = SubmissionRequest(
        "publisher_run", run_id, mode, 1, dag, "trigger", "manual__trigger", publisher={"kind": pair["run_kind"], "capture_root": pair["capture_root"]}
    )
    try:
        require_publisher_request(request)
    except LaunchRefused as error:
        raise TriggerError(f"refused: {error}") from None
    return {name: value for name, value in given.items() if value is not None}


def retry_run_plan(run_id: str | None, original_run: str | None, day: int | None) -> str:
    """The run ID of the retry of ``original_run`` on ``day``, which is the only run ID a retry may name. A retry needs both and refuses any other."""
    if original_run is None or day is None:
        raise TriggerError(f"refused: {RETRY_DAG} needs --original-run, the ingestion run ID it retries, and --day, day {RETRY_FIRST_DAY} or {RETRY_LAST_DAY}")
    try:
        derived = retry_run_id(original_run, day)
    except ValueError as error:
        raise TriggerError(f"refused: {error}") from None
    if run_id is not None and run_id != derived:
        raise TriggerError(f"refused: the retry of {original_run} on day {day} is {derived}, the derived run; --run-id may name only that run")
    return derived


def retry_conf(mode: str, run_id: str, original_run: str | None, day: int | None, capture_root: str | None) -> dict[str, Any]:
    """The form's parameters of a retry (the original run, the day and the capture root when named), after the request that they make passes the preflight's
    own check of a retry request."""
    root = PUBLISHER_DEFAULTS["capture_root"] if capture_root is None else capture_root
    publisher = {"kind": RETRY_KIND, "capture_root": root, "original_run": original_run, "day": day}
    try:
        require_publisher_request(SubmissionRequest("publisher_run", run_id, mode, 1, RETRY_DAG, "trigger", "manual__trigger", publisher=publisher))
    except LaunchRefused as error:
        raise TriggerError(f"refused: {error}") from None
    conf: dict[str, Any] = {"original_run": original_run, "day": day}
    return conf if capture_root is None else conf | {"capture_root": capture_root}


def api_port() -> int:
    """The loopback port of the Airflow API from the committed platform configuration."""
    return int(json.loads(PLATFORM_FILE.read_text())["listeners"]["airflow_api"]["port"])


def safe_cause(error: Exception) -> str:
    """The part of an API error that is safe to print: the HTTP status, a fixed cause or an exception class name, never a response body."""
    text = str(error)
    if found := STATUS_CAUSE.fullmatch(text):
        return f"HTTP {found[1]}"
    if DEADLINE_CAUSE.fullmatch(text):
        return "the wait deadline passed"
    if found := TRANSPORT_CAUSE.fullmatch(text):
        return f"the request failed ({found[1]})"
    if INCOMPLETE_CAUSE.fullmatch(text):
        return text
    return "the API answered in an unexpected way"


def wait_for_end(api: AirflowApi, dag: str, run_id: str, deadline: float, wait_seconds: float) -> dict[str, object]:
    """Poll until the run is in a terminal state; every request and sleep stops at the deadline and a state read after it is refused."""
    last = "not read"
    while True:
        expired = TriggerError(f"{dag} run {run_id}: not ended within {wait_seconds:g} s (last state {last})")
        if time.monotonic() >= deadline:
            raise expired
        record = api.run(dag, run_id)
        if time.monotonic() >= deadline:
            raise expired
        if record["state"] in TERMINAL_RUN_STATES:
            return record
        last = str(record["state"])
        time.sleep(max(min(POLL_SECONDS, deadline - time.monotonic()), 0.0))


def drift_attempt_conf(args: argparse.Namespace) -> dict[str, Any]:
    """The conf of a later attempt's drift run: the features DAG's conf for attempt 1 plus the attempt. Every refusal comes before the secret is read."""
    try:
        attempt = drift_attempt_of(args.drift_attempt)
    except ValueError as error:
        raise TriggerError(f"refused: --drift-attempt: {error}") from None
    if args.model not in MODELS:
        raise TriggerError(f"refused: a drift attempt needs --model, one of {model_choices()}")
    if args.features_run is None or not RUN_ID.fullmatch(args.features_run):
        raise TriggerError("refused: a drift attempt needs --features-run, the features run ID of the model's set (not latest)")
    if args.mlflow != "aws":
        raise TriggerError("refused: the drift check runs on AWS, so --mlflow aws is the only lane")
    given = {"--base-run": args.base_run, "--research-attempt": args.research_attempt, "--silver-snapshot-run": args.silver_snapshot_run}
    given |= {"--gold-snapshot-run": args.gold_snapshot_run, "--run-kind": args.run_kind, "--capture-root": args.capture_root}
    given |= {"--hai-type": args.hai_type, "--model-version": args.model_version, "--deploy-mode": args.deploy_mode, "--research-run": args.research_run}
    given |= {"--original-run": args.original_run, "--day": args.day}
    extra = sorted(name for name, value in given.items() if value is not None)
    if extra:
        raise TriggerError(f"refused: {DRIFT_DAG} takes only --model, --features-run, --drift-attempt and --run-id, not {', '.join(extra)}")
    try:
        derived = retry_drift_run_id(args.features_run, attempt)
    except ValueError as error:
        raise TriggerError(f"refused: --drift-attempt: {error}") from None
    if args.run_id is not None and args.run_id != derived:
        raise TriggerError(f"refused: the run of drift attempt {attempt} on {args.features_run} is {derived}, the derived run; --run-id may name only that run")
    return {"run_id": derived, "mode": args.mode, "mlflow": "aws", "model": args.model, "features_run": args.features_run, "drift_attempt": attempt}


def require_accepted_options(dag: str, given: set[str]) -> None:
    """Refuse every option that was given and that the form of ``dag`` does not take."""
    extra = sorted(given - ACCEPTED_OPTIONS[dag])
    if extra:
        takes = ", ".join("--" + name.replace("_", "-") for name in sorted(ACCEPTED_OPTIONS[dag]))
        raise TriggerError(
            f"refused: {dag} takes only --mode, --wait-seconds{', ' + takes if takes else ''}, not {', '.join('--' + name.replace('_', '-') for name in extra)}"
        )


def since_form(value: str) -> bool:
    try:
        return datetime.strptime(value, SINCE_FORM).strftime(SINCE_FORM) == value
    except ValueError:
        return False


def not_activated(dag_id: str, cause: str) -> TriggerError:
    return TriggerError(f"refused: {dag_id} cannot be activated ({cause}), so no run was created")


BINDINGS: dict[str, tuple[tuple[str, str, str], ...]] = {  # each reply's members that must echo its request: (member, the request value, how)
    "DAG record": (("dag_id", "dag", "equals"),),
    "DAG run row": (("dag_id", "dag", "equals"),),
    "audit row": (("event", "filter", "holds"),),  # the audit log's event filter matches a part of an event name
}
RELATIONS: dict[str, Callable[[Any, str], bool]] = {
    "equals": lambda got, want: got == want,
    "holds": lambda got, want: isinstance(got, str) and want in got,
}


def unbound(kind: str, reply: dict[str, Any], asked: dict[str, str]) -> list[str]:
    """The members of one reply of ``kind`` that do not meet the request it answers (``BINDINGS``), by name: never a value."""
    return [f"the {kind}'s {member} does not meet the {want}" for member, want, how in BINDINGS[kind] if not RELATIONS[how](reply.get(member), asked[want])]


def reads_paused(api: AirflowApi, dag_id: str) -> bool:
    """The DAG's pause state as Airflow reads it now, from a record bound to the DAG asked for (a record of another DAG is refused)."""
    record: Any = api.dag(dag_id)
    if record is not None and not isinstance(record, dict):
        raise not_activated(dag_id, "Airflow answered the read of it with no DAG record")
    if record is not None and unbound("DAG record", record, {"dag": dag_id}):
        raise not_activated(dag_id, "Airflow answered the read of it with the record of another DAG")
    paused = None if record is None else record.get("is_paused")
    if not isinstance(paused, bool):
        raise not_activated(dag_id, "Airflow reads no pause state of it")
    return paused


def activate(api: AirflowApi, dags: tuple[str, ...]) -> None:
    """Activate each DAG in turn. Only a DAG that reads paused is unpaused, with one request, and the pause state read afterwards decides what that request
    did, whatever it answered. A DAG that cannot be read or still reads paused is named and nothing is created after it."""
    for dag_id in dags:
        try:
            if not reads_paused(api, dag_id):
                continue
            cause = "it still reads paused"
            try:
                api.unpause(dag_id)
            except AirflowApiError as error:
                cause = safe_cause(error)
            if reads_paused(api, dag_id):
                raise not_activated(dag_id, cause)
        except AirflowApiError as error:
            raise not_activated(dag_id, safe_cause(error)) from None


def activation_command(dag: str) -> str:
    return f".venv/bin/python -m scripts.orchestration.trigger_dag --dag {dag} --activate --wait-seconds 60"


def require_active(api: AirflowApi, dag: str, dags: tuple[str, ...]) -> None:
    """Refuse, and change no pause state, when a DAG reads paused or cannot be read."""
    for dag_id in dags:
        try:
            paused = reads_paused(api, dag_id)
        except AirflowApiError as error:
            raise not_activated(dag_id, safe_cause(error)) from None
        if paused:
            raise TriggerError(
                f"refused: {dag_id} reads paused and --require-active never unpauses it, so no run was created; activate it first: {activation_command(dag)}"
            )


PAUSE_EVENTS = ("patch_dag", "patch_dags", "bulk_dags", "cli_dag_pause", "cli_dag_unpause")  # Airflow 3.4.1: the routes and CLI commands that set is_paused


RUNS_UNREAD = "the DAG run listing was not read whole"
RUNS_OTHER_DAG = "the DAG run listing answered a run of another DAG"
PAUSE_UNREAD = "the pause state of the DAG was not read"


def filter_unread(name: str) -> str:
    return f"the audit log filter {name} was not read whole"


def filter_other_event(name: str) -> str:
    return f"the audit log filter {name} answered a row of an event it does not name"


def filter_row_twice(name: str) -> str:
    return f"the audit log filter {name} answered one row ID twice"


FILTERS_APART = "the audit log filters answered one row ID as different rows"


def unread_reasons() -> tuple[str, ...]:
    """Every reason ``--runs`` can name in ``unread``: its reader takes these and no other."""
    return (
        RUNS_UNREAD,
        RUNS_OTHER_DAG,
        PAUSE_UNREAD,
        *(filter_unread(name) for name in PAUSE_EVENTS),
        *(filter_other_event(name) for name in PAUSE_EVENTS),
        *(filter_row_twice(name) for name in PAUSE_EVENTS),
        FILTERS_APART,
    )


def answered_rows(read: Any, unread: list[str], why: str) -> list[Any]:
    """The rows of one listing's one page: all of them, or those of a page that could not be shown complete, with ``why`` added to ``unread``."""
    try:
        found: list[Any] = read()
    except PartialListing as error:
        unread.append(why)
        return error.rows
    return found


def row_identity(row: object) -> str:
    """One answered row as its canonical JSON text: the same members with the same JSON types (``1`` is not ``true`` or ``1.0``, which Python's ``==`` and
    ``in`` read as equal), whatever the order of its keys."""
    return json.dumps(row, sort_keys=True, separators=(",", ":"))


def pause_events(api: AirflowApi, unread: list[str], after_id: int) -> list[object]:
    """The audit log rows whose event is one of the closed list ``PAUSE_EVENTS`` (the API's ``patch_dag``, ``patch_dags`` and ``bulk_dags``, the CLI's
    ``dags pause`` and ``dags unpause``), whatever DAG, DAG regex or none each names (the reader judges which can change its DAG), oldest first, that were
    written after the row ``after_id``: those whose row ID is above it, whatever their time (the ID is the log's own order, so a clock that stepped back
    leaves no row out). The audit log's event filter matches a part of a name, and each filter reads its newest page (``AirflowApi.events``). Each filter's
    answer is checked for row identity on its raw rows first, before any row is left out: one row ID in two rows names the filter in ``unread``. Each row is
    then bound to its filter (``unbound``): a row whose event the filter does not name is left out and the filter named in ``unread``, as is a filter
    whose page is not read whole or does not reach ``after_id`` (its rows read are kept). A row at or below ``after_id`` is the page's proof of reach and
    is left out. A row bound to its filter whose event is a text outside the closed list is no pause row and is left out. A row that an earlier filter
    answered alike is printed once; a row that one filter answers more than once is printed each time, so its reader refuses the repeat. One row ID that
    two filters answer as different rows (compared on the raw rows of all filters, before any is left out, as canonical JSON with the JSON types:
    ``try_number`` 1 and true are different rows; identical copies from overlapping filters agree) names ``FILTERS_APART`` in ``unread``. No other row is
    dropped: a row that is not an object, lacks a field or repeats another row's ID is printed as answered, so its reader counts it as one unread row."""
    found: list[object] = []
    raw: dict[int, str] = {}
    for name in PAUSE_EVENTS:
        answered = answered_rows(lambda name=name: api.events(name, after_id=after_id), unread, filter_unread(name))
        ids = [item["event_log_id"] for item in answered if isinstance(item, dict) and type(item.get("event_log_id")) is int]
        if len(set(ids)) < len(ids):
            unread.append(filter_row_twice(name))
        identities = [row_identity(item) for item in answered]
        for item, identity in zip(answered, identities, strict=True):
            if isinstance(item, dict) and type(item.get("event_log_id")) is int and raw.setdefault(item["event_log_id"], identity) != identity:
                unread.append(FILTERS_APART)
        earlier = {row_identity(item) for item in found}
        copies = Counter(identities)
        for item, identity in zip(answered, identities, strict=True):
            event = item.get("event") if isinstance(item, dict) else None
            if isinstance(event, str) and unbound("audit row", item, {"filter": name}):
                unread.append(filter_other_event(name))
                continue
            if isinstance(item, dict) and type(item.get("event_log_id")) is int and item["event_log_id"] <= after_id:
                continue
            if isinstance(event, str) and event not in PAUSE_EVENTS:
                continue
            if copies[identity] > 1 or identity not in earlier:
                found.append(item)
    fields = {"id": "event_log_id", "when": "when", "event": "event", "dag_id": "dag_id", "extra": "extra"}
    rows = [listed_row(item, fields) if isinstance(item, dict) else item for item in found]
    return sorted(rows, key=lambda row: (0, row["id"]) if isinstance(row, dict) and type(row.get("id")) is int else (1, 0))


def pause_state(api: AirflowApi, dags: tuple[str, ...], unread: list[str]) -> bool | None:
    """Whether every DAG reads active, or None with ``PAUSE_UNREAD`` in ``unread`` when a pause state cannot be read (a record of another DAG, no pause state,
    a failed read): the runs and the audit log are still read, so what they show is kept."""
    try:
        return not any(reads_paused(api, dag_id) for dag_id in dags)
    except (TriggerError, AirflowApiError):
        unread.append(PAUSE_UNREAD)
        return None


def listed_row(item: dict[str, Any], fields: dict[str, str]) -> dict[str, object]:
    """One row of the listing as the API answered it, each named field present only when the answer holds it: a row that lacks one is printed without
    it, so its reader refuses that row alone and still reads every other row."""
    return {name: item[key] for name, key in fields.items() if key in item}


def activity(action: str, dag: str, api: AirflowApi, since: str | None = None, after_id: int | None = None) -> dict[str, object]:
    """``active`` reads whether every DAG a start of ``dag`` needs reads active. ``activate`` first unpauses each one that reads paused. ``runs`` also lists
    the runs of ``dag`` with their states, notes and submitted confs, and the audit log rows that can record a change of its pause state. With ``since``
    (always given with ``after_id``), only the runs changed in the window from it are read: the runs are read whole without it. The audit log is read by
    its own row IDs and never by time: ``audit_id`` prints the ID after which its rows are read, ``after_id``, or with none the ID of the audit log's newest
    row, read first of every request (``AirflowApi.newest_event_id``; 0 for an empty log), so every row written after this read has a greater ID.
    ``window_start`` prints the window of the runs: ``since``, the server's own time of its first reply (``AirflowApi.window_start``), or null when that
    reply gave no usable time. ``clock`` prints every reply's Date header and this machine's wall clock (``AirflowApi.clock_readings``)."""
    dags = ACTIVATION.get(dag, (dag,))
    try:
        if action == "activate":
            activate(api, dags)
        if action != "runs":
            return {"dag": dag, "active": not any(reads_paused(api, dag_id) for dag_id in dags)}
        unread: list[str] = []
        audit_id = after_id if after_id is not None else api.newest_event_id()  # the first read: every row written after it has a greater ID
        found: dict[str, object] = {"dag": dag, "active": pause_state(api, dags, unread), "audit_id": audit_id}
        window = since if since is not None else api.window_start()  # read before any listing request: the first reply came before every row it can name
        found["window_start"] = window
        rows = answered_rows((lambda: api.runs(dag)) if since is None else (lambda: api.runs(dag, since=since)), unread, RUNS_UNREAD)
        if any(isinstance(item, dict) and unbound("DAG run row", item, {"dag": dag}) for item in rows):
            unread.append(RUNS_OTHER_DAG)
        found["runs"] = [  # a row that is not an object is printed as answered: its reader counts it as one unread row
            listed_row(item, {"run_id": "dag_run_id", "state": "state", "note": "note", "conf": "conf"}) if isinstance(item, dict) else item
            for item in rows
            if not isinstance(item, dict) or not unbound("DAG run row", item, {"dag": dag})
        ]
        found["pause_events"] = pause_events(api, unread, audit_id)
        found["clock"] = api.clock_readings()  # after every reply of the command: each reply's Date header and this machine's wall clock when it came
        if unread:
            found["unread"] = list(dict.fromkeys(unread))
        return found
    except AirflowApiError as error:
        raise TriggerError(f"{dag}: {action}: {safe_cause(error)}") from None


def trigger(
    dag: str, conf: dict[str, Any], deadline: float, wait_seconds: float, api: AirflowApi, note: str | None = None, *, must_be_active: bool = False
) -> dict[str, object]:
    """Activate the workflow (or, with ``must_be_active``, require it active and leave every pause state alone), start the run with its note, wait until it
    ends or the deadline passes, and return its end state and task states. The retry DAG's form has no run ID parameter, so its run ID names the Airflow run
    and is left out of the conf it gets."""
    started = time.monotonic()
    run_id = conf["run_id"]
    form = {name: value for name, value in conf.items() if name != "run_id"} if dag == RETRY_DAG else conf
    try:
        if must_be_active:
            require_active(api, dag, ACTIVATION.get(dag, (dag,)))
        else:
            activate(api, ACTIVATION.get(dag, (dag,)))
        api.trigger(dag, run_id, form, **({} if note is None else {"note": note}))
        run = wait_for_end(api, dag, run_id, deadline, wait_seconds)
        tasks = api.task_states(dag, run_id)
    except AirflowApiError as error:
        raise TriggerError(f"{dag} run {run_id}: {safe_cause(error)}") from None
    except (ValueError, KeyError, TypeError):
        raise TriggerError(f"{dag} run {run_id}: the API answered in an unexpected way") from None
    return {"dag": dag, "run_id": run_id, "state": run["state"], "seconds": round(time.monotonic() - started, 1), "tasks": tasks}


def run_state(api: AirflowApi, dag: str, run_id: str) -> dict[str, object]:
    """The run's state, task states and note, or the state ``absent`` when Airflow answers that it holds no such run."""
    try:
        record = api.run(dag, run_id)
    except AirflowApiError as error:
        if "status 404" in str(error):
            return {"dag": dag, "run_id": run_id, "state": "absent", "tasks": {}, "note": None}
        raise
    return {"dag": dag, "run_id": run_id, "state": record["state"], "tasks": api.task_states(dag, run_id), "note": record.get("note")}


def settle(api: AirflowApi, dag: str, run_id: str, deadline: float, wait_seconds: float) -> dict[str, object]:
    """Pause the DAG, mark the run failed unless it is absent or has ended, and read it until it is terminal; every call ends at the deadline."""
    api.pause(dag)
    found = run_state(api, dag, run_id)
    if found["state"] == "absent" or found["state"] in TERMINAL_RUN_STATES:
        return found | {"paused": True, "marked_failed": False}
    api.mark_failed(dag, run_id)
    wait_for_end(api, dag, run_id, deadline, wait_seconds)
    return run_state(api, dag, run_id) | {"paused": True, "marked_failed": True}


def inspect(action: str, dag: str, run_id: str, deadline: float, wait_seconds: float, api: AirflowApi) -> dict[str, object]:
    """``status``, ``settle`` or ``clear`` of one run, with the API's answers turned into a TriggerError that names the run and a safe cause."""
    try:
        if action == "status":
            return run_state(api, dag, run_id)
        return clear_failed(api, dag, run_id) if action == "clear" else settle(api, dag, run_id, deadline, wait_seconds)
    except AirflowApiError as error:
        raise TriggerError(f"{dag} run {run_id}: {action}: {safe_cause(error)}") from None
    except (ValueError, KeyError, TypeError):
        raise TriggerError(f"{dag} run {run_id}: {action}: the API answered in an unexpected way") from None


def clear_failed(api: AirflowApi, dag: str, run_id: str) -> dict[str, object]:
    """Run the failed tasks of one failed run again: refuse any other run, then unpause the DAG and clear the failed tasks and those that never ran because
    of them. A task that succeeded is left as it is. A mapped task with a failed instance is named once and cleared whole: the trigger of an instance that
    succeeded finds its run there and starts nothing."""
    found = run_state(api, dag, run_id)
    if found["state"] != "failed":
        raise TriggerError(f"refused: {dag} run {run_id} is {found['state']}, and only a failed run is cleared")
    states = found["tasks"]
    tasks = sorted({task.partition("[")[0] for task, state in states.items() if state in FAILED_TASK_STATES}) if isinstance(states, dict) else []
    if not tasks:
        raise TriggerError(f"refused: {dag} run {run_id} has no failed task to clear")
    api.unpause(dag)
    api.clear(dag, run_id, tasks)
    return run_state(api, dag, run_id) | {"cleared": tasks}


def reservation_of(run_id: str, model: str, deadline: float) -> dict[str, Any] | None:
    """The reservation that the launch store holds under the training run ``run_id`` of ``model`` (``promotion_chain.reservation``), or None, read from the
    data bucket with the project profile and region of the rendered deployment values, within the command's deadline. Nothing is written."""
    import boto3

    if deadline - time.monotonic() <= 0:
        raise TriggerError("the deadline passed before the launch store was read")
    values = json.loads((REPO_ROOT / secret_store.DEPLOYMENT).read_text())
    session = boto3.Session(profile_name=values["aws_profile"], region_name=values["aws_region"])
    store = S3LaunchStore(session.client("s3", config=secret_store.client_config()), str(values["data_bucket_name"]), launch_record_prefix())
    return reservation(store, run_id, training_family(load_tables(REPO_ROOT)[1]["jobs"], model))


def require_reservation(conf: dict[str, Any], deadline: float) -> None:
    """Refuse a training start of a drift training group model before any call to Airflow unless its settings equal the reservation of its run ID, as the
    launch preflight refuses its launch (``promotion_chain.reservation_problem``): a run of the group needs the reservation that the drift decision of its
    base wrote, and a run reserved for other settings would train nothing. The refusal names the run, the model, the reserving drift run and the setting
    names, never their values. A launch store that cannot be read refuses the start too."""
    model, features = str(conf["model"]), conf["features_run"]
    if model not in RESEARCH_MODELS:
        return
    try:
        found = reservation_of(conf["run_id"], model, deadline)
    except TriggerError:
        raise
    except Exception as error:
        raise TriggerError(f"refused: the launch store cannot be read ({type(error).__name__}), so no run was created") from None
    base = None if features == "latest" else base_run_of(features)
    if problem := reservation_problem(found, conf["run_id"], reservation_scope(conf, base), group_training_run(conf["run_id"], conf)):
        raise TriggerError(f"refused: {problem}, so no run was created. Start it with the reserved settings, or start a new base run")


def read_token_secret(deadline: float) -> str:
    """The Airflow token secret, read with the time that remains before the command's deadline; the store setup and the read both count."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TriggerError("the deadline passed before the token secret was read")
    outcome = secret_store.fetch_all(REPO_ROOT, None, (secret_store.AIRFLOW_JWT_SECRET,), seconds=remaining)[secret_store.AIRFLOW_JWT_SECRET]
    if isinstance(outcome, secret_store.SecretStoreError):
        raise outcome
    return outcome


def main(argv: list[str] | None = None) -> int:
    cli = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    cli.add_argument("--dag", action=Once, choices=(*DAGS, DRIFT_DAG), required=True)
    cli.add_argument(
        "--mode", action=Once, help="the mode of a new run: real for every workflow here; required for a trigger, refused with --status or --settle"
    )
    cli.add_argument("--run-id", help="a run ID to use; a new one is made when absent")
    cli.add_argument("--silver-snapshot-run", help="gold only, required: the committed silver run (a run ID) it publishes from")
    cli.add_argument(
        "--start-from", action=Once, choices=PIPELINE_STAGES, help=f"{PIPELINE_DAG} only: the first stage to run (the form's default is ingestion)"
    )
    cli.add_argument("--run-kind", action=Once, help="ingestion_dag and the first DAG only: bootstrap (the form's default) or monthly")
    cli.add_argument("--capture-root", help=f"ingestion_dag, the first DAG and {RETRY_DAG} only: raw/ (the form's default) or ingestion_test/<run id>/")
    cli.add_argument("--original-run", help=f"{RETRY_DAG} only, required: the ingestion run ID of the monthly run whose missing files it retries")
    cli.add_argument("--day", action=Once, type=int, help=f"{RETRY_DAG} only, required: the retry day, day {RETRY_FIRST_DAY} or {RETRY_LAST_DAY} of the month")
    cli.add_argument("--gold-snapshot-run", help="features and feature store only, required: the committed gold run (a run ID) they publish from")
    cli.add_argument(
        "--base-run", help="training_dag and research_dag: the features_base_dag run whose model set is trained or researched; derives the run IDs"
    )
    cli.add_argument(
        "--features-run",
        help="training_dag: the features run to fit on (latest, the default, or a run ID; with --base-run only the model set's run); a drift attempt: the run",
    )
    cli.add_argument(
        "--research-attempt",
        type=int,
        help="research_dag only, with --base-run: the attempt (2 to 99) of the research of the base, after research that failed; 1, the default, is the first",
    )
    cli.add_argument(
        "--drift-attempt",
        type=int,
        help="drift_monitoring_dag only, with --model and --features-run: the attempt (2 to 99) of the drift check of a model run, after a check that failed",
    )
    cli.add_argument("--population", action=Once, choices=("primary", "sensitivity"))
    cli.add_argument("--hai-types", action=Once, choices=HAI_TYPES, nargs="+")
    cli.add_argument("--trigger")
    cli.add_argument("--mlflow", action=Once, choices=("local", "aws"))
    cli.add_argument(
        "--model",
        action=Once,
        choices=MODELS,
        help="the model a training run fits (required for training_dag), a drift attempt checks or the live drift check covers",
    )
    cli.add_argument("--hai-type", action=Once, choices=HAI_TYPES)
    cli.add_argument("--model-version", action=Once)
    cli.add_argument("--promotion-mode", action=Once, choices=("promote", "rollback"))
    cli.add_argument("--deploy-mode", action=Once, help="serving_deploy_dag only, required: canary or stable")
    cli.add_argument("--research-run", help="serving_deploy_dag canary only, required: the research run (a run ID) whose record names the challenger")
    cli.add_argument("--marker", help="a trigger only: a note stored on the new run, which a run read returns (letters, digits and _ : . -, at most 200)")
    cli.add_argument("--require-active", action="store_true", help="a trigger only: refuse when a DAG that the start needs reads paused, and never unpause one")
    cli.add_argument("--wait-seconds", type=float, required=True, help=f"the deadline of the whole wait, at most {MAX_WAIT_SECONDS} s")
    action = cli.add_mutually_exclusive_group()
    action.add_argument("--status", action="store_true", help="read the state of the run --run-id and change nothing")
    action.add_argument("--settle", action="store_true", help="pause the DAG and mark the run --run-id failed unless it is absent or has ended")
    action.add_argument("--clear-failed", action="store_true", help="run the failed tasks of the failed run --run-id again in the same run")
    action.add_argument(
        "--active", action="store_true", help="read whether the DAG (every DAG of the pipeline for the first DAG) reads active and change nothing"
    )
    action.add_argument("--activate", action="store_true", help="unpause each DAG a start of --dag needs that reads paused, and create no run")
    action.add_argument(
        "--runs", action="store_true", help="read the pause state, every run of --dag with its state, note and conf, and its pause events; change nothing"
    )
    cli.add_argument("--since", help="--runs only, with --after-id: read only the runs changed from this UTC time, YYYY-MM-DDTHH:MM:SSZ")
    cli.add_argument("--after-id", type=int, help="--runs only, with --since: read only the audit log rows whose row ID is above this one, whatever their time")
    args = cli.parse_args(argv)
    given = {name for name in OPTION_NAMES if getattr(args, name) is not None}
    for name, value in OPTION_DEFAULTS.items():
        if getattr(args, name) is None:
            setattr(args, name, value)
    inspecting = "status" if args.status else "settle" if args.settle else "clear" if args.clear_failed else None
    checking = "active" if args.active else "activate" if args.activate else "runs" if args.runs else None
    if checking and (given or args.mode is not None or args.marker is not None or args.require_active):
        cli.error(f"--{checking} takes only --dag and --wait-seconds" + (" (and --since with --after-id)" if checking == "runs" else ""))
    if (args.since is not None or args.after_id is not None) and not args.runs:
        cli.error("--since and --after-id are taken only with --runs")
    if (args.since is None) != (args.after_id is None):
        cli.error("--since and --after-id are taken together: the window of the runs and the audit log's last row ID of the same plan")
    if args.since is not None and not since_form(args.since):
        cli.error("--since is a UTC time of the form YYYY-MM-DDTHH:MM:SSZ")
    if args.after_id is not None and args.after_id < 0:
        cli.error("--after-id is a row ID of 0 or more")
    if inspecting and (args.marker is not None or args.require_active):
        cli.error(f"--{inspecting} takes no --marker and no --require-active")
    if inspecting and (
        args.run_id is None
        or args.mode is not None
        or args.run_kind is not None
        or args.capture_root is not None
        or args.drift_attempt is not None
        or args.start_from is not None
        or args.original_run is not None
        or args.day is not None
    ):
        cli.error(
            f"--{inspecting} needs --run-id and takes no --mode, no --run-kind, no --capture-root, no --drift-attempt, no --start-from, no --original-run "
            "and no --day"
        )
    if not inspecting and not checking and args.mode is None:
        cli.error("a trigger needs --mode")
    try:
        if not 0 < args.wait_seconds <= MAX_WAIT_SECONDS:
            raise TriggerError(f"refused: --wait-seconds must be above 0 and at most {MAX_WAIT_SECONDS}")
        deadline = time.monotonic() + args.wait_seconds
        if args.marker is not None and not MARKER.fullmatch(args.marker):
            raise TriggerError("refused: --marker is letters, digits and _ : . - only, 1 to 200 characters")
        if checking:
            found = activity(checking, args.dag, AirflowApi(api_port(), read_token_secret(deadline), deadline=deadline), args.since, args.after_id)
            if checking == "activate" and found["active"] is not True:
                raise TriggerError(f"refused: {args.dag} reads paused after the activation, so it is not active")
            sys.stdout.write(json.dumps(found) + "\n")
            return 0
        if args.drift_attempt is not None and args.dag != DRIFT_DAG:
            raise TriggerError(f"refused: {args.dag} takes no drift attempt, only {DRIFT_DAG} does")
        if not inspecting and args.dag == DRIFT_DAG and args.drift_attempt in (None, 1):
            raise TriggerError(
                f"refused: {args.dag} is started by the features DAG of its model (attempt 1), not by hand; --drift-attempt 2 to 99 starts a later attempt, "
                "and --status, --settle and --clear-failed take any run"
            )
        if not inspecting and args.dag not in (*DAGS, DRIFT_DAG):
            raise TriggerError(f"refused: {args.dag} is started by the features DAG of its model, not by hand; --status, --settle and --clear-failed take it")
        if inspecting:
            if not AIRFLOW_RUN_ID.fullmatch(args.run_id):
                raise TriggerError(f"refused: {args.run_id!r} is not a run ID")
            found = inspect(
                inspecting, args.dag, args.run_id, deadline, args.wait_seconds, AirflowApi(api_port(), read_token_secret(deadline), deadline=deadline)
            )
            sys.stdout.write(json.dumps(found) + "\n")
            return 0
        if args.dag != SERVING_DAG and (args.deploy_mode is not None or args.research_run is not None):
            raise TriggerError(f"refused: {args.dag} takes no deploy mode and no research run, only {SERVING_DAG} does")
        if args.dag == DRIFT_DAG:
            conf = drift_attempt_conf(args)
            require_accepted_options(args.dag, given)
            api = AirflowApi(api_port(), read_token_secret(deadline), deadline=deadline)
            result = trigger(args.dag, conf, deadline, args.wait_seconds, api, args.marker, must_be_active=args.require_active)
            sys.stdout.write(json.dumps(result) + "\n")
            return 0 if result["state"] == "success" else 1
        if args.dag != "training_dag" and args.features_run is not None:
            raise TriggerError(f"refused: {args.dag} takes no features run, only training_dag does")
        run_id, features_run, extra = base_run_plan(args.dag, args.base_run, args.model, args.run_id, args.features_run, args.research_attempt)
        if args.dag == RETRY_DAG:
            run_id = retry_run_plan(run_id, args.original_run, args.day)
        training = None
        if args.dag == "training_dag":
            args.features_run = "latest" if features_run is None else features_run
            training = {name: getattr(args, name) for name in ("features_run", "population", "hai_types", "trigger", "mlflow", "model")}
        elif args.dag == RESEARCH_DAG:
            training = {name: getattr(args, name) for name in ("base_run", "population", "hai_types", "mlflow")}
            if args.research_attempt is not None and research_attempt_of(args.research_attempt) > 1:
                training["research_attempt"] = args.research_attempt
        elif args.dag == "model_promotion_dag":
            training = {name: getattr(args, name) for name in ("hai_type", "model_version", "promotion_mode", "mlflow")}
        elif args.dag == SERVING_DAG:
            training = {"hai_type": args.hai_type, "deploy_mode": args.deploy_mode, "research_run": args.research_run}
        elif args.dag == LIVE_DAG:
            if args.model_version is not None:
                raise TriggerError(f"refused: {args.dag} takes no model version, only model_promotion_dag does")
            training = {"model": args.model, "hai_type": args.hai_type}
        conf = run_conf(
            args.dag,
            args.mode,
            new_run_id(args.dag, args.model) if run_id is None else run_id,
            args.silver_snapshot_run,
            training,
            args.gold_snapshot_run,
            args.run_kind,
            args.capture_root,
            args.start_from,
            args.original_run,
            args.day,
        )
        conf |= extra
        require_accepted_options(args.dag, given)
        if args.dag == "training_dag":
            require_reservation(conf, deadline)
        token_secret = read_token_secret(deadline)
        result = trigger(
            args.dag,
            conf,
            deadline,
            args.wait_seconds,
            AirflowApi(api_port(), token_secret, deadline=deadline),
            args.marker,
            must_be_active=args.require_active,
        )
    except (TriggerError, secret_store.SecretStoreError) as error:
        sys.stderr.write(f"trigger_dag: {error}\n")
        return 1
    sys.stdout.write(json.dumps(result) + "\n")
    return 0 if result["state"] == "success" else 1


if __name__ == "__main__":
    sys.exit(main())
