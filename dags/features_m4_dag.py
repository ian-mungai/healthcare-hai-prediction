"""Build the m4 (Gradient boosting) model set's feature table from the published base run through the direct ECS launch library and start its drift check.

Once the set is published and its acceptance checks passed, the drift check of the set runs (``drift_monitoring_dag``). This model is in the drift training
group (OLS baseline, Elastic Net, Gradient boosting and Fixed effects), so its training starts once the drift checks of all four passed on the base, and only
when the gate of one of the four trains a type. The trigger does not wait, and its run derives from this run, so a retried run starts nothing new."""

from __future__ import annotations

from datetime import timedelta

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Param

from orchestration.dag_runtime import build_job_chain
from orchestration.training_contract import BASE_RUN, features_dag_display_name, model_drift_run_id, model_label, model_run_pattern, model_title

MODEL = "m4"
TRIGGER_TIMEOUT = timedelta(minutes=5)

with DAG(
    dag_id="features_m4_dag",
    dag_display_name=features_dag_display_name(MODEL),
    description=f"Build the feature table of the {model_label(MODEL)} model set and start its drift check.",
    doc_md=f"{__doc__}\n\nModel: {model_label(MODEL)}.",
    schedule=None,
    catchup=False,
    max_active_runs=1,  # two runs of one set would share its family: the host pool no longer keeps them apart
    tags=["orchestration", "features", model_title(MODEL)],
    params={
        "run_id": Param(type="string", pattern=f"^{model_run_pattern('features', MODEL)}$"),
        "mode": Param("real", type="string", enum=["real"]),
        # The base run this set builds from: its features job must have passed, and the job refuses a run that is not the newest committed base run (no latest).
        "base_snapshot_run": Param(type="string", pattern=f"^{BASE_RUN}$"),
    },
    user_defined_macros={"model_drift_run_id": model_drift_run_id},
    default_args={"retries": 0},
) as dag:
    gate = build_job_chain("pin_gold", family="features_m4")
    drift_run = "{{ model_drift_run_id(params.run_id) }}"
    gate >> TriggerDagRunOperator(
        task_id="trigger_drift",
        trigger_dag_id="drift_monitoring_dag",
        trigger_run_id=drift_run,
        conf={"run_id": drift_run, "mode": "{{ params.mode }}", "mlflow": "aws", "model": MODEL, "features_run": "{{ params.run_id }}"},
        wait_for_completion=False,
        skip_when_already_exists=True,
        reset_dag_run=False,
        execution_timeout=TRIGGER_TIMEOUT,
        retries=0,
    )
