"""Promote or restore an explicitly approved model version through the direct ECS launch library, then deploy it.

The promote job moves the Production alias. The task ``stable_deploy`` then deploys the version that the alias names, alone, so that the model API serves it.
The DAG run fails when either job fails.
"""

from __future__ import annotations

from airflow.sdk import DAG, Param

from orchestration.dag_runtime import build_job_chain
from orchestration.training_contract import HAI_TYPES, run_id_pattern

with DAG(
    dag_id="model_promotion_dag",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["training", "promotion"],
    params={
        "run_id": Param(type="string", pattern=f"^{run_id_pattern('promotion')}$"),
        "hai_type": Param(type="string", enum=list(HAI_TYPES)),
        "model_version": Param(type="string", pattern=r"^[1-9][0-9]{0,18}$"),
        "mode": Param("promote", type="string", enum=["promote", "rollback"]),
        "mlflow": Param("aws", type="string", enum=["local", "aws"]),
    },
    default_args={"retries": 0},
) as dag:
    build_job_chain("promote", family="promote", deploys=True)
