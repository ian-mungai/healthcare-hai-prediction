"""Ingest one chain's metadata into the persistent OpenMetadata catalog: launch the metadata job through the direct ECS launch library and wait for it to end.

The job (``scripts.infrastructure.openmetadata_host_ingest``) reads the Glue registrations, the dbt copies of the layer runs that ``features_run`` records, the
raw files, the model registry and the data dictionaries, then reads the catalog back and fails when the chain is not in it. It serves nothing: the catalog and
its UI are a service of their own. The one step launches the job and waits for it. The step has no retry: the launch library refuses a second launch for the
same run. The step's limit is the job's own deadline plus a margin for the wait for host room and the confirmed stop, so a job that hangs ends in Airflow and
gives its pool slots back. A training run starts this DAG without waiting for it, so a failed metadata job never fails a training run.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, Param, task

from orchestration.dag_runtime import pool_settings, run_step
from orchestration.training_contract import BASE_RUN, run_id_pattern

JOB_DEADLINE_SECONDS = 8100  # deadline_seconds of the metadata job in config/orchestration/ecs_broker_jobs.json
STEP_LIMIT = timedelta(seconds=JOB_DEADLINE_SECONDS + 1800)

with DAG(
    dag_id="metadata_ingest_dag",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=STEP_LIMIT + timedelta(minutes=30),
    tags=["metadata"],
    params={
        "run_id": Param(type="string", pattern=f"^{run_id_pattern('metadata')}$"),
        # The features run whose chain the catalog ingests: the dbt copies of it and of the gold and silver runs it recorded. No default and no "latest".
        "features_run": Param(type="string", pattern=f"^{BASE_RUN}$"),
        "mode": Param("real", type="string", enum=["real"]),
    },
    default_args={"retries": 0},
) as dag:

    @task(task_id="metadata_run", retries=0, execution_timeout=STEP_LIMIT, **pool_settings("metadata"))
    def metadata_run() -> str:
        return run_step("metadata_run")

    metadata_run()
