"""Run the ECS job cases offline: the ECS adapter cases, the chain DAG, the Airflow mounts, the override documents and the layer walk.

No AWS call, no Docker and no credential is used. The artifact goes to ``data/e2e/job_catalog/<timestamp>.json`` (ignored by Git).
Run from the repository root: ``.venv/bin/python -m scripts.orchestration.run_job_catalog_e2e [--only adapter|chain] [--case NAME]``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import traceback
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

from scripts import data_key
from scripts.orchestration import (
    airflow_mount_cases,
    ecs_adapter_cases,
    ecs_chain_cases,
    ecs_launch_fake,
    ecs_send_boundary_cases,
    layer_walk_cases,
    override_docs_cases,
    pipeline_cases,
    pipeline_mutants,
)
from scripts.process import run_command

ROOT = Path(__file__).resolve().parents[2]
SOURCES = (
    "orchestration/ecs_adapter.py",
    "dags/bronze_dag.py",
    "dags/pipeline_dag.py",
    "scripts/orchestration/ecs_chain_cases.py",
    "scripts/orchestration/pipeline_cases.py",
    "scripts/orchestration/pipeline_mutants.py",
    "scripts/orchestration/source_mutants.py",
    "scripts/orchestration/airflow_api_fake.py",
    "orchestration/dag_runtime.py",
    "orchestration/training_contract.py",
    "scripts/lakehouse/bronze_dispatch.py",
    "config/orchestration/ecs_broker_jobs.json",
    "config/orchestration/ecs_broker_jobs.schema.json",
    "scripts/orchestration/ecs_fake.py",
    "scripts/orchestration/ecs_adapter_cases.py",
    "scripts/orchestration/ecs_send_boundary_cases.py",
    "scripts/loopback_trickle.py",
    "scripts/orchestration/airflow_mount_cases.py",
    "scripts/orchestration/override_docs_cases.py",
    "scripts/orchestration/layer_walk_cases.py",
    "scripts/orchestration/job_overrides.py",
    "scripts/orchestration/airflow_import_probe.py",
    "infra/services/airflow.tf",
    "scripts/orchestration/run_job_catalog_e2e.py",
)


def suites() -> dict[str, dict[str, Callable[[], None]]]:
    """Every suite, imported without a guard: a suite that cannot be imported stops the run with its error."""
    return {
        "adapter": {**ecs_adapter_cases.CASES, **ecs_send_boundary_cases.CASES},
        "chain": ecs_chain_cases.CASES,
        "pipeline": pipeline_cases.CASES,
        "mutants": pipeline_mutants.CASES,
        "airflow": airflow_mount_cases.CASES,
        "overrides": override_docs_cases.CASES,
        "walk": layer_walk_cases.CASES,
    }


def revision() -> str:
    return run_command("git", ["rev-parse", "HEAD"], cwd=ROOT, timeout=10).stdout.strip() or "unknown"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--only", action="append", choices=("adapter", "chain", "pipeline", "mutants", "airflow", "overrides", "walk"))
    parser.add_argument("--case", action="append")
    args = parser.parse_args()
    selected = {suite: cases for suite, cases in suites().items() if not args.only or suite in args.only}
    wanted = [] if "" in (args.case or ()) else args.case or []  # an empty name selects every case
    unknown = sorted(set(wanted) - {name for cases in selected.values() for name in cases})
    if unknown:
        parser.error(f"no selected suite has the case: {', '.join(unknown)}")
    results = []
    for suite, cases in selected.items():
        for name, case in cases.items():
            if wanted and name not in wanted:
                continue
            try:
                with mock.patch.dict(os.environ, {data_key.VARIABLE: ecs_launch_fake.STAND_IN_DATA_KEY}):
                    case()
                results.append({"suite": suite, "case": name, "outcome": "pass"})
            except Exception as error:
                detail = "".join(traceback.format_exception_only(type(error), error)).strip()
                results.append({"suite": suite, "case": name, "outcome": "fail", "detail": detail})
    failed = [item for item in results if item["outcome"] == "fail"]
    started = datetime.now(UTC)
    artifact = {
        "feature": "ECS job cases",
        "at": started.isoformat(),
        "revision": revision(),
        "mode": "full" if not (args.only or wanted) else "iteration",
        "substitutions": ["fake ECS, Logs and S3 clients", "airflow.sdk stub", "virtual cluster time"],
        "sources": {name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest() for name in SOURCES if (ROOT / name).exists()},
        "results": results,
    }
    folder = ROOT / "data" / "e2e" / "job_catalog"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"{started.strftime('%Y%m%dT%H%M%SZ')}.json").write_text(json.dumps(artifact, indent=2, sort_keys=True) + "\n")
    for item in failed:
        sys.stdout.write(f"FAIL {item['suite']}/{item['case']}: {item['detail']}\n")
    sys.stdout.write(f"{len(results) - len(failed)} passed, {len(failed)} failed\n")
    return 1 if failed or not results else 0


if __name__ == "__main__":
    sys.exit(main())
