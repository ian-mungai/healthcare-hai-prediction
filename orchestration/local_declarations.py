"""The declared lineage of the jobs that are not judged by a run manifest, read from the declaration files of the code in use.

Bronze writes the tables of the bronze table map, gold reads the silver publish contract and writes its own, features read the gold contract and write theirs,
and a model set's family reads the domain matrices of the feature schema and writes the one table of its set. These jobs have no run manifest yet (a recorded
limit: they are judged by the code in use, so a run of an earlier revision that published other tables is refused by a later one).

A silver run is never declared here. Its declaration is the manifest of its own staged code (``orchestration/run_manifest.py``), and nothing on a silver path
opens a declaration file: ``ecs_lineage`` imports this module inside the one function that serves the other jobs, and ``scripts/quality/manifest_reads.py``
fails when a module on a silver path opens a declaration file itself.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path

from orchestration import ecs_lineage
from orchestration.ecs_lineage import LineageRefused

ROOT = ecs_lineage.ROOT
JOBS_FILE = ecs_lineage.JOBS_FILE
FEATURE_SCHEMA_FILE = ecs_lineage.FEATURE_SCHEMA_FILE
BRONZE_TABLES_FILE = Path("config/lakehouse/bronze_tables.json")
CONTRACT_FILES = {
    "gold": Path("data_contracts/lakehouse/gold_contract.json"),
    "silver": Path("data_contracts/lakehouse/silver_publish.json"),
    "features": Path("data_contracts/lakehouse/features_publish.json"),
}


def declared_lineage(job: str, *, root: Path = ROOT) -> dict[str, list[dict[str, str]]]:
    """The tables a bronze, gold, features or model set job reads and writes, from the files of ``root``. Each list is sorted by table name. A silver job is
    refused: its declaration is its run's manifest."""
    model = ecs_lineage.model_set_of(job, root=root)
    job = ecs_lineage.lineage_layer(job, root=root)
    if job not in set(json.loads((root / JOBS_FILE).read_text())["steps"].values()):
        raise LineageRefused(f"{job} is not a job of {JOBS_FILE.name}")
    if job == "silver":
        raise LineageRefused("a silver run is declared by the run manifest of its own staged code, never by a checkout")

    def contract(layer: str) -> list[str]:
        return sorted(json.loads((root / CONTRACT_FILES[layer]).read_text())["publish"]["tables"])

    def items(schema: str, tables: Sequence[str]) -> list[dict[str, str]]:
        return [ecs_lineage.dataset(schema, table) for table in tables]

    if model is not None:
        schema = json.loads((root / FEATURE_SCHEMA_FILE).read_text())
        if model not in schema["model_sets"]:
            raise LineageRefused(f"{FEATURE_SCHEMA_FILE.name} names no model set {model}")
        domain = sorted(name for name, table in schema["tables"].items() if table["role"] == "predictor")
        return {"inputs": items("features", domain), "outputs": items("features", [schema["model_sets"][model]["table"]])}
    if job == ecs_lineage.BRONZE_JOB:
        bronze = sorted(entry["table"] for entry in json.loads((root / BRONZE_TABLES_FILE).read_text())["tables"])
        return {"inputs": [], "outputs": items(ecs_lineage.BRONZE_NAMESPACE, bronze)}
    if job in ("gold", "features"):
        below = "silver" if job == "gold" else "gold"
        return {"inputs": items(below, contract(below)), "outputs": items(job, contract(job))}
    return {"inputs": [], "outputs": []}
