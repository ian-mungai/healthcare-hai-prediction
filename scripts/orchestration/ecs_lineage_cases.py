"""Cases of the lineage of the direct ECS jobs: the facets the launch operator returns and the events the replay command rebuilds from S3 evidence.

Isolation is justified because the evidence must be wrong on cue (a pin of another run, a record that names an undeclared table, an unreadable object) and
the receiver must be slow on cue. Every case drives the real ``orchestration.ecs_lineage`` and ``orchestration.snapshots``. The launch records come from a
real ``Launcher`` run over the fake ECS API (``ecs_launch_cases.Rig``). The bucket is the in-memory write-once bucket of ``ecs_launch_fake``, and the
receiver is a local HTTP stand-in of the OpenMetadata lineage route. The events are checked against the OpenLineage 2-0-2 schema copied into
``data_contracts/openlineage`` by this file's own validator, not by the module's.
"""

from __future__ import annotations

import ast
import calendar
import contextlib
import copy
import hashlib
import importlib
import io
import json
import re
import sys
import tarfile
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from jsonschema import Draft202012Validator
from referencing import Registry, Resource

from orchestration import archive_reader, ecs_lineage, job_lineage, run_manifest
from orchestration.ecs_launch import JobSpec, S3LaunchStore
from orchestration.ecs_launch_operator import LaunchGuarantees
from scripts.lakehouse import manifest_source
from scripts.lineage_standin import CREDENTIAL, MIRROR_SCHEMA, OPENMETADATA_REFUSAL, SERVICE, glue, receiving, resolve, stored_millis, table_pairs
from scripts.orchestration.ecs_launch_cases import BOUND, BUCKET, CLUSTER, PREFIX, RUN, Rig, refuses, require, spec
from scripts.orchestration.ecs_launch_standin import StandInEcsRunTaskOperator

ROOT = Path(__file__).resolve().parents[2]
SPEC_FOLDER = ROOT / "data_contracts" / "openlineage"
FACET_SCHEMA = ROOT / "data_contracts" / "orchestration" / "launch_lineage_facet.schema.json"
JOBS = json.loads((ROOT / "config/orchestration/ecs_broker_jobs.json").read_text())
GOLD_RUN = RUN  # the run of the gold job the launch rig runs
GOLD_INPUT = BOUND["input_run"]  # the silver run the rig's gold launch is bound to
FEATURES_RUN = "features_feed0001"
START = "2026-11-04T10:00:00+00:00"
END = "2026-11-04T10:30:00+00:00"
CODE_DIGEST = "c" * 64  # the digest of the staged code that a silver launch is bound to, in the facts of a run and in its identity record


DECLARED = {
    "silver": {"inputs": [glue("bronze", "t1"), glue("bronze", "t2")], "outputs": [glue("silver", "s1"), glue("silver", "s2")]},
    "gold": {"inputs": [glue("silver", "s1"), glue("silver", "s2")], "outputs": [glue("gold", "g1")]},
    "features": {"inputs": [glue("gold", "g1")], "outputs": [glue("features", "f1")]},
}
OTHER_DECLARED = {"inputs": [glue("features", "f1")], "outputs": [glue("gold", "model_scores")]}
TEMPLATE = {"silver": "silver_build", "gold": "gold_build", "features": "features_build"}
DAG = {"silver": "silver_transform_dag", "gold": "gold_transform_dag", "features": "features_base_dag"}
RUN_OF = {"silver": GOLD_INPUT, "gold": GOLD_RUN, "features": FEATURES_RUN}


def put(bucket: Any, key: str, value: Any) -> None:
    bucket.objects[key] = value if isinstance(value, bytes) else (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()


def put_table_inputs(bucket: Any, layer: str, edges: dict[str, list[tuple[str, str]]]) -> None:
    """The record the layer job's upload phase writes beside its dbt copy: each published table with the tables its model reads."""
    run = RUN_OF[layer]
    body = {table: [{"layer": below, "table": name} for below, name in inputs] for table, inputs in edges.items()}
    put(bucket, f"metadata/dbt/{layer}/{run}/table_inputs.json", {"schema": 1, "layer": layer, "run_id": run, "tables": body})


EDGES = {
    "silver": {"s1": [("bronze", "t1")], "s2": [("bronze", "t1"), ("bronze", "t2")]},
    "gold": {"g1": [("silver", "s1")]},
    "features": {"f1": [("gold", "g1")]},
}


def evidence_bucket(rig: Rig | None = None) -> Any:
    """The project bucket with the S3 evidence of a silver, a gold and a features run that chain into each other."""
    bucket = (rig or Rig()).bucket
    bucket.allowed_prefix = ""  # the stand-in holds the launch records and the layer evidence, as the one project bucket does
    layer = "lakehouse/layer_runs"
    silver, gold, features = RUN_OF["silver"], RUN_OF["gold"], RUN_OF["features"]
    put(bucket, f"{layer}/silver/{silver}/state/pinned.json", {"layer": "silver", "mode": "real", "run_id": silver})
    put(bucket, f"{layer}/silver/{silver}/pins.json", {"t1": "11", "t2": "12"})
    put(
        bucket,
        f"{layer}/silver/{silver}/silver_snapshot.json",
        {"schema": 1, "run_id": silver, "mode": "real", "namespace": "silver", "snapshot_set": {"s1": 21, "s2": 22}},
    )
    put(bucket, f"{layer}/gold/{gold}/state/pinned.json", {"layer": "gold", "mode": "real", "run_id": gold})
    put(
        bucket,
        f"{layer}/gold/{gold}/silver_pins.json",
        {"schema": 1, "run_id": gold, "mode": "real", "namespace": "silver", "source_run_id": silver, "snapshot_set": {"s1": 21, "s2": 22}},
    )
    put(
        bucket,
        f"{layer}/gold/{gold}/publish/commit.json",
        {"schema": 1, "run_id": gold, "backup_sha256": "c" * 64, "snapshot_set": {"g1": 31}, "state": "committed"},
    )
    put(bucket, f"{layer}/features/{features}/state/pinned.json", {"layer": "features", "mode": "real", "run_id": features})
    put(
        bucket,
        f"{layer}/features/{features}/gold_pins.json",
        {"schema": 1, "run_id": features, "mode": "real", "namespace": "gold", "source_run_id": gold, "snapshot_set": {"g1": 31}},
    )
    put(
        bucket,
        f"{layer}/features/{features}/features_snapshot.json",
        {"schema": 1, "run_id": features, "mode": "real", "namespace": "features", "snapshot_set": {"f1": 41}},
    )
    for layer, edges in EDGES.items():
        put_table_inputs(bucket, layer, edges)
    return bucket


def facts(job: str, outcome: str = "succeeded", input_run: str | None = None) -> ecs_lineage.LaunchFacts:
    bound = input_run or {"silver": "latest", "gold": RUN_OF["silver"], "features": RUN_OF["gold"]}.get(job, "latest")
    return ecs_lineage.LaunchFacts(
        run_id=RUN_OF.get(job, GOLD_RUN), job=job, attempt=1, started_at=START, ended_at=END, outcome=outcome, input_run=bound, code_digest=CODE_DIGEST
    )


def invocation(job: str, template: str | None = None) -> dict[str, Any]:
    template = template or TEMPLATE.get(job) or next(name for name, owner in JOBS["steps"].items() if owner == job)
    dags = json.loads((ROOT / "config/orchestration/host_jobs.json").read_text())["dags"]
    dag = DAG.get(job) or next((name for name, family in dags.items() if family == job), "bronze_dag")  # the bronze job runs in the bronze DAG
    request: dict[str, Any] = {
        "request_version": 2,
        "template": template,
        "run_id": RUN_OF.get(job, GOLD_RUN),
        "mode": "real",
        "attempt": 1,
        "dag_id": dag,
        "task_id": "bronze_load" if dag == "bronze_dag" else "job",
        "dag_run_id": f"manual__{RUN_OF.get(job, GOLD_RUN)}",
    }
    if dag == "training_dag":
        request["training"] = {"features_run": "latest", "population": "primary", "hai_types": ["HAI_1"], "trigger": "manual", "mlflow": "aws"}
    if dag == "model_promotion_dag":
        request["training"] = {"hai_type": "HAI_1", "model_version": "3", "promotion_mode": "promote", "mlflow": "aws"}
    return request


def validator() -> Callable[[dict[str, Any]], list[str]]:
    """The case's own OpenLineage 2-0-2 RunEvent check, over the copied spec files, plus the closed schema of the project's run facet."""
    resources = []
    for path in sorted(SPEC_FOLDER.glob("*.json")):
        document = json.loads(path.read_text())
        resources.append((document["$id"], Resource.from_contents(document)))
    registry = Registry().with_resources(resources)
    core = json.loads((SPEC_FOLDER / "OpenLineage-2-0-2.json").read_text())
    event_check = Draft202012Validator({"$ref": core["$id"] + "#/$defs/RunEvent"}, registry=registry)
    version_check = Draft202012Validator(
        {"$ref": "https://openlineage.io/spec/facets/1-0-0/DatasetVersionDatasetFacet.json#/$defs/DatasetVersionDatasetFacet"}, registry=registry
    )
    facet_check = Draft202012Validator(json.loads(FACET_SCHEMA.read_text()))

    def check(event: dict[str, Any]) -> list[str]:
        problems = [error.message for error in event_check.iter_errors(event)]
        facet = event.get("run", {}).get("facets", {}).get("haiLaunch")
        problems += ["haiLaunch: " + error.message for error in facet_check.iter_errors(facet)] if facet is not None else ["haiLaunch facet missing"]
        for item in [*event.get("inputs", []), *event.get("outputs", [])]:
            version = item.get("facets", {}).get("version")
            if version is not None:
                problems += [f"{item['name']} version: " + error.message for error in version_check.iter_errors(version)]
        return problems

    return check


def built(job: str, declared: dict[str, Any] | None = None, outcome: str = "succeeded", bucket: Any = None, **change: Any) -> list[dict[str, Any]]:
    bucket = bucket if bucket is not None else evidence_bucket()
    source = ecs_lineage.S3Evidence(bucket, BUCKET)
    lineage = ecs_lineage.job_lineage(job, invocation(job), declared if declared is not None else DECLARED[job], source, facts(job, outcome, **change))
    return ecs_lineage.events(lineage, invocation(job), facts(job, outcome, **change))


def snapshot_id(item: dict[str, str]) -> int:
    return int(hashlib.sha256(item["name"].encode()).hexdigest()[:15], 16) + 1


def tables_of(items: list[dict[str, str]]) -> dict[str, int]:
    return {item["name"].split(".")[-1]: snapshot_id(item) for item in items}


def real_edges(declared: dict[str, Any]) -> dict[str, dict[str, list[tuple[str, str]]]]:
    """Edges over the real declared tables: each output reads two inputs of the layer below (and, in gold and features, the output before it)."""
    found: dict[str, dict[str, list[tuple[str, str]]]] = {}
    for layer in ("silver", "gold", "features"):
        outputs = [item["name"].split(".")[-1] for item in declared[layer]["outputs"]]
        inputs = [item["name"].split(".")[-1] for item in declared[layer]["inputs"]]
        below = {"silver": "bronze", "gold": "silver", "features": "gold"}[layer]
        found[layer] = {}
        for index, table in enumerate(outputs):
            reads = {(below, inputs[index % len(inputs)]), (below, inputs[(index + 1) % len(inputs)])}
            if layer != "silver" and index:
                reads.add((layer, outputs[index - 1]))
            found[layer][table] = sorted(reads)
    return found


def template_bucket(rig: Rig | None = None) -> Any:
    """Evidence of a silver, gold and features run that pins and publishes exactly the tables the contract files declare for each job."""
    bucket = (rig or Rig()).bucket
    bucket.allowed_prefix = ""
    layer = "lakehouse/layer_runs"
    silver, gold, features = RUN_OF["silver"], RUN_OF["gold"], RUN_OF["features"]
    declared = {job: declared_today(job) for job in ("silver", "gold", "features")}
    put(bucket, f"{layer}/silver/{silver}/state/pinned.json", {"layer": "silver", "mode": "real", "run_id": silver})
    put(bucket, f"{layer}/silver/{silver}/pins.json", {table: str(value) for table, value in tables_of(declared["silver"]["inputs"]).items()})
    silver_set = tables_of(declared["silver"]["outputs"])
    put(
        bucket,
        f"{layer}/silver/{silver}/silver_snapshot.json",
        {"schema": 1, "run_id": silver, "mode": "real", "namespace": "silver", "snapshot_set": silver_set},
    )
    put(
        bucket,
        f"{layer}/gold/{gold}/silver_pins.json",
        {"schema": 1, "run_id": gold, "mode": "real", "namespace": "silver", "source_run_id": silver, "snapshot_set": tables_of(declared["gold"]["inputs"])},
    )
    gold_set = tables_of(declared["gold"]["outputs"])
    put(
        bucket,
        f"{layer}/gold/{gold}/publish/commit.json",
        {"schema": 1, "run_id": gold, "backup_sha256": "c" * 64, "snapshot_set": gold_set, "state": "committed"},
    )
    put(
        bucket,
        f"{layer}/features/{features}/gold_pins.json",
        {
            "schema": 1,
            "run_id": features,
            "mode": "real",
            "namespace": "gold",
            "source_run_id": gold,
            "snapshot_set": tables_of(declared["features"]["inputs"]),
        },
    )
    put(
        bucket,
        f"{layer}/features/{features}/features_snapshot.json",
        {"schema": 1, "run_id": features, "mode": "real", "namespace": "features", "snapshot_set": tables_of(declared["features"]["outputs"])},
    )
    for layer, wanted in real_edges(declared).items():
        put_table_inputs(bucket, layer, wanted)
    return bucket


NO_TABLES = {
    "promote": "it moves a model version in the MLflow registry and reads or writes no table",
    "serve": "it deploys a model version to the model API and reads or writes no table",
    "metadata": "it ingests catalog metadata into OpenMetadata and reads or writes no table data",
    "train": "its DAG runs a task per step with no lineage hooks, so no event of it carries datasets (recorded limit of orchestration/ecs_lineage.py)",
    "drift": "its DAG runs a task per step with no lineage hooks, so no event of it carries datasets (recorded limit of orchestration/ecs_lineage.py)",
}


def glue_items(schema: str, tables: Any) -> list[dict[str, str]]:
    return [glue(schema, table) for table in sorted(tables)]


def code_derived_lineage() -> dict[str, dict[str, list[dict[str, str]]]]:
    """Each lineage job's tables from the code it runs: the table map the bronze job loads, the silver pin and the publish modules of the layers."""
    from scripts.features import features_publish
    from scripts.lakehouse import bronze, gold_publish, silver_publish

    silver, gold, features = silver_publish.publish_plan("real").tables, gold_publish.load_plan().tables, features_publish.publish_plan("real").tables
    loaded = [table["table"] for table in bronze.load_table_map()["tables"]]
    return {
        "bronze": {"inputs": [], "outputs": glue_items("bronze", loaded)},
        "silver": {"inputs": glue_items("bronze", manifest_source.mapped_tables()), "outputs": glue_items("silver", silver)},
        "gold": {"inputs": glue_items("silver", silver), "outputs": glue_items("gold", gold)},
        "features": {"inputs": glue_items("gold", gold), "outputs": glue_items("features", features)},
    }


def declared_lineage_follows_the_code() -> None:
    """Every job that reads or writes tables declares exactly the tables its code pins, loads and publishes, named as the Glue mirror names them; the
    others are named with their reason."""
    derived = code_derived_lineage()
    require(set(derived) | set(NO_TABLES) == set(JOBS["jobs"]), "every job is either derived from its code or named as having no declared tables")
    for job, wanted in derived.items():
        found = declared_today(job)
        require(bool(found["inputs"] or found["outputs"]), f"{job} reads or writes tables but declares none")
        for side in ("inputs", "outputs"):
            got = sorted(found[side], key=lambda item: item["name"])
            require(
                got == sorted(wanted[side], key=lambda item: item["name"]),
                f"{job} {side}: declared {len(got)} datasets, the code gives {len(wanted[side])}: {[i['name'] for i in got if i not in wanted[side]][:3]}",
            )
    for job in NO_TABLES:
        found = declared_today(job)
        require(found == {"inputs": [], "outputs": []}, f"{job} declares tables but {NO_TABLES[job]}")
    refuses(ecs_lineage.LineageRefused, lambda: ecs_lineage.declared_lineage("job_without_a_declaration"))


def declared_names_are_the_mirror_names() -> None:
    """A layer's datasets name its Glue database (bronze, silver, gold, features), whatever the mirror's
    ``enabled`` setting says: the names come from the config files, not from a live mirror. Bronze names resolve like the other layers' names."""
    mirror = json.loads((ROOT / "config/lakehouse/athena_mirror.json").read_text())
    for layer, expected in MIRROR_SCHEMA.items():
        require(
            {key: mirror["layers"][layer].get(key) for key in ("namespace", "database")} == {"namespace": layer, "database": expected},
            f"{layer}: the mirror config names {mirror['layers'].get(layer)}, the case {expected}",
        )
    silver = declared_today("silver")
    require(all(item["name"].startswith("hai_lakehouse.silver.") for item in silver["outputs"]), "silver outputs are not in silver")
    require(all(item["name"].startswith("hai_lakehouse.bronze.") for item in silver["inputs"]), "silver inputs are not in bronze")
    bronze = ecs_lineage.declared_lineage("bronze")["outputs"]
    require(bool(bronze) and all(item["name"].startswith("hai_lakehouse.bronze.") for item in bronze), "bronze outputs are not in bronze")
    require({item["namespace"] for item in [*silver["inputs"], *silver["outputs"]]} == {f"iceberg://{SERVICE}"}, "every dataset names the glue_mirror service")
    gold_inputs = ecs_lineage.declared_lineage("gold")["inputs"]
    require(all(item["name"].startswith("hai_lakehouse.") and "hai_mirror_" not in item["name"] for item in gold_inputs), "a Polaris or old mirror name")


def every_job_from_the_contract_files() -> None:
    """Each of the nine jobs, with the lineage its contract files declare, gives valid START and terminal events for success and failure. A layer job with
    evidence that pins and publishes exactly its declared tables gets a version on every dataset."""
    check = validator()
    require(len(JOBS["jobs"]) == 9, f"the job table names {len(JOBS['jobs'])} jobs, not nine")
    bucket = template_bucket()
    for job in sorted(JOBS["jobs"]):
        declared = declared_today(job)
        for outcome in ("succeeded", "failed"):
            events = built(job, declared, outcome, bucket=bucket)
            require([event["eventType"] for event in events] == ["START", "COMPLETE" if outcome == "succeeded" else "FAIL"], f"{job}: event types {events}")
            for event in events:
                problems = check(event)
                require(not problems, f"{job} {event['eventType']}: {problems[:3]}")
            if outcome == "succeeded" and job in ("silver", "gold", "features"):
                complete = events[1]
                require(complete["run"]["facets"]["haiLaunch"]["snapshotState"] == "complete", f"{job}: {complete['run']['facets']['haiLaunch']}")
                require(all("version" in item.get("facets", {}) for item in [*complete["inputs"], *complete["outputs"]]), f"{job}: a dataset has no version")


def every_job_with_declared_datasets() -> None:
    """With Iceberg datasets declared for every job, each event is valid, and a COMPLETE event carries the versions of the S3 evidence."""
    check = validator()
    for job in sorted(JOBS["jobs"]):
        declared = DECLARED.get(job, OTHER_DECLARED)
        events = built(job, declared)
        for event in events:
            problems = check(event)
            require(not problems, f"{job} {event['eventType']}: {problems[:3]}")
        start, complete = events
        require(start["outputs"] == [], f"{job}: a START event names no output")
        facet = complete["run"]["facets"]["haiLaunch"]
        if job in DECLARED:
            require(facet["snapshotState"] == "complete", f"{job}: snapshot state {facet}")
            versions = {item["name"]: item["facets"]["version"]["datasetVersion"] for item in [*complete["inputs"], *complete["outputs"]]}
            wanted = {
                "silver": {
                    "hai_lakehouse.bronze.t1": "11",
                    "hai_lakehouse.bronze.t2": "12",
                    "hai_lakehouse.silver.s1": "21",
                    "hai_lakehouse.silver.s2": "22",
                },
                "gold": {"hai_lakehouse.silver.s1": "21", "hai_lakehouse.silver.s2": "22", "hai_lakehouse.gold.g1": "31"},
                "features": {"hai_lakehouse.gold.g1": "31", "hai_lakehouse.features.f1": "41"},
            }[job]
            require(versions == wanted, f"{job}: versions {versions}")
        else:
            require(
                facet["snapshotState"] == "missing" and facet["missingOutputs"] == OTHER_DECLARED["outputs"], f"{job}: no evidence must be missing: {facet}"
            )


def edges_equal_the_declared_lineage() -> None:
    """The datasets of a COMPLETE event are exactly the declared ones, in their declared order; a FAIL event names the inputs and no output."""
    for job, declared in DECLARED.items():
        complete = built(job)[1]
        named = (
            [{"namespace": item["namespace"], "name": item["name"]} for item in complete["inputs"]],
            [{"namespace": item["namespace"], "name": item["name"]} for item in complete["outputs"]],
        )
        require(named == (declared["inputs"], declared["outputs"]), f"{job}: edges {named}")
        failed = built(job, outcome="failed")[1]
        require(failed["outputs"] == [] and [item["name"] for item in failed["inputs"]] == [item["name"] for item in declared["inputs"]], f"{job}: {failed}")
        require(all("facets" not in item for item in failed["inputs"]), f"{job}: a failed job claims no pinned version")


def dbt_layers(mirror: dict[str, Any]) -> set[str]:
    """The mirror layers that dbt knows: those with a model folder of SQL files under ``dbt/models`` or a declared dbt source schema, from the dbt project."""
    yaml = importlib.import_module("yaml")
    models = ROOT / "dbt/models"
    known = {folder.name for folder in models.iterdir() if folder.is_dir() and any(folder.rglob("*.sql"))}
    for path in models.rglob("*.yml"):
        known |= {str(source["schema"]) for source in (yaml.safe_load(path.read_text()) or {}).get("sources", []) if "schema" in source}
    return {layer for layer, spec in mirror["layers"].items() if spec["namespace"] in known}


def dbt_mapping_problem(mirror: dict[str, Any], layers_with_dbt: set[str], places: dict[str, str]) -> str:
    """Why the dbt mapping is not the one of the mirror layers that have dbt models or sources (a layer without them needs no mapping), or ``""``."""
    wanted = {layer: spec["database"] for layer, spec in mirror["layers"].items() if layer in layers_with_dbt}
    return "" if places == wanted else f"the dbt mapping must name exactly the mirror layers that have dbt models or sources {sorted(wanted)}: {places}"


def a_mirror_layer_without_dbt_models_needs_no_dbt_mapping() -> None:
    mirror = json.loads((ROOT / "config/lakehouse/athena_mirror.json").read_text())
    dbt = dbt_layers(mirror)
    require({"silver", "gold", "features", "bronze"} <= dbt and "bronze_dictionary" not in dbt, f"the dbt layers are {sorted(dbt)}")
    extra = {**mirror, "layers": {**mirror["layers"], "no_models": {"namespace": "no_models", "database": "no_models"}}}
    require("no_models" not in dbt_layers(extra), "a layer without dbt models counts as a dbt layer")
    places = {layer: mirror["layers"][layer]["database"] for layer in dbt}
    require(dbt_mapping_problem(extra, dbt_layers(extra), places) == "", "a mirror layer without dbt models needs a dbt mapping")
    require(
        dbt_mapping_problem(mirror, dbt, {key: value for key, value in places.items() if key != "gold"}) != "", "a layer with dbt models may lack its mapping"
    )
    require(dbt_mapping_problem(mirror, dbt, {**places, "no_models": "no_models"}) != "", "a mapping may name a layer that has no dbt models")


def names_equal_the_connector_names() -> None:
    """A dataset name is the table FQN the Glue connector creates for the mirror, without its service name; the dbt connector writes to the same service and
    the same Glue databases (the models and the bronze sources are moved to them at ingestion). Every layer of athena_mirror.json is in the connector's
    schema filter, and every layer that has dbt models or sources is in the dbt mapping, so no dataset names a table the catalog does not read."""
    glue_source = json.loads((ROOT / "config/metadata/ingestion/glue.json").read_text())["source"]
    dbt_config = json.loads((ROOT / "config/metadata/ingestion/dbt.json").read_text())
    mirror = json.loads((ROOT / "config/lakehouse/athena_mirror.json").read_text())
    service, database = glue_source["serviceName"], glue_source["serviceConnection"]["config"]["databaseName"]
    require((service, database) == (SERVICE, "hai_lakehouse"), f"the Glue connector names {service}.{database}")
    require(dbt_config["source"]["serviceName"] == service, "the dbt connector must attach its models to the Glue mirror service")
    require(dbt_config["hai_glue_mapping"]["database"] == database, "the dbt mapping names another OpenMetadata database than the Glue connector")
    databases = {layer: spec["database"] for layer, spec in mirror["layers"].items()}
    require(
        set(databases) == set(MIRROR_SCHEMA) and all(databases[layer] == MIRROR_SCHEMA[layer] for layer in databases), f"the mirror config names {databases}"
    )
    problem = dbt_mapping_problem(mirror, dbt_layers(mirror), dbt_config["hai_glue_mapping"]["schemas"])
    require(not problem, problem)
    includes = set(glue_source["sourceConfig"]["config"]["schemaFilterPattern"]["includes"])
    require({f"^{name}$" for name in databases.values()} <= includes, f"the Glue connector's schema filter lacks a mirror database: {sorted(includes)}")
    item = ecs_lineage.dataset("gold", "fact_hai_measure")
    require(item == {"namespace": f"iceberg://{service}", "name": f"{database}.gold.fact_hai_measure"}, f"dataset {item}")
    require(ecs_lineage.connector_fqn(item) == f"{service}.{database}.gold.fact_hai_measure", f"FQN {ecs_lineage.connector_fqn(item)}")
    bronze = ecs_lineage.dataset("bronze", "cms_hai_hospital")
    require(bronze["name"] == f"{database}.bronze.cms_hai_hospital", f"bronze dataset {bronze}")
    require(ecs_lineage.connector_fqn(bronze) == f"{service}.{database}.bronze.cms_hai_hospital", "a bronze table resolves like any other layer's table")
    refuses(ecs_lineage.LineageRefused, lambda: ecs_lineage.dataset("Gold", "x;y"))
    refuses(ecs_lineage.LineageRefused, lambda: ecs_lineage.dataset("polaris_extra", "x"))
    refuses(
        ecs_lineage.LineageRefused,
        lambda: ecs_lineage.connector_fqn({"namespace": "iceberg://polaris", "name": f"{database}.gold.fact_hai_measure"}),
    )
    refuses(ecs_lineage.LineageRefused, lambda: ecs_lineage.connector_fqn({"namespace": f"iceberg://{service}", "name": "lakehouse.gold.fact_hai_measure"}))
    refuses(ecs_lineage.LineageRefused, lambda: ecs_lineage.connector_fqn({"namespace": f"iceberg://{service}", "name": f"{database}.lake.fact_hai_measure"}))
    for old_name in ("hai_mirror_gold.fact_hai_measure", "hai_mirror_bronze.cms_hai_hospital"):
        refuses(
            ecs_lineage.LineageRefused,
            lambda old_name=old_name: ecs_lineage.connector_fqn({"namespace": f"iceberg://{service}", "name": f"{database}.{old_name}"}),
        )
    for job in JOBS["jobs"]:
        for entry in [side for found in declared_today(job).values() for side in found]:
            require(entry["namespace"] == f"iceberg://{service}", f"{job}: declared namespace {entry['namespace']}")
            ecs_lineage.connector_fqn(entry)  # refuses a declared dataset the connector would name differently


def layer_table_events_carry_each_tables_own_edges() -> None:
    """A layer job's datasets travel in one event per published table, with the tables its own model reads in and itself out, so the receiver's pairing
    gives exactly the manifest's edges. Versions: an output has its snapshot, an input its pin."""
    check = validator()
    pins = {"t1": "11", "t2": "12", "s1": "21", "s2": "22", "g1": "31", "f1": "41"}
    for job, edges in EDGES.items():
        found = ecs_lineage.layer_table_events(ecs_lineage.S3Evidence(evidence_bucket(), BUCKET), DECLARED[job], invocation(job), facts(job))
        for event in found:
            require(not check(event), f"{job} {event['eventType']}: {check(event)[:3]}")
        want = {(glue(below, name)["name"], glue(job, table)["name"]) for table, reads in edges.items() for below, name in reads}
        require(table_pairs(found) == want, f"{job}: pairs {sorted(table_pairs(found) ^ want)}")
        require([event["eventType"] for event in found] == ["START", "COMPLETE"] * len(edges), f"{job}: event types")
        for event in (item for item in found if item["eventType"] == "COMPLETE"):
            require(len(event["outputs"]) == 1, f"{job}: one table per event: {event['outputs']}")
            for item in [*event["inputs"], *event["outputs"]]:
                require(item["facets"]["version"]["datasetVersion"] == pins[item["name"].split(".")[-1]], f"{job}: version of {item['name']}")
        started = [item for item in found if item["eventType"] == "START"]
        require(all(item["outputs"] == [] and "facets" not in item["inputs"][0] for item in started), f"{job}: START names no output and no version")
    failed = ecs_lineage.layer_table_events(ecs_lineage.S3Evidence(evidence_bucket(), BUCKET), DECLARED["gold"], invocation("gold"), facts("gold", "failed"))
    require(failed == [], "a job that did not succeed claims no table")


def real_gold_edges_are_not_a_cross_product() -> None:
    """With the real declared gold tables (137 silver inputs, 71 outputs), the events describe the recorded edges only, not the 9,727 pairs of one grouped
    event, and an input a table does not read is not paired with it."""
    declared = {job: declared_today(job) for job in ("silver", "gold", "features")}
    found = ecs_lineage.layer_table_events(ecs_lineage.S3Evidence(template_bucket(), BUCKET), declared["gold"], invocation("gold"), facts("gold"))
    wanted = real_edges(declared)["gold"]
    pairs = table_pairs(found)
    require(
        len(pairs) == sum(len(reads) for reads in wanted.values()) and len(pairs) < len(declared["gold"]["inputs"]) * len(declared["gold"]["outputs"]),
        f"{len(pairs)} table pairs",
    )
    unrelated = (glue("silver", "int_wonder_county_deaths")["name"], glue("gold", "dim_change_type")["name"])
    require(unrelated not in pairs, "a silver table the gold table does not read is paired with it")
    require(len([event for event in found if event["eventType"] == "COMPLETE"]) == len(declared["gold"]["outputs"]), "one event per published gold table")


def layer_task_event_names_no_dataset() -> None:
    """The task's own event and the facets the provider gets carry the run facet and no dataset, so the receiver cannot pair the layer's inputs with its
    outputs; the replay adds the per-table events."""
    rig = Rig()
    evidence_bucket(rig)
    operator(rig, None).execute(context())
    found = source(rig, spec(), DECLARED["gold"])
    for complete in (True, False):
        facets = found.facets(complete)
        require(facets["inputs"] == [] and facets["outputs"] == [], f"facets name datasets (complete={complete}): {facets}")
    require(found.facets(True)["run_facets"]["haiLaunch"]["snapshotState"] == "complete", "the facet still says the versions are complete")
    events = found.events()
    task, tables = events[:2], events[2:]
    require(all(item["inputs"] == [] and item["outputs"] == [] for item in task), "the task event names no dataset")
    require(task[1]["run"]["facets"]["haiLaunch"]["snapshotState"] == "complete" and len(tables) == 2, f"{len(tables)} table events")
    require(table_pairs(events) == {(glue("silver", "s1")["name"], glue("gold", "g1")["name"])}, f"pairs {table_pairs(events)}")
    broken = Rig()
    evidence_bucket(broken)
    operator(broken, None).execute(context())
    pin = f"lakehouse/layer_runs/gold/{RUN_OF['gold']}/silver_pins.json"
    broken.bucket.objects.pop(pin)
    refused = source(broken, spec(), DECLARED["gold"]).facets(True)
    require(refused["inputs"] == [] and refused["outputs"] == [], f"a refused record leaves no declared dataset: {refused}")
    require(pin in refused["run_facets"]["haiLaunch"]["refusal"], "the facet names the record")


def table_inputs_record_refusals() -> None:
    """A per-table inputs record that is missing, unreadable or wrong is refused by its key and the rule, and a refusal sends no table event."""
    key = "metadata/dbt/gold/" + RUN_OF["gold"] + "/table_inputs.json"

    def change(edit: Callable[[dict[str, Any]], None]) -> Callable[[Any], None]:
        return lambda bucket: edit_record(bucket, key, edit)

    cases: list[tuple[str, Callable[[Any], None], str]] = [
        ("missing", lambda b: b.objects.pop(key), "missing"),
        ("another run", change(lambda d: d.update(run_id=RUN_OF["features"])), "another run"),
        ("another layer", change(lambda d: d.update(layer="silver")), "layer"),
        ("a table nobody published", change(lambda d: d["tables"].update(g9=[])), "not a published table"),
        ("an input nobody pinned or published", change(lambda d: d["tables"].update(g1=[{"layer": "silver", "table": "s9"}])), "not declared"),
        ("an extra key", change(lambda d: d.update(extra=1)), "keys"),
        ("a duplicate key", lambda b: put(b, key, b'{"schema": 1, "schema": 1}'), "duplicate"),
        ("not JSON", lambda b: put(b, key, b"[nope"), "not JSON"),
        ("more than the limit", lambda b: put(b, key, b.objects[key].ljust(ecs_lineage.EVIDENCE_BYTES) + b"!"), "larger than"),
        ("an input that reads itself", change(lambda d: d["tables"].update(g1=[{"layer": "gold", "table": "g1"}])), "itself"),
    ]
    for label, edit, phrase in cases:
        bucket = evidence_bucket()
        edit(bucket)
        error = refuses(
            ecs_lineage.LineageRefused,
            lambda bucket=bucket: ecs_lineage.layer_table_events(ecs_lineage.S3Evidence(bucket, BUCKET), DECLARED["gold"], invocation("gold"), facts("gold")),
        )
        require(key in str(error) and phrase in str(error), f"{label}: the refusal must name the record and '{phrase}': {error}")
    bucket = evidence_bucket()
    bucket.deny_keys.add(key)
    error = refuses(
        ecs_lineage.EvidenceUnavailable,
        lambda: ecs_lineage.layer_table_events(ecs_lineage.S3Evidence(bucket, BUCKET), DECLARED["gold"], invocation("gold"), facts("gold")),
    )
    require(key in str(error) and "AccessDenied" in str(error), f"an unreadable record is never read as missing: {error}")
    error = refuses(ecs_lineage.LineageRefused, lambda: ecs_lineage.parse_record(key, b"{}".ljust(ecs_lineage.EVIDENCE_BYTES + 1)))
    require("larger than" in str(error), f"a record that the job itself holds is limited too: {error}")


def mutated(change: Callable[[Any], None]) -> Any:
    bucket = evidence_bucket()
    change(bucket)
    return bucket


def edit(bucket: Any, key: str, change: Callable[[dict[str, Any]], None]) -> None:
    document = json.loads(bucket.objects[key])
    change(document)
    put(bucket, key, document)


edit_record = edit


def refused_records() -> None:
    """Every invalid or mismatched record is refused, and the refusal names the evidence object and the rule."""
    layer = "lakehouse/layer_runs"
    silver, gold, features = RUN_OF["silver"], RUN_OF["gold"], RUN_OF["features"]
    gold_pin, silver_out = f"{layer}/gold/{gold}/silver_pins.json", f"{layer}/silver/{silver}/silver_snapshot.json"
    cases: list[tuple[str, str, Callable[[Any], None], str]] = [
        ("silver", f"{silver}/pins.json", lambda b: edit(b, f"{layer}/silver/{silver}/pins.json", lambda d: d.update(t3="13")), "not declared"),
        ("silver", f"{silver}/pins.json", lambda b: edit(b, f"{layer}/silver/{silver}/pins.json", lambda d: d.pop("t2")), "every declared input"),
        ("silver", f"{silver}/pins.json", lambda b: edit(b, f"{layer}/silver/{silver}/pins.json", lambda d: d.update(t1="abc")), "closed schema"),
        ("silver", f"{silver}/state/pinned.json", lambda b: b.objects.pop(f"{layer}/silver/{silver}/state/pinned.json"), "claim"),
        ("silver", f"{silver}/silver_snapshot.json", lambda b: edit(b, silver_out, lambda d: d["snapshot_set"].update(s9=29)), "not declared"),
        ("silver", f"{silver}/silver_snapshot.json", lambda b: edit(b, silver_out, lambda d: d.update(run_id=features)), "another run"),
        ("silver", f"{silver}/silver_snapshot.json", lambda b: edit(b, silver_out, lambda d: d.update(mode="publish_fixture")), "real mode"),
        ("gold", f"{gold}/silver_pins.json", lambda b: edit(b, gold_pin, lambda d: d.update(source_run_id=features)), "bound at launch"),
        ("gold", f"{gold}/silver_pins.json", lambda b: edit(b, gold_pin, lambda d: d["snapshot_set"].update(s1=99)), "frozen"),
        ("gold", f"{gold}/silver_pins.json", lambda b: put(b, gold_pin, b'{"schema": 1, "schema": 2}'), "duplicate"),
        ("gold", f"{gold}/silver_pins.json", lambda b: put(b, gold_pin, b"[not json"), "not JSON"),
        (
            "gold",
            f"{gold}/publish/commit.json",
            lambda b: edit(b, f"{layer}/gold/{gold}/publish/commit.json", lambda d: d.update(state="pending")),
            "committed",
        ),
        (
            "features",
            f"{features}/gold_pins.json",
            lambda b: edit(b, f"{layer}/features/{features}/gold_pins.json", lambda d: d.update(namespace="silver")),
            "gold",
        ),
    ]
    for job, key, change, phrase in cases:
        bucket = mutated(change)
        error = refuses(ecs_lineage.LineageRefused, lambda job=job, bucket=bucket: built(job, bucket=bucket))
        require(key in str(error) and phrase in str(error), f"{job} {key}: the refusal must name the object and '{phrase}': {error}")
    bucket = mutated(lambda b: b.deny_keys.add(gold_pin))
    error = refuses(ecs_lineage.EvidenceUnavailable, lambda: built("gold", bucket=bucket))
    require(gold_pin in str(error) and "AccessDenied" in str(error), f"an unreadable pin is never read as missing: {error}")
    bucket = mutated(lambda b: b.objects.pop(gold_pin))
    error = refuses(ecs_lineage.LineageRefused, lambda: built("gold", bucket=bucket))
    require(gold_pin in str(error) and "missing" in str(error), f"a succeeded job without its pin is refused: {error}")
    bucket = mutated(lambda b: b.objects.pop(silver_out))
    complete = built("silver", bucket=bucket)[1]
    facet = complete["run"]["facets"]["haiLaunch"]
    require(facet["snapshotState"] == "missing" and facet["missingOutputs"] == DECLARED["silver"]["outputs"], f"a missing output record: {facet}")
    require(all("facets" not in item for item in complete["outputs"]), "no output version without its record")


ODD = "a\nreplay refused: \u2028\x1b[2J" + "b" * 5000  # a value that would write lines of its own into a diagnostic
NOT_PLAIN = "<not a plain name>"


def a_refusal_shows_no_text_that_can_write_a_line() -> None:
    """Every refusal that shows a value of a record shows a plain name as it is and a fixed text for anything else, so a record writes no line of a log."""
    layer = "lakehouse/layer_runs"
    silver, gold = RUN_OF["silver"], RUN_OF["gold"]
    silver_out, gold_pin, commit = (
        f"{layer}/silver/{silver}/silver_snapshot.json",
        f"{layer}/gold/{gold}/silver_pins.json",
        f"{layer}/gold/{gold}/publish/commit.json",
    )
    times = f"{layer}/gold/{gold}/{ecs_lineage.TIMES_FILE}"
    stamped = {"schema": 1, "run_id": gold, "started_at": START, "completed_at": END}

    def said(call: Callable[[], Any]) -> str:
        return str(refuses(ecs_lineage.LineageRefused, call))

    def job(name: str, key: str, value: Any, *path: str) -> str:
        """The refusal of the job ``name`` when the record at ``key`` holds ``value`` at ``path``."""

        def change(document: dict[str, Any]) -> None:
            for part in path[:-1]:
                document = document[part]
            document[path[-1]] = value

        bucket = mutated(lambda b: edit(b, key, change))
        return said(lambda: ecs_lineage.layer_table_events(ecs_lineage.S3Evidence(bucket, BUCKET), DECLARED[name], invocation(name), facts(name)))

    def model(key: str, field: str, value: str) -> str:
        bucket, declared, found = model_set_evidence()
        edit(bucket, key, lambda document: document.update({field: value}))
        return said(lambda: ecs_lineage.job_lineage("features", invocation("features"), declared, ecs_lineage.S3Evidence(bucket, BUCKET), found))

    def dictionary(value: str, name: str) -> str:
        entry = {"describes": "21", "snapshot": "81", "glossary": False}
        part = {"glossary_snapshot": "99", "tables": {value if name == "table" else "s1": {**entry, "snapshot": value} if name == "snapshot" else entry}}
        bucket = evidence_bucket()
        put_dictionaries(bucket, "silver", {}, lineage=part, **({"namespace": value} if name == "namespace" else {}))
        return layer_events_over("silver", bucket)[1].removesuffix("\n")

    def timed(value: str) -> str:
        bucket = evidence_bucket()
        put(bucket, times, {**stamped, "started_at": value})
        return said(lambda: ecs_lineage.job_times(ecs_lineage.S3Evidence(bucket, BUCKET), "gold", gold, complete=True))

    def task(value: str) -> str:
        fields = {**dict.fromkeys(ecs_lineage.INVOCATION_FIELDS, "gold_build"), "attempt": 1, "input_run": "latest", "deadline_epoch": 1}
        return said(lambda: job_lineage.parse_invocation(json.dumps({**fields, "task_id": value})))

    features = f"{layer}/features"
    values: dict[str, Callable[[str], str]] = {
        "the namespace of an output record": lambda value: job("silver", silver_out, value, "namespace"),
        "the state of a commit record": lambda value: job("gold", commit, value, "state"),
        "the feature set of a model set's record": lambda value: model(f"{features}/{MODEL_RUN}/features_snapshot.json", "feature_set", value),
        "the base run of a model set's record": lambda value: model(f"{features}/{MODEL_RUN}/features_snapshot.json", "base_run", value),
        "the feature set of a base run's record": lambda value: model(f"{features}/{RUN_OF['features']}/features_snapshot.json", "feature_set", value),
        "a table of a snapshot set": lambda value: job("silver", silver_out, 1, "snapshot_set", value),
        "the input run of a pin": lambda value: job("gold", gold_pin, value, "source_run_id"),
        "the namespace of a dictionary record": lambda value: dictionary(value, "namespace"),
        "a table of a dictionary record": lambda value: dictionary(value, "table"),
        "a snapshot of a dictionary record": lambda value: dictionary(value, "snapshot"),
        "a time of the times record": timed,
        "the task of a launch identity": task,
        "a table of a dataset": lambda value: said(lambda: ecs_lineage.dataset("gold", value)),
    }
    for label, refusal in values.items():
        odd = refusal(ODD)
        require(NOT_PLAIN in odd and odd.isprintable() and len(odd) < 500, f"{label}: a value with a line break is shown: {odd[:300]!r}")
        shown = refusal("Known-name")
        require("Known-name" in shown and NOT_PLAIN not in shown, f"{label}: a plain name is still shown: {shown}")
    longest = "a/" * 128
    require([ecs_lineage.plain(longest), ecs_lineage.plain(f"{longest}a")] == [longest, NOT_PLAIN], "a name of at most 256 characters is shown")
    event = ecs_lineage.events(ecs_lineage.JobLineage([], []), invocation("gold"), facts("gold"))[0]
    broken = said(lambda: ecs_lineage.check_event({**event, "eventTime": ODD, "run": {**event["run"], "runId": 5}}))
    require("$.run.runId" in broken and broken.isprintable() and "replay refused" not in broken, f"an event that is not valid: {broken[:300]!r}")
    facets = {**event["run"]["facets"], "haiLaunch": {ODD: 1}}
    broken = said(lambda: ecs_lineage.check_event({**event, "run": {**event["run"], "facets": facets}}))
    require("haiLaunch" in broken and broken.isprintable() and "replay refused" not in broken, f"a launch facet that is not valid: {broken[:300]!r}")
    repeated_key = json.dumps({"x": 1, ODD: 1})[:-1] + f", {json.dumps(ODD)}: 2}}"
    manifest = str(refuses(run_manifest.ManifestError, lambda: run_manifest.parse(repeated_key.encode())))
    require(NOT_PLAIN in manifest and manifest.isprintable(), f"a repeated key of a run manifest: {manifest[:300]!r}")


def operator(rig: Rig, lineage: Callable[[bool], Any] | None) -> Any:
    class Operator(LaunchGuarantees, StandInEcsRunTaskOperator):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)  # the stand-in metaclass wraps __init__ only when the subclass has its own, as Airflow does

    built_operator = Operator(job=spec(), launcher=rig.launcher, lineage=lineage, task_definition="stand-in", cluster=CLUSTER, overrides={})
    built_operator.client = rig.ecs
    return built_operator


def context() -> dict[str, Any]:
    return {"ti": SimpleNamespace(dag_id="gold_transform_dag", task_id="job", run_id=f"manual__{RUN}", map_index=-1, try_number=1)}


def source(rig: Rig, job: JobSpec, declared: dict[str, Any]) -> ecs_lineage.LineageSource:
    return ecs_lineage.LineageSource(
        job=job.job,
        run_id=job.run_id,
        attempt=job.attempt,
        invocation=invocation("gold"),
        declared=declared,
        evidence=ecs_lineage.S3Evidence(rig.bucket, BUCKET),
        store=S3LaunchStore(rig.bucket, BUCKET, PREFIX),
    )


def operator_returns_the_facets() -> None:
    """After a real launch the operator returns the run facet with the versions' state and no dataset (a layer's datasets travel in per-table events); a
    refused record never fails the task and is named in the facet."""
    rig = Rig()
    evidence_bucket(rig)
    built_operator = operator(rig, source(rig, spec(), DECLARED["gold"]).facets)
    built_operator.execute(context())
    found = built_operator.get_openlineage_facets_on_complete(None)
    require(found["inputs"] == [] and found["outputs"] == [], f"a layer job's facets name no dataset: {found}")
    require(found["run_facets"]["haiLaunch"]["snapshotState"] == "complete", f"facet {found['run_facets']}")
    require(found["run_facets"]["haiLaunch"]["boundInputRun"] == BOUND["input_run"], "the facet names the input run bound at launch")
    failed = built_operator.get_openlineage_facets_on_failure(None)
    require(failed["outputs"] == [] and failed["inputs"] == [], f"on failure: {failed}")
    edit(rig.bucket, f"lakehouse/layer_runs/gold/{RUN}/silver_pins.json", lambda d: d["snapshot_set"].update(s2=98))
    found = built_operator.get_openlineage_facets_on_complete(None)
    facet = found["run_facets"]["haiLaunch"]
    require(facet["snapshotState"] == "refused" and "silver_pins.json" in facet["refusal"], f"a refused record shows in the facet: {facet}")
    require(found["inputs"] == [] and found["outputs"] == [], "a refused record leaves no dataset")

    def broken(complete: bool) -> Any:
        raise RuntimeError("synthetic failure of the lineage source")

    plain = operator(Rig(), broken)
    require(plain.get_openlineage_facets_on_complete(None) is None, "a broken lineage source gives no lineage and raises nothing")
    require(operator(Rig(), None).get_openlineage_facets_on_complete(None) is None, "an operator without a lineage source gives none")


def unreadable_output_record() -> None:
    """A role that may not read the one optional record, a succeeded job's output record, gives the declared outputs without versions and a facet that says
    the record was unreadable, not missing. Every other read still refuses on AccessDenied, and a readable record still adds its versions."""
    layer = "lakehouse/layer_runs"
    silver, gold = RUN_OF["silver"], RUN_OF["gold"]
    commit = f"{layer}/gold/{gold}/publish/commit.json"
    check = validator()
    versions = built("gold")[1]
    require(all(item["facets"]["version"]["datasetVersion"] == "31" for item in versions["outputs"]), "a readable output record adds its versions")
    require(versions["run"]["facets"]["haiLaunch"]["snapshotState"] == "complete", "a readable output record is complete")
    complete = built("gold", bucket=mutated(lambda b: b.deny_keys.add(commit)))[1]
    facet = complete["run"]["facets"]["haiLaunch"]
    require(facet["snapshotState"] == "unreadable", f"a denied output record is unreadable, not missing: {facet}")
    require(facet["missingOutputs"] == DECLARED["gold"]["outputs"], f"every declared output lacks its version: {facet}")
    require(commit in facet["refusal"] and "AccessDenied" in facet["refusal"], f"the facet names the record and the denial: {facet}")
    require([{key: item[key] for key in ("namespace", "name")} for item in complete["outputs"]] == DECLARED["gold"]["outputs"], "the declared outputs are sent")
    require(all("facets" not in item for item in complete["outputs"]), "no output version without its record")
    require(all("version" in item["facets"] for item in complete["inputs"]), "the input versions stay")
    require(not check(complete), f"the unreadable event is valid: {check(complete)[:3]}")
    absent = built("gold", bucket=mutated(lambda b: b.objects.pop(commit)))[1]["run"]["facets"]["haiLaunch"]
    require(absent["snapshotState"] == "missing" and "refusal" not in absent, f"an absent output record is still missing: {absent}")
    denied = [
        ("gold", f"{layer}/gold/{gold}/silver_pins.json"),
        ("gold", f"{layer}/silver/{silver}/silver_snapshot.json"),  # the input run's output record, a required read
        ("silver", f"{layer}/silver/{silver}/pins.json"),
        ("silver", f"{layer}/silver/{silver}/state/pinned.json"),
    ]
    for job, key in denied:
        error = refuses(ecs_lineage.EvidenceUnavailable, lambda job=job, key=key: built(job, bucket=mutated(lambda b: b.deny_keys.add(key))))
        require(key in str(error) and "AccessDenied" in str(error), f"{job}: a denied required record {key} is never read as missing: {error}")
    unready = Rig()
    source_bucket = evidence_bucket(unready)
    source_bucket.deny_keys.add(commit)
    operator(unready, source(unready, spec(), DECLARED["gold"]).facets).execute(context())
    found = source(unready, spec(), DECLARED["gold"]).facets()
    require(found["run_facets"]["haiLaunch"]["snapshotState"] == "unreadable", f"the live facets say unreadable: {found['run_facets']}")
    require(found["inputs"] == [] and found["outputs"] == [], f"the live facets name no dataset: {found}")


def receiver_gets_the_bearer_and_the_timeout() -> None:
    """The events reach the stand-in at the lineage route with the bearer credential; a receiver that does not answer is left after the 5 s limit."""
    require(ecs_lineage.ROUTE == "/api/v1/openlineage/lineage" and ecs_lineage.DELIVERY_SECONDS == 5.0, "the route and the 5 second limit are fixed")
    events = built("gold")
    with receiving() as receiver:
        for event in events:
            status = ecs_lineage.post_event(receiver.url, ecs_lineage.canonical(event).encode(), CREDENTIAL)
            require(status == 200, f"status {status}")
    require([item["path"] for item in receiver.requests] == [ecs_lineage.ROUTE] * 2, f"paths {receiver.requests}")
    require(all(item["authorization"] == f"Bearer {CREDENTIAL}" for item in receiver.requests), "every request carries the bearer credential")
    require([json.loads(item["body"]) for item in receiver.requests] == events, "the stand-in received the events byte for byte")
    with receiving(delay=30.0) as slow:
        began = time.monotonic()
        error = refuses(ecs_lineage.DeliveryFailed, lambda: ecs_lineage.post_event(slow.url, b"{}", CREDENTIAL))
        spent = time.monotonic() - began
    require(4.5 <= spent < 7.0, f"a slow receiver is left after the limit, not before and not much later: {spent:.2f} s ({error})")
    require(CREDENTIAL not in str(error), "a delivery error never shows the credential")


def replay_rebuilds_the_same_events() -> None:
    """The replay command rebuilds the events from the launch records and the evidence, byte for byte, any number of times, and writes nothing."""
    rig = Rig()
    evidence_bucket(rig)
    operator(rig, None).execute(context())
    writes = rig.bucket.count("put_object")
    arguments = ["--bucket", BUCKET, "--job", "gold", "--run-id", RUN, "--attempt", "1", "--template", "gold_build"]
    arguments += ["--dag-id", "gold_transform_dag", "--task-id", "job", "--dag-run-id", f"manual__{RUN}"]
    first, second = (ecs_lineage.replay(rig.bucket, arguments, declared=DECLARED["gold"]) for _ in range(2))
    require(first == second and len(first) == 4, "two replays give the same bytes: the task's START and COMPLETE and the table's")
    expected = source(rig, spec(), DECLARED["gold"])
    require([json.loads(line) for line in first] == expected.events(), "the replay equals the events the operator's source builds")
    require(rig.bucket.count("put_object") == writes, "a replay writes nothing to the bucket")
    check = validator()
    require(all(not check(json.loads(line)) for line in first), "replayed events are valid")
    with receiving() as receiver:
        for _ in range(2):
            ecs_lineage.replay(rig.bucket, arguments, declared=DECLARED["gold"], send=(receiver.url, CREDENTIAL))
    bodies = [item["body"] for item in receiver.requests]
    require(len(bodies) == 8 and bodies[:4] == bodies[4:] and [body.decode() for body in bodies[:4]] == first, "a second send repeats the same events")
    unended = Rig()
    evidence_bucket(unended)
    error = refuses(ecs_lineage.LineageRefused, lambda: ecs_lineage.replay(unended.bucket, arguments, declared=DECLARED["gold"]))
    require("nothing to rebuild yet" in str(error), f"a launch that has not ended has nothing to replay: {error}")
    printed = io.StringIO()
    with contextlib.redirect_stderr(printed):
        refuses(SystemExit, lambda: ecs_lineage.main(["replay", *arguments, "--job", "silver"], client_factory=lambda: rig.bucket))
        refuses(SystemExit, lambda: ecs_lineage.replay(rig.bucket, [*arguments, "--job", "silver"], declared=DECLARED["gold"]))
    require(printed.getvalue().count("argument --job: given more than once") == 2, f"a second job is refused by name: {printed.getvalue()[-300:]}")


PINS_CODE = manifest_source.PINS_CODE
SILVER_CONTRACT = manifest_source.CONTRACTS["silver"]
BRONZE_MAP = manifest_source.BRONZE_MAP
CODE_RUN = "bronze_abcdef10"  # the code run that staged the archive of the silver runs below
REVISION = "a" * 40


def declared_today(job: str) -> dict[str, Any]:
    """Today's declaration of a job for a case: a silver run's is its manifest's (here that of this checkout's files), any other job's is read from files."""
    if job == "silver":
        return ecs_lineage.declared_from_manifest("silver", manifest_source.from_checkout(ROOT, REVISION))
    return ecs_lineage.declared_lineage(job)


def staged_texts(overrides: dict[str, str]) -> dict[str, str]:
    """The declaration files of a staged revision: today's text of each, or the text of ``overrides``."""
    return {path: overrides.get(path, (ROOT / path).read_text()) for path in manifest_source.FILES}


def staged_archive(revision: str, overrides: dict[str, str], *, manifest: bytes | None = None, bare: bool = False) -> bytes:
    """A ``git archive`` of one run's staged code under the pax header that carries ``revision``: the run manifest of the files of ``overrides`` (or the bytes
    of ``manifest``) and a member that is not wanted. ``bare`` leaves the manifest out, as an archive of before run manifests."""
    buffer = io.BytesIO()
    held = manifest if manifest is not None else manifest_source.from_texts(REVISION, staged_texts(overrides)).to_bytes()
    with tarfile.open(fileobj=buffer, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": revision}) as tar:
        for name, body in (("dbt/dbt_project.yml", b"name: hai\n"), *(() if bare else ((run_manifest.MANIFEST_NAME, held),))):
            member = tarfile.TarInfo(name)
            member.size = len(body)
            tar.addfile(member, io.BytesIO(body))
    return buffer.getvalue()


def staged_declaration(overrides: dict[str, str]) -> dict[str, Any]:
    """The silver declaration of the staged files, derived as the code derives it."""
    return ecs_lineage.declared_from_manifest("silver", manifest_source.from_texts(REVISION, staged_texts(overrides)))


class SilverRun:
    """A succeeded silver run of the staged files ``overrides``: its evidence is that declaration's, whatever today's files say. ``archive`` stages other
    bytes than the evidence's, ``claimed`` is the digest the launch bound (default: the archive's), ``identity`` changes the identity record."""

    def __init__(
        self, overrides: dict[str, str] | None = None, *, identity: dict[str, Any] | None = None, archive: bytes | None = None, claimed: str | None = None
    ) -> None:
        overrides = overrides or {}
        self.declared = staged_declaration(overrides)
        stage = staged_archive(REVISION, overrides) if archive is None else archive
        self.digest = claimed or hashlib.sha256(stage).hexdigest()
        today = {job: declared_today(job) for job in ("silver", "gold", "features")}
        run, self.bucket = RUN_OF["silver"], template_bucket()
        key = f"lakehouse/layer_runs/silver/{run}"
        put(self.bucket, f"{key}/pins.json", {name: str(value) for name, value in tables_of(self.declared["inputs"]).items()})
        put(
            self.bucket,
            f"{key}/silver_snapshot.json",
            {"schema": 1, "run_id": run, "mode": "real", "namespace": "silver", "snapshot_set": tables_of(self.declared["outputs"])},
        )
        put_table_inputs(self.bucket, "silver", real_edges({**today, "silver": self.declared})["silver"])
        record = {"run_id": run, "layer": "silver", "mode": "real", "code_run": CODE_RUN, "code_sha256": self.digest, "git_revision": REVISION}
        put(self.bucket, f"{key}/layer_run.json", {**record, **(identity or {})})
        if archive is not None or identity is None or identity.get("code_run", CODE_RUN) == CODE_RUN:
            put(self.bucket, f"lakehouse/run_stage/{CODE_RUN}/inputs/code.tar.gz", stage)

    def replay(self, outcome: str = "succeeded") -> list[str]:
        run = RUN_OF["silver"]
        arguments = ["--bucket", BUCKET, "--job", "silver", "--run-id", run, "--attempt", "1", "--template", "silver_build"]
        arguments += ["--dag-id", "silver_transform_dag", "--task-id", "job", "--dag-run-id", f"manual__{run}"]
        with mock.patch.object(ecs_lineage, "launch_facts", lambda *_arguments: replace(facts("silver", outcome), code_digest=self.digest)):
            return ecs_lineage.replay(self.bucket, arguments)


def silver_replay_follows_the_staged_code_of_the_run() -> None:
    """The replay of a succeeded silver run is judged by the declaration files of its own staged code archive, which must hash to the code digest of the launch
    claim, and by the Git revision that archive carries: the pin policy, the bronze table map, the silver sources and the silver publish contract of the
    revision that ran, never today's files. A run from before the stored copies were pinned replays with its own pins, an earlier table map and publish
    contract replay with their own tables, and an identity record that names another revision, other bytes or no archive is refused by its key. The launch
    outcome is read first: a failed attempt needs no identity record (it may have failed before it pinned)."""
    stored_copies = glue("bronze", "stored_copies")["name"]
    legacy = SilverRun({PINS_CODE: ""})
    lines = legacy.replay()
    require(len(lines) > 0 and stored_copies not in "".join(lines), "a run of the revision before the stored copies were pinned replays with its own pins")
    earlier = SilverRun({PINS_CODE: 'PINNED_ALWAYS = ("file_metadata", "stored_copies")\n'})
    require(
        any(stored_copies in json.dumps(json.loads(line)["inputs"]) for line in earlier.replay()),
        "a run that pinned the stored copies replays with its own pins",
    )
    require(
        any(stored_copies in json.dumps(json.loads(line)["inputs"]) for line in SilverRun().replay()), "a run of this revision replays with its full pin set"
    )
    # a pin policy that is not the staged code's is refused
    refuses(ecs_lineage.LineageRefused, lambda: replay_with_pins(SilverRun({PINS_CODE: ""}), SilverRun().declared))
    # the declarations of an earlier revision: a bronze table that today's map has and the earlier one lacked, and a publish contract of other tables
    today = declared_today("silver")
    policy = manifest_source.from_checkout(ROOT, REVISION).pin_policy
    pinned_now = [item["name"].split(".")[-1] for item in today["inputs"] if item["name"].split(".")[-1] not in policy]
    older_map = json.loads((ROOT / BRONZE_MAP).read_text())
    older_map["tables"] = [entry for entry in older_map["tables"] if entry["table"] != pinned_now[0]]
    contract = json.loads((ROOT / SILVER_CONTRACT).read_text())
    kept = sorted(contract["publish"]["tables"])
    tables = contract["publish"]["tables"]
    contract["publish"]["tables"] = {**{name: tables[name] for name in kept[1:]}, "retired_silver_table": {"merge_key": ["retired_key"]}}
    older = SilverRun({BRONZE_MAP: json.dumps(older_map), SILVER_CONTRACT: json.dumps(contract)})
    require(len(older.declared["inputs"]) == len(today["inputs"]) - 1, "the earlier table map pins one bronze table fewer")
    text = "".join(older.replay())
    dropped_input, dropped_output = glue("bronze", pinned_now[0])["name"], glue("silver", kept[0])["name"]
    require(
        f'"{dropped_input}"' not in text and f'"{dropped_output}"' not in text and f'"{glue("silver", "retired_silver_table")["name"]}"' in text,
        "the replay of an earlier revision names its own tables",
    )
    # the revision is the archive's, not the record's
    error = refuses(ecs_lineage.LineageRefused, lambda: SilverRun(identity={"git_revision": "b" * 40}).replay())
    require("layer_run.json" in str(error) and "revision" in str(error), f"an identity naming another valid commit than the archive's is refused: {error}")
    other = staged_archive(REVISION, {PINS_CODE: ""})
    error = refuses(ecs_lineage.LineageRefused, lambda: SilverRun(archive=other, claimed="d" * 64).replay())
    require("digest that the launch bound" in str(error), f"an archive that is not the one the launch bound is refused: {error}")
    error = refuses(ecs_lineage.LineageRefused, lambda: SilverRun(archive=staged_archive("not a commit", {})).replay())
    require("commit ID" in str(error), f"an archive that carries no commit ID is refused: {error}")
    error = refuses(ecs_lineage.LineageRefused, lambda: SilverRun(identity={"code_run": "bronze_deadbeef"}).replay())
    require("code.tar.gz" in str(error), f"a run whose staged archive is missing is refused by its key: {error}")
    for name, changes in {
        "another run": {"run_id": "silver_deadbeef"},
        "another layer": {"layer": "gold"},
        "another mode": {"mode": "fixture"},
        "other staged code than the launch bound": {"code_sha256": "d" * 64},
        "no staged code": {"code_sha256": None},
        "no code run": {"code_run": None},
        "no Git revision": {"git_revision": "not a revision"},
    }.items():
        error = refuses(ecs_lineage.LineageRefused, lambda changes=changes: SilverRun(identity=changes).replay())
        require("layer_run.json" in str(error), f"an identity record of {name} is refused by its key: {error}")
    bare = SilverRun()
    bare.bucket.objects.pop(f"lakehouse/layer_runs/silver/{RUN_OF['silver']}/layer_run.json")
    error = refuses(ecs_lineage.LineageRefused, bare.replay)
    require("layer_run.json" in str(error), f"a successful run with no identity record cannot say which code it ran: {error}")
    failed = SilverRun()
    kinds = [json.loads(line)["eventType"] for line in failed.replay("failed")]
    require(kinds == ["START", "FAIL"], f"an attempt that failed before it pinned replays its START and FAIL with no identity record: {kinds}")


def replay_with_pins(run: SilverRun, wrong: dict[str, Any]) -> list[str]:
    """The replay of ``run`` after its pin file is replaced by the one that ``wrong``'s declaration names: the pins are not the staged code's."""
    put(run.bucket, f"lakehouse/layer_runs/silver/{RUN_OF['silver']}/pins.json", {n: str(v) for n, v in tables_of(wrong["inputs"]).items()})
    return run.replay()


DECLARATION_TEXTS = ("data_contracts/lakehouse", "bronze_tables.json", "_bronze__sources.yml", "scripts/lakehouse/pins.py")


@contextmanager
def no_declaration_reads() -> Iterator[list[str]]:
    """Every open of a declaration file of a checkout (the publish contracts, the bronze table map, the silver sources, the pin code) fails, as if the file had
    been moved or deleted after the submit, and is recorded."""
    seen: list[str] = []
    original = {name: getattr(Path, name) for name in ("read_text", "read_bytes", "open")}
    opener = open

    def guard(path: Any) -> None:
        if any(text in str(path) for text in DECLARATION_TEXTS):
            seen.append(str(path))
            raise FileNotFoundError(str(path))

    def patched(name: str) -> Callable[..., Any]:
        def call(self: Path, *arguments: Any, **keywords: Any) -> Any:
            guard(self)
            return original[name](self, *arguments, **keywords)

        return call

    def plain_open(file: Any, *arguments: Any, **keywords: Any) -> Any:
        guard(file)
        return opener(file, *arguments, **keywords)

    with (
        mock.patch.object(Path, "read_text", patched("read_text")),
        mock.patch.object(Path, "read_bytes", patched("read_bytes")),
        mock.patch.object(Path, "open", patched("open")),
        mock.patch("builtins.open", plain_open),
    ):
        yield seen


def silver_lineage_reads_no_declaration_file_after_the_submit() -> None:
    """Moving or deleting every declaration file of the checkout after the submit leaves a valid silver run replayed with the same bytes by the replay command
    and built with the same events and facet by both Airflow paths (the step after the job and the run facet the launch operator hands the provider)."""
    from orchestration import airflow_steps
    from orchestration.interface import SubmissionRequest

    run_id = RUN_OF["silver"]
    silver = SilverRun()
    before = silver.replay()
    require(len(before) > 2, "the run replays events")
    with no_declaration_reads() as seen:
        after = silver.replay()
        store = S3LaunchStore(silver.bucket, BUCKET, PREFIX)
        evidence = ecs_lineage.S3Evidence(silver.bucket, BUCKET)
        request = SubmissionRequest("silver_build", run_id, "real", 1, "silver_transform_dag", "job", f"manual__{run_id}")
        sent: list[Any] = []
        with mock.patch.object(ecs_lineage, "launch_facts", lambda *_arguments: replace(facts("silver"), code_digest=silver.digest)):
            facet = airflow_steps.lineage_factory(evidence, store)(request, replace(spec(), job="silver", run_id=run_id, attempt=1))(True)
            with mock.patch.object(airflow_steps, "send_table_events", sent.append):
                services: Any = SimpleNamespace(evidence=evidence, preflight=SimpleNamespace(store=store))
                airflow_steps.send_job_table_events(services, request, "silver", 1)
            built = [canonical_line for source in sent for canonical_line in source.table_lines()]
    require(not seen, f"a declaration file of a checkout was opened on the silver paths: {seen}")
    require(after == before, "the replay after the move gives the bytes of the replay before it")
    require(facet["run_facets"]["haiLaunch"]["snapshotState"] == "complete", f"the Airflow run facet is complete: {facet['run_facets']['haiLaunch']}")
    require(len(sent) == 1 and len(built) > 0, "the Airflow step builds the table events")


class OneObject:
    """An S3 client whose one object is ``body``."""

    def __init__(self, body: Any) -> None:
        self.body = body

    def get_object(self, **_keywords: str) -> dict[str, Any]:
        return {"Body": self.body}


class Streamed:
    """A response body that records that it was closed; ``block`` makes a read wait until it is closed."""

    def __init__(self, data: bytes, block: bool = False) -> None:
        self.data, self.closed, self.block, self.released = io.BytesIO(data), False, block, threading.Event()

    def read(self, size: int) -> bytes:
        if self.block:
            self.released.wait(10)
        return self.data.read(size)

    def close(self) -> None:
        self.closed = True
        self.released.set()


def silver_archive_is_read_within_limits_and_its_stream_is_always_closed() -> None:
    """The staged archive of a silver run is read by the one bounded reader: a good archive, an archive over its compressed limit, one that expands past its
    limit below the tar parser, one that is not the bound digest, one that stalls and one with no manifest are each refused or read, and the response is
    closed on every exit, an early refusal included."""
    archive = staged_archive(REVISION, {})
    digest = hashlib.sha256(archive).hexdigest()

    def read(data: bytes, bound: str, *, block: bool = False) -> tuple[Any, Streamed]:
        body = Streamed(data, block)
        try:
            return ecs_lineage.staged_manifest(ecs_lineage.S3Evidence(OneObject(body), BUCKET), CODE_RUN, bound), body
        except ecs_lineage.LineageRefused as error:
            return error, body

    found, body = read(archive, digest)
    require(isinstance(found, run_manifest.RunManifest) and body.closed, f"a good archive gives its manifest and closes the stream: {found}")
    for name, limits, data, bound, block, text in (
        ("over the compressed limit", archive_reader.ArchiveLimits(archive=len(archive) - 1), archive, digest, False, "too large"),
        ("expanding past the limit", archive_reader.ArchiveLimits(unpacked=2000), archive, digest, False, "too large"),
        ("not the bound digest", archive_reader.LIMITS, archive, "d" * 64, False, "digest that the launch bound"),
        ("stalled", archive_reader.ArchiveLimits(read_seconds=0.2, seconds=5), archive, digest, True, "did not return before its deadline"),
    ):
        with mock.patch.object(archive_reader, "LIMITS", limits):
            started = time.monotonic()
            error, body = read(data, bound, block=block)
        require(isinstance(error, ecs_lineage.LineageRefused) and text in str(error), f"an archive {name} is refused: {error}")
        require(body.closed, f"the stream of an archive {name} is closed")
        require(time.monotonic() - started < 3, f"an archive {name} is refused without waiting for the stream")
    bare = staged_archive(REVISION, {}, bare=True)
    error, body = read(bare, hashlib.sha256(bare).hexdigest())
    require(
        isinstance(error, ecs_lineage.LineageRefused) and "drain it" in str(error) and body.closed,
        f"an archive with no manifest is refused with the drain text: {error}",
    )
    other = staged_archive("b" * 40, {})
    error, body = read(other, hashlib.sha256(other).hexdigest())
    require(
        isinstance(error, ecs_lineage.LineageRefused) and "revision" in str(error) and body.closed,
        f"a manifest of another revision than the archive's is refused: {error}",
    )
    altered = json.loads(manifest_source.from_texts(REVISION, staged_texts({})).to_bytes())
    altered["pin_tables"] = altered["pin_tables"][:-1]
    tampered = staged_archive(REVISION, {}, manifest=json.dumps(altered).encode())
    error, body = read(tampered, hashlib.sha256(tampered).hexdigest())
    require(
        isinstance(error, ecs_lineage.LineageRefused) and "pin_tables" in str(error) and body.closed,
        f"a manifest that is not self-consistent is refused: {error}",
    )
    for code in ("NoSuchKey", "AccessDenied"):
        refused = ClientErrorClient(code)
        try:
            ecs_lineage.staged_manifest(ecs_lineage.S3Evidence(refused, BUCKET), CODE_RUN, digest)
        except (ecs_lineage.LineageRefused, ecs_lineage.EvidenceDenied) as error:
            require(type(error) is (ecs_lineage.LineageRefused if code == "NoSuchKey" else ecs_lineage.EvidenceDenied), f"{code}: {type(error).__name__}")
        else:
            raise AssertionError(f"{code} was not refused")


class ClientErrorClient:
    """An S3 client whose every read answers ``code``."""

    def __init__(self, code: str) -> None:
        self.code = code

    def get_object(self, **_keywords: str) -> Any:
        from botocore.exceptions import ClientError

        raise ClientError({"Error": {"Code": self.code, "Message": "synthetic"}}, "GetObject")


def silver_failed_attempt_reads_no_evidence_object_and_no_archive() -> None:
    """A failed silver attempt is replayed from the launch records alone: every object of the bucket answers AccessDenied (its evidence may be absent in
    production, where an absent key answers so), no archive is read, and the events carry the launch records' times."""
    failed = SilverRun()
    failed.bucket.deny_keys.update(failed.bucket.objects)
    events = [json.loads(line) for line in failed.replay("failed")]
    require([event["eventType"] for event in events] == ["START", "FAIL"], f"a failed attempt replays START and FAIL: {[e['eventType'] for e in events]}")
    require(events[0]["eventTime"] == ecs_lineage.utc_time(START), f"the START carries the launch record's time: {events[0]['eventTime']}")
    require(all(event["inputs"] == [] and event["outputs"] == [] for event in events), "a failed attempt claims no dataset")


def silver_replay_of_a_failed_attempt_never_reads_the_times_record() -> None:
    """A silver attempt that failed before it pinned wrote no times record, and the launch role gets AccessDenied for the absent key: its replay uses the
    launch records' times and reads no times object. The table events of a succeeded run still read it strictly, a denial included."""
    run = RUN_OF["silver"]
    key = f"lakehouse/layer_runs/silver/{run}/{ecs_lineage.TIMES_FILE}"
    failed = SilverRun()
    failed.bucket.objects.pop(key, None)
    failed.bucket.deny_keys.add(key)
    events = [json.loads(line) for line in failed.replay("failed")]
    require([event["eventType"] for event in events] == ["START", "FAIL"], f"a failed attempt replays START and FAIL: {[e['eventType'] for e in events]}")
    require(events[0]["eventTime"] == ecs_lineage.utc_time(START), f"the START carries the launch record's time: {events[0]['eventTime']}")
    succeeded = SilverRun()
    succeeded.bucket.deny_keys.add(key)
    refuses(ecs_lineage.EvidenceDenied, succeeded.replay)


def silver_launch_lineage_follows_the_staged_code_of_the_run() -> None:
    """The step that Airflow runs after a succeeded silver job (the table events and the run facet) judges the run by its own staged code, as the replay does:
    a run of the revision before the stored copies were pinned, launched while this code is live, gives its events with its own pins."""
    from orchestration import airflow_steps
    from orchestration.interface import SubmissionRequest

    current = declared_today("silver")
    legacy = SilverRun({PINS_CODE: ""})
    pinned, pinned_today = ({item["name"].split(".")[-1] for item in declared["inputs"]} for declared in (legacy.declared, current))
    expected = (pinned_today - set(manifest_source.from_checkout(ROOT, REVISION).pin_policy)) | {"file_metadata"}
    require(pinned == expected, f"the earlier revision pins the file metadata and no other loader table: {sorted(pinned ^ expected)}")
    run, bucket = RUN_OF["silver"], legacy.bucket
    store = S3LaunchStore(bucket, BUCKET, PREFIX)
    evidence = ecs_lineage.S3Evidence(bucket, BUCKET)
    request = SubmissionRequest("silver_build", run, "real", 1, "silver_transform_dag", "job", f"manual__{run}")
    sources: list[Any] = []
    services: Any = SimpleNamespace(evidence=evidence, preflight=SimpleNamespace(store=store))
    with mock.patch.object(ecs_lineage, "launch_facts", lambda *_arguments: replace(facts("silver"), code_digest=legacy.digest)):
        # The run facet that the launch operator hands to the provider, built as the step builds it.
        silver_spec = replace(spec(), job="silver", run_id=run, attempt=1)
        facet = airflow_steps.lineage_factory(evidence, store)(request, silver_spec)(True)["run_facets"]["haiLaunch"]
        require(facet["snapshotState"] == "complete", f"the run facet of a run of the earlier revision is complete: {facet}")
        # The table events that the step sends after a succeeded job, built as the step builds them.
        with mock.patch.object(airflow_steps, "send_table_events", sources.append):
            airflow_steps.send_job_table_events(services, request, "silver", 1)
        require(len(sources) == 1 and len(sources[0].table_lines()) > 0, "the table events of a run of the earlier revision are built with the pins it wrote")
        # a declaration that the caller gives is ignored for a silver run: the run's own manifest decides, so today's declaration changes nothing
        today = ecs_lineage.LineageSource("silver", run, 1, invocation("silver"), current, evidence, store)
        require(today.table_lines() == sources[0].table_lines(), "a silver source judges the run by its manifest whatever declaration the caller gives")


def adopted_retry_keeps_its_lineage() -> None:
    """A retry that adopts an earlier successful attempt replays with the versions of that launch, under its own attempt's identity."""
    rig = Rig()
    evidence_bucket(rig)
    operator(rig, None).execute(context())
    retry = operator(rig, None)
    retry.job = spec(2)
    retry.execute({"ti": SimpleNamespace(dag_id="gold_transform_dag", task_id="job", run_id=f"manual__{RUN}", map_index=-1, try_number=2)})
    second = {**invocation("gold"), "attempt": 2}
    found = ecs_lineage.LineageSource(
        "gold", RUN, 2, second, DECLARED["gold"], ecs_lineage.S3Evidence(rig.bucket, BUCKET), S3LaunchStore(rig.bucket, BUCKET, PREFIX)
    )
    events = found.events()
    complete = events[1]
    require(complete["eventType"] == "COMPLETE", f"the adopted success is a COMPLETE event: {complete['eventType']}")
    table = events[3]
    require(table["eventType"] == "COMPLETE" and table["outputs"][0]["name"].endswith(".g1"), f"the table's event follows the task's: {table['eventType']}")
    require(all("version" in item.get("facets", {}) for item in [*table["inputs"], *table["outputs"]]), "the adopted retry keeps the versions")
    require(complete["run"]["facets"]["haiLaunch"]["attempt"] == 2, "the identity is the retry's own attempt")
    first = source(rig, spec(), DECLARED["gold"]).events()
    require(first[1]["run"]["runId"] != complete["run"]["runId"], "the retry is its own run")
    require((first[0]["eventTime"], first[1]["eventTime"]) == (events[0]["eventTime"], events[1]["eventTime"]), "the times are those of the adopted launch")
    arguments = ["--bucket", BUCKET, "--job", "gold", "--run-id", RUN, "--attempt", "2", "--template", "gold_build"]
    arguments += ["--dag-id", "gold_transform_dag", "--task-id", "job", "--dag-run-id", f"manual__{RUN}"]
    require(
        [json.loads(line) for line in ecs_lineage.replay(rig.bucket, arguments, declared=DECLARED["gold"])] == events,
        "the replay of the retry equals its events",
    )
    facets = found.facets()
    require(facets["run_facets"]["haiLaunch"]["snapshotState"] == "complete", f"the live facets of the retry keep the versions: {facets['run_facets']}")


def spec_copies_are_pinned() -> None:
    """The copied OpenLineage files are the published ones: their digests are pinned in the module."""
    found = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in sorted(SPEC_FOLDER.glob("*.json"))}
    require(found == ecs_lineage.SPEC_FILES, f"spec copies {found}")


def module_check_agrees() -> None:
    """The module's own event check accepts what the case's validator accepts and refuses an event with an unknown launch facet field."""
    event = built("gold")[1]
    ecs_lineage.check_event(event)
    bad = copy.deepcopy(event)
    bad["run"]["facets"]["haiLaunch"]["extra"] = 1
    refuses(ecs_lineage.LineageRefused, lambda: ecs_lineage.check_event(bad))
    bad = copy.deepcopy(event)
    bad["eventTime"] = 5
    refuses(ecs_lineage.LineageRefused, lambda: ecs_lineage.check_event(bad))


def imports_stay_in_the_image() -> None:
    """The module runs in the Airflow image: it imports nothing from ``scripts`` and nothing from Airflow."""
    tree = ast.parse((ROOT / "orchestration/ecs_lineage.py").read_text())
    names = [node.module or "" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)]
    names += [alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names]
    require(not [name for name in names if name.split(".")[0] in ("scripts", "airflow")], f"imports {names}")


def lineage_is_built_inside_the_guard() -> None:
    """A lineage source that cannot be built (a job without a declaration) never stops the launch: the step's factory only builds it when the provider
    asks, inside the operator's guard, so the task runs and the provider gets no lineage."""
    from dataclasses import replace

    from orchestration import airflow_steps
    from orchestration.interface import SubmissionRequest

    rig = Rig()
    evidence_bucket(rig)
    factory = airflow_steps.lineage_factory(ecs_lineage.S3Evidence(rig.bucket, BUCKET), S3LaunchStore(rig.bucket, BUCKET, PREFIX))
    request = SubmissionRequest("gold_build", RUN, "real", 1, "gold_transform_dag", "job", f"manual__{RUN}")
    deferred = factory(request, replace(spec(), job="job_without_a_declaration"))
    built_operator = operator(rig, deferred)
    built_operator.execute(context())
    require(built_operator.get_openlineage_facets_on_complete(None) is None, "an undeclared job gives no lineage and raises nothing")
    require(built_operator.get_openlineage_facets_on_failure(None) is None, "nor on failure")


def model_set_families_carry_the_features_layer() -> None:
    """A model set's host family (``features_m1`` to ``features_m6``) keeps its own launch records and has the lineage of the features layer: a source that
    sends the layer's table events, the domain matrices of the feature schema as its inputs and the one table of its set as its output. No other family is
    mapped."""
    schema = json.loads((ROOT / ecs_lineage.FEATURE_SCHEMA_FILE).read_text())
    domain = sorted(name for name, table in schema["tables"].items() if table["role"] == "predictor")
    host = json.loads((ROOT / ecs_lineage.HOST_FILE).read_text())["jobs"]
    sets = sorted(family for family, entry in host.items() if entry.get("like") == "features")
    require(sets == [f"features_m{number}" for number in range(1, 7)], f"the host table names the model sets {sets}")
    for family in sets:
        require(ecs_lineage.lineage_layer(family) == "features", f"{family} is not mapped to the features layer")
        table = schema["model_sets"][family.removeprefix("features_")]["table"]
        expected = {"inputs": [glue("features", name) for name in domain], "outputs": [glue("features", table)]}
        require(ecs_lineage.declared_lineage(family) == expected, f"{family} declares {ecs_lineage.declared_lineage(family)}, not its set's tables")
        require(ecs_lineage.declared_lineage("features") != expected, "the base features run declares the contract tables, not a set's")
        rig = Rig()
        found = ecs_lineage.LineageSource(
            family,
            RUN_OF["features"],
            1,
            invocation("features"),
            DECLARED["features"],
            ecs_lineage.S3Evidence(rig.bucket, BUCKET),
            S3LaunchStore(rig.bucket, BUCKET, PREFIX),
        )
        require(found.job == family and found.layer == "features" and found.layer in ecs_lineage.TABLE_EVENT_JOBS, f"{family} is not a table event source")
    for other in ("bronze", "silver", "gold", "features", "train", "metadata"):
        require(ecs_lineage.lineage_layer(other) == other, f"{other} must be its own layer")


MODEL_RUN = "features_elastic_net_feed0002"
BASE_COMMITTED_AT = "2026-11-04T10:20:00+00:00"


def base_row_digest_of(run: str, committed_at: str, snapshot_set: dict[str, int]) -> str:
    """The digest of a base ledger row in the writer's canonical form (scripts/features/feature_sets.py ``base_row_digest``), written out here."""
    document = {"run_id": run, "committed_at": committed_at, "snapshot_set": snapshot_set, "base_run": None}
    return hashlib.sha256(json.dumps(document, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def model_set_evidence(**change: Any) -> tuple[Any, dict[str, Any], ecs_lineage.LaunchFacts]:
    """Evidence of a model set's run over a base features run: the base run's record and its own Feast apply record (the publication it committed, with its
    commit time), the model run's pin with the digest of the base row, its one scoped table and its facts. ``change`` replaces one part of the evidence:
    ``model`` (the set, m1 by default), ``pin_digest``, ``pin_time`` (the commit time the pin's digest was made from), ``apply_time``, ``apply_run``, ``drift``
    (a snapshot of the base record that changes after the pin) or ``apply=False`` (no apply record)."""
    model = str(change.get("model", "m1"))
    bucket = template_bucket()
    base, layer = RUN_OF["features"], "lakehouse/layer_runs/features"
    declared = ecs_lineage.declared_lineage(f"features_{model}")
    domain = tables_of(declared["inputs"])
    base_set = {**tables_of(ecs_lineage.declared_lineage("features")["outputs"]), **domain}
    drifted = {**base_set, "feature_bridge_geography_measures": 999} if change.get("drift") else base_set
    put(bucket, f"{layer}/{base}/features_snapshot.json", {"schema": 1, "run_id": base, "mode": "real", "namespace": "features", "snapshot_set": drifted})
    if change.get("apply", True):
        publication = {
            "run_id": change.get("apply_run", base),
            "committed_at": change.get("apply_time", BASE_COMMITTED_AT),
            "tables": len(base_set),
            "snapshot_set_sha256": hashlib.sha256(json.dumps(dict(sorted(drifted.items())), separators=(",", ":")).encode()).hexdigest(),
        }
        put(bucket, f"{layer}/{base}/feast_apply.json", {"schema": 1, "step": "apply", "run_id": base, "mode": "real", "publication": publication})
    digest = change.get("pin_digest") or base_row_digest_of(base, change.get("pin_time", BASE_COMMITTED_AT), base_set)
    pin = {"schema": 1, "run_id": MODEL_RUN, "mode": "real", "namespace": "features", "source_run_id": base, "snapshot_set": domain, "base_row_sha256": digest}
    put(bucket, f"{layer}/{MODEL_RUN}/base_pins.json", pin)
    scoped = tables_of(declared["outputs"])
    record = {"schema": 1, "run_id": MODEL_RUN, "mode": "real", "namespace": "features", "snapshot_set": scoped, "feature_set": model, "base_run": base}
    put(bucket, f"{layer}/{MODEL_RUN}/features_snapshot.json", record)
    facts_of = ecs_lineage.LaunchFacts(MODEL_RUN, "features", 1, START, END, "succeeded", base, model)
    return bucket, declared, facts_of


def model_set_digest_is_bound_to_its_base_row() -> None:
    """The base-row digest of a model set's pin is compared with the digest of the row that the base run's own evidence gives (its snapshot set, its
    publication's run and commit time): a wrong digest, a digest of another commit time, a changed commit time, a drifted base record, a missing or foreign
    apply record each make the lineage refused, never complete."""
    bucket, declared, found = model_set_evidence()
    lineage = ecs_lineage.job_lineage("features", invocation("features"), declared, ecs_lineage.S3Evidence(bucket, BUCKET), found)
    require(lineage.launch["snapshotState"] == "complete", f"the evidence of a model set with its true digest is {lineage.launch}")
    mutations: dict[str, tuple[dict[str, str | bool], str]] = {
        "a wrong digest": ({"pin_digest": "0" * 64}, "base_row_sha256"),
        "a digest of another commit time": ({"pin_time": "2026-11-04T10:21:00+00:00"}, "base_row_sha256"),
        "a changed commit time": ({"apply_time": "2026-11-04T10:21:00+00:00"}, "base_row_sha256"),
        "a drifted base record": ({"drift": True}, "base_row_sha256"),
        "no apply record": ({"apply": False}, "feast_apply.json"),
        "an apply record of another run": ({"apply_run": MODEL_RUN}, "feast_apply.json"),
    }
    for name, (change, word) in mutations.items():
        bucket, declared, found = model_set_evidence(**change)
        read = partial(ecs_lineage.job_lineage, "features", invocation("features"), declared, ecs_lineage.S3Evidence(bucket, BUCKET), found)
        error = refuses(ecs_lineage.LineageRefused, read)
        require(word in str(error), f"{name} is refused with {error}")


Z_TIME = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{3})?Z")
PROJECT_TRANSPORT = "hai_lineage.http_transport.UtcHttpTransport"  # OPENLINEAGE__TRANSPORT__TYPE in infra/services/airflow.tf


def event_times_leave_in_the_z_form() -> None:
    """The launch records stamp their times with ``orchestration.ecs_launch.iso`` (``+00:00``), which OpenMetadata 2.0.7 refuses with 400. Every event that
    leaves ``ecs_lineage`` (the events, the per-table events, the replay and its send) carries eventTime in the UTC Z form, for the same instant."""
    rig = Rig()
    evidence_bucket(rig)
    operator(rig, None).execute(context())
    found = source(rig, spec(), DECLARED["gold"])
    record = ecs_lineage.launch_facts(found.store, RUN, "gold", 1)
    require(
        record.started_at.endswith("+00:00") and record.ended_at.endswith("+00:00"),
        f"the launch records give {record.started_at}: the case needs the iso() form",
    )
    for label, events in (("the events", found.events()), ("the constant times of the cases", built("gold"))):
        times = [event["eventTime"] for event in events]
        require(all(Z_TIME.fullmatch(time_) for time_ in times), f"{label} carry eventTime {times}")
    require([event["eventTime"] for event in built("gold")] == ["2026-11-04T10:00:00Z", "2026-11-04T10:30:00Z"], "the instant is the launch's, in UTC")
    arguments = ["--bucket", BUCKET, "--job", "gold", "--run-id", RUN, "--attempt", "1", "--template", "gold_build"]
    arguments += ["--dag-id", "gold_transform_dag", "--task-id", "job", "--dag-run-id", f"manual__{RUN}"]
    with receiving(catalogue=set()) as receiver:
        lines = ecs_lineage.replay(rig.bucket, arguments, declared=DECLARED["gold"], send=(receiver.url, CREDENTIAL))
        sent = found.send_table_events(
            {"OPENLINEAGE__TRANSPORT__TYPE": "http", "OPENLINEAGE__TRANSPORT__URL": receiver.url, ecs_lineage.TRANSPORT_KEY: CREDENTIAL}
        )
    require(len(lines) == 4 and sent == 2, f"{len(lines)} replayed events and {sent} per-table events were sent")
    require(all(Z_TIME.fullmatch(json.loads(line)["eventTime"]) for line in lines), "the replayed lines carry the Z form")
    require(all(status == 200 for status, _ in receiver.replies) and len(receiver.replies) == 6, f"the receiver answered {receiver.replies}")


BASE_MILLIS = calendar.timegm((2026, 11, 4, 10, 0, 0)) * 1000  # 2026-11-04T10:00:00Z, worked out here and not by the code under test
# (launch time, milliseconds after BASE_MILLIS that OpenMetadata has to store): zero, one, three, six and nine fraction digits, with Z, with an offset and
# with none, a fraction that is cut and not rounded, a leading zero, a sub-millisecond fraction, an offset that changes the date and a time with no zone.
FRACTION_TIMES = [
    ("2026-11-04T10:00:00+00:00", 0),
    ("2026-11-04T10:00:00Z", 0),
    ("2026-11-04T10:00:00", 0),
    ("2026-11-04T12:00:00+02:00", 0),
    ("2026-11-04T10:00:00.1+00:00", 100),
    ("2026-11-04T10:00:00.1Z", 100),
    ("2026-11-04T10:00:00.123+00:00", 123),
    ("2026-11-04T10:00:00.123Z", 123),
    ("2026-11-04T10:00:00.123456+00:00", 123),
    ("2026-11-04T10:00:00.123456Z", 123),
    ("2026-11-04T10:00:00.123456789+00:00", 123),
    ("2026-11-04T10:00:00.123456789Z", 123),
    ("2026-11-04T10:00:00.999999+00:00", 999),
    ("2026-11-04T10:00:00.012345+00:00", 12),
    ("2026-11-04T10:00:00.000456Z", 0),
    ("2026-11-04T12:00:00.987654+02:00", 987),
    ("2026-11-03T23:59:59.5-10:00", 500 - 1000),
    ("2026-11-04T10:00:00.5", 500),
]


def event_times_are_stored_as_the_launch_instant() -> None:
    """OpenMetadata 2.0.7 reads the digits after the point of an eventTime as whole milliseconds (``stored_millis``), so the six digits of a launch time
    such as ``.123456`` were stored as 123456 ms, two minutes late. Every launch time form (0, 1, 3, 6 and 9 fraction digits, with ``Z``, with an offset and
    with none) leaves ``ecs_lineage`` as exactly three digits, cut and not rounded, or none, and the stand-in stores the instant of the launch."""
    base = facts("gold")
    bucket = evidence_bucket()
    lineage = ecs_lineage.job_lineage("gold", invocation("gold"), DECLARED["gold"], ecs_lineage.S3Evidence(bucket, BUCKET), base)
    with receiving(catalogue=set()) as receiver:
        for form, after in FRACTION_TIMES:
            sent = ecs_lineage.events(lineage, invocation("gold"), replace(base, started_at=form, ended_at=form))
            times = [event["eventTime"] for event in sent]
            require(all(Z_TIME.fullmatch(time_) for time_ in times), f"{form}: the events carry {times}, not three fraction digits or none, and a Z")
            for event in sent:
                ecs_lineage.send_within([ecs_lineage.canonical(event)], receiver.url, CREDENTIAL, 10)
            stored = [stored_millis(json.loads(item["body"])["eventTime"]) for item in receiver.requests[-2:]]
            require(stored == [(BASE_MILLIS + after,) * 2] * 2, f"{form}: OpenMetadata stores {stored}, the launch is {BASE_MILLIS + after}")
    require(
        all(status == 200 for status, _ in receiver.replies) and len(receiver.replies) == 2 * len(FRACTION_TIMES), f"the receiver answered {receiver.replies}"
    )


def stand_in_stores_time_as_openmetadata_does() -> None:
    """The stand-in accepts only the production form of an eventTime (year 2000 to 2099, valid fields, three fraction digits or none, ``Z``), where
    OpenMetadata 2.0.7 stores the instant the text says, and refuses every other form, so that a time of six digits (the defect of Nov 17 2026), of one
    digit, with an offset, with rolled-over fields or before the 1582 cutover fails a case."""
    plain = {"eventType": "START", "inputs": [], "outputs": []}
    for text, stored in (
        ("2026-11-04T10:00:00Z", BASE_MILLIS),
        ("2026-11-04T10:00:00.000Z", BASE_MILLIS),
        ("2026-11-04T10:00:00.123Z", BASE_MILLIS + 123),
        ("2026-11-04T10:00:00.012Z", BASE_MILLIS + 12),
    ):
        require(
            resolve({**plain, "eventTime": text}, set())[0] == 200 and stored_millis(text) == (stored, stored), f"{text} is stored as {stored_millis(text)}"
        )
    for text in (
        "2026-11-04T10:00:00+00:00",
        "2026-11-04T10:00:00.123+00:00",
        "2026-11-04T10:00:00",
        "2026-11-04",
        "not a time",
        "",
        "2026-11-04T10:00:00.2147483648Z",
        "2026-13-04T10:00:00Z",
        "2026-11-31T10:00:00Z",
        "2026-11-04T24:00:00Z",
        "2026-11-04T10:00:00.123456Z",
        "2026-11-04T10:00:00.1Z",
        "2026-11-04T10:00:00.12Z",
        "2026-11-04T10:00:00.1234Z",
        "2026-11-04T10:00:00.123456789Z",
        "1500-01-01T00:00:00.000Z",
        "1582-10-04T00:00:00.000Z",
        "1999-12-31T23:59:59.999Z",
        "2150-01-01T00:00:00.000Z",
        "2026-11-04T10:00:00.\U0001d7d9\U0001d7da\U0001d7dbZ",
        "20\U0001d7da\U0001d7de-11-04T10:00:00Z",
    ):
        require(resolve({**plain, "eventTime": text}, set()) == (400, json.loads(OPENMETADATA_REFUSAL)), f"{text!r} is not refused as OpenMetadata refuses it")
    require(resolve(plain, set())[0] == 400, "an event with no time is refused")


def fractional_launch_times_replay_in_three_digits() -> None:
    """A launch whose records carry microseconds (``iso()`` writes them when the clock does) replays the same bytes every time, with each time cut to
    three digits (the first three of the record's own, not rounded), and the stand-in stores the launch's instant."""
    rig = Rig()
    evidence_bucket(rig)
    rig.time.now += 0.123456
    operator(rig, None).execute(context())
    record = ecs_lineage.launch_facts(source(rig, spec(), DECLARED["gold"]).store, RUN, "gold", 1)
    require(re.search(r"\.\d{6}\+00:00$", record.started_at) is not None, f"the launch record gives {record.started_at}: the case needs microseconds")
    arguments = ["--bucket", BUCKET, "--job", "gold", "--run-id", RUN, "--attempt", "1", "--template", "gold_build"]
    arguments += ["--dag-id", "gold_transform_dag", "--task-id", "job", "--dag-run-id", f"manual__{RUN}"]
    with receiving(catalogue=set()) as receiver:
        first = ecs_lineage.replay(rig.bucket, arguments, declared=DECLARED["gold"], send=(receiver.url, CREDENTIAL))
        second = ecs_lineage.replay(rig.bucket, arguments, declared=DECLARED["gold"])
    require(first == second and len(first) == 4, "two replays give the same bytes")
    wanted = [re.sub(r"(\.\d{3})\d*\+00:00$", r"\1Z", text) for text in (record.started_at, record.ended_at)]
    times = [json.loads(line)["eventTime"] for line in first]
    require(sorted(set(times)) == sorted(set(wanted)), f"the replay carries {times}, the launch records give {wanted}")
    require(all(status == 200 for status, _ in receiver.replies) and len(receiver.replies) == 4, f"the receiver answered {receiver.replies}")


def utc_time_is_the_transports_helper() -> None:
    """``ecs_lineage.utc_time`` (standard library only: the module runs where the OpenLineage client may be missing) gives what the project transport's own
    ``utc_time`` (services/lineage/http_transport.py, imported here over a stand-in of the client it imports) gives for every string form, which is the
    UTC time with exactly three fraction digits (cut, not rounded) or none. A second pass changes nothing, and a ``datetime`` goes the same way."""
    stubs: dict[str, Any] = {name: ModuleType(name) for name in ("openlineage", "openlineage.client", "openlineage.client.transport")}
    stubs["openlineage.client.transport.http"] = SimpleNamespace(HttpTransport=type("HttpTransport", (), {}))
    with mock.patch.dict(sys.modules, stubs):
        module = importlib.import_module("services.lineage.http_transport")  # a literal name: the launcher input scan follows it
    forms = {
        "2026-11-04T10:00:00+00:00": "2026-11-04T10:00:00Z",
        "2026-11-04T10:00:00.123456+00:00": "2026-11-04T10:00:00.123Z",
        "2026-11-04T10:00:00.1+00:00": "2026-11-04T10:00:00.100Z",
        "2026-11-04T10:00:00,5+00:00": "2026-11-04T10:00:00.500Z",
        "2026-11-04T10:00:00.1234567+00:00": "2026-11-04T10:00:00.123Z",
        "2026-11-04T10:00:00.999999+00:00": "2026-11-04T10:00:00.999Z",
        "2026-11-04T10:00:00.000456+00:00": "2026-11-04T10:00:00Z",
        "2026-11-04T12:00:00+02:00": "2026-11-04T10:00:00Z",
        "2026-11-04T12:00:00.987654+02:00": "2026-11-04T10:00:00.987Z",
        "2026-11-04T10:00:00": "2026-11-04T10:00:00Z",
        "2026-11-04T10:00:00.25": "2026-11-04T10:00:00.250Z",
        "2026-11-04T10:00:00Z": "2026-11-04T10:00:00Z",
        "2026-11-04T10:00:00.5Z": "2026-11-04T10:00:00.500Z",
        "2026-11-04T10:00:00.123Z": "2026-11-04T10:00:00.123Z",
        "2026-11-04T10:00:00.123456Z": "2026-11-04T10:00:00.123Z",
        "2026-11-04T10:00:00.123456789Z": "2026-11-04T10:00:00.123Z",
        "2026-11-04": "2026-11-04",
        "not a time": "not a time",
        "": "",
    }
    for form, wanted in forms.items():
        got = (ecs_lineage.utc_time(form), module.utc_time(form))
        require(got == (wanted, wanted), f"{form!r}: {got}, wanted {wanted!r} from both")
        require(ecs_lineage.utc_time(wanted) == wanted and module.utc_time(wanted) == wanted, f"{wanted!r} changes in a second pass")
    for moment, wanted in (
        (datetime(2026, 11, 4, 10, 0, 0, 123456, tzinfo=UTC), "2026-11-04T10:00:00.123Z"),
        (datetime(2026, 11, 4, 10, 0, 0, 999999), "2026-11-04T10:00:00.999Z"),
        (datetime(2026, 11, 4, 10, 0, 0, tzinfo=UTC), "2026-11-04T10:00:00Z"),
    ):
        require(module.utc_time(moment) == wanted, f"{moment!r} became {module.utc_time(moment)!r}, wanted {wanted!r}")
    require(ecs_lineage.utc_time("2026-11-04T12:00:00+02:00") == "2026-11-04T10:00:00Z", "another offset is converted to UTC")


def table_events_are_sent_for_the_project_transport_type() -> None:
    """``infra/services/airflow.tf`` sets OPENLINEAGE__TRANSPORT__TYPE to the project transport (``hai_lineage.http_transport.UtcHttpTransport``), not to
    ``http``, so the per-table events leave for the receiver of the project's HTTP settings under that type too; any other type, a missing address or a
    missing key sends nothing."""
    require(f'= "{PROJECT_TRANSPORT}"' in (ROOT / "infra/services/airflow.tf").read_text(), "the services stack no longer names the project transport")
    rig = Rig()
    evidence_bucket(rig)
    operator(rig, None).execute(context())
    found = source(rig, spec(), DECLARED["gold"])
    with receiving() as receiver:
        base = {"OPENLINEAGE__TRANSPORT__URL": receiver.url, ecs_lineage.TRANSPORT_KEY: CREDENTIAL}
        for kind, wanted in ((PROJECT_TRANSPORT, 2), ("http", 2), ("hai_lineage.provider_transport.SafeTransport", 0), ("console", 0), ("", 0)):
            sent = found.send_table_events({**base, "OPENLINEAGE__TRANSPORT__TYPE": kind})
            require(sent == wanted, f"type {kind!r} sent {sent} events, not {wanted}")
        require(
            found.send_table_events({"OPENLINEAGE__TRANSPORT__TYPE": PROJECT_TRANSPORT, ecs_lineage.TRANSPORT_KEY: CREDENTIAL}) == 0, "no address, nothing sent"
        )
        require(
            found.send_table_events({"OPENLINEAGE__TRANSPORT__TYPE": PROJECT_TRANSPORT, "OPENLINEAGE__TRANSPORT__URL": receiver.url}) == 0,
            "no key, nothing sent",
        )
    require(len(receiver.requests) == 4, f"{len(receiver.requests)} requests reached the receiver")


def dictionary_key(layer: str) -> str:
    return f"lakehouse/layer_runs/{layer}/{RUN_OF[layer]}/publish/dictionary.json"


def put_dictionaries(bucket: Any, layer: str, rebuilt: dict[str, tuple[str, str, bool]], glossary: str | None = "99", **change: Any) -> None:
    """The record the publish writes beside its commit record (``gold_publish.dictionaries_after_commit``): each dictionary it rebuilt with the snapshot it
    describes, its own snapshot and whether it uses the glossary table."""
    tables = {name: {"describes": described, "snapshot": own, "glossary": uses} for name, (described, own, uses) in rebuilt.items()}
    record = {
        "schema": 1,
        "run_id": RUN_OF[layer],
        "status": "ok",
        "namespace": f"{layer}_dictionary",
        "tables": {name: "2 rows" for name in rebuilt},
        "seconds": 1.5,
        "lineage": {"glossary_snapshot": glossary, "tables": tables},
    }
    put(bucket, dictionary_key(layer), {**record, **change})


REBUILT = {"silver": {"s1": ("21", "81", True), "s2": ("22", "82", False)}, "gold": {"g1": ("31", "91", True)}}


def layer_events_over(layer: str, bucket: Any) -> tuple[list[dict[str, Any]], str]:
    """The per-table events of a layer run over ``bucket``, and what building them wrote to standard error."""
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        found = ecs_lineage.layer_table_events(ecs_lineage.S3Evidence(bucket, BUCKET), DECLARED[layer], invocation(layer), facts(layer))
    return found, err.getvalue()


def a_rebuilt_dictionary_draws_its_edges() -> None:
    """Each dictionary that a silver or gold publish rebuilt is one more table event of the run, after the layer's own table events and in the same form: the
    table it describes in, with the glossary table where the dictionary uses it, and the dictionary out, each at its recorded snapshot. The stand-in of the
    lineage route resolves every name and draws exactly those edges."""
    check = validator()
    for layer, rebuilt in REBUILT.items():
        plain, _ = layer_events_over(layer, evidence_bucket())
        bucket = evidence_bucket()
        put_dictionaries(bucket, layer, rebuilt)
        found, said = layer_events_over(layer, bucket)
        require(said == "", f"{layer}: standard error {said!r}")
        require(found[: len(plain)] == plain, f"{layer}: the layer's own table events changed")
        added = found[len(plain) :]
        require([event["eventType"] for event in added] == ["START", "COMPLETE"] * len(rebuilt), f"{layer}: {len(added)} dictionary events")
        for event in added:
            require(not check(event), f"{layer} {event['eventType']}: {check(event)[:3]}")
        space = f"{layer}_dictionary"
        wanted: set[tuple[str, str]] = set()
        versions: dict[str, str] = {}
        for name, (described, own, uses) in rebuilt.items():
            output = glue(space, name)["name"]
            wanted.add((glue(layer, name)["name"], output))
            versions |= {glue(layer, name)["name"]: described, output: own}
            if uses:
                wanted.add((glue(space, "glossary")["name"], output))
                versions[glue(space, "glossary")["name"]] = "99"
        require(table_pairs(added) == wanted, f"{layer}: pairs {sorted(table_pairs(added) ^ wanted)}")
        completes = [event for event in added if event["eventType"] == "COMPLETE"]
        for event in completes:
            require(len(event["outputs"]) == 1, f"{layer}: one dictionary per event: {event['outputs']}")
            for item in [*event["inputs"], *event["outputs"]]:
                require(item["facets"]["version"]["datasetVersion"] == versions[item["name"]], f"{layer}: version of {item['name']}")
            require(event["run"]["facets"]["haiLaunch"]["snapshotState"] == "complete", f"{layer}: {event['run']['facets']['haiLaunch']}")
            require(event["run"]["facets"]["parent"] == plain[0]["run"]["facets"]["parent"], f"{layer}: a dictionary event is not a child of the job's run")
        jobs = [event["job"]["name"] for event in found if event["eventType"] == "COMPLETE"]
        require(len(jobs) == len(set(jobs)), f"{layer}: two events share a job name: {jobs}")
        catalogue = {(item["name"].split(".")[-2], item["name"].split(".")[-1]) for side in DECLARED[layer].values() for item in side}
        catalogue |= {(MIRROR_SCHEMA[space], name) for name in [*rebuilt, "glossary"]}
        with receiving(catalogue=catalogue) as receiver:
            for event in added:
                require(ecs_lineage.post_event(receiver.url, ecs_lineage.canonical(event).encode(), CREDENTIAL) == 200, f"{layer}: an event was refused")
        replies = [reply for _, reply in receiver.replies]
        require(all(reply["unresolvedDatasets"] == [] for reply in replies), f"{layer}: unresolved {replies}")
        require(sum(reply["lineageEdgesCreated"] for reply in replies) == len(wanted), f"{layer}: the edges differ from the recorded dictionaries")


def a_failed_dictionary_rebuild_draws_no_edge() -> None:
    """A dictionary whose rebuild failed has no entry in the record and gets no event, the others keep theirs. A rebuild that failed whole, a run with no
    record and a record the role is denied (what an absent key answers in production) add nothing, and the layer's own table events are the same in each."""
    plain, _ = layer_events_over("silver", evidence_bucket())
    bucket = evidence_bucket()
    put_dictionaries(bucket, "silver", {"s1": REBUILT["silver"]["s1"]}, status="failed", tables={"s1": "2 rows", "s2": "failed: DeadlineExceeded"})
    found, _ = layer_events_over("silver", bucket)
    outputs = {item["name"] for event in found[len(plain) :] for item in event["outputs"]}
    require(found[: len(plain)] == plain and outputs == {glue("silver_dictionary", "s1")["name"]}, f"a partial rebuild: {sorted(outputs)}")
    whole = evidence_bucket()
    put(whole, dictionary_key("silver"), {"schema": 1, "run_id": RUN_OF["silver"], "status": "failed", "reason": "FileNotFoundError", "tables": {}})
    require(layer_events_over("silver", whole)[0] == plain, "a rebuild that failed whole drew an edge or changed the table events")
    none = evidence_bucket()
    put_dictionaries(none, "silver", {}, glossary=None, status="failed", tables={"s1": "failed: OSError", "s2": "failed: OSError"})
    require(layer_events_over("silver", none)[0] == plain, "a rebuild in which every dictionary failed drew an edge")
    require(layer_events_over("silver", evidence_bucket())[0] == plain, "a run with no dictionary record drew an edge")
    denied = evidence_bucket()
    put_dictionaries(denied, "silver", REBUILT["silver"])
    denied.deny_keys.add(dictionary_key("silver"))
    found, said = layer_events_over("silver", denied)
    require(found == plain, "a denied dictionary record drew an edge or stopped the table events")
    require(dictionary_key("silver") in said and "AccessDenied" in said, f"the denial is not said: {said!r}")
    features, _ = layer_events_over("features", evidence_bucket())
    bucket = evidence_bucket()
    put_dictionaries(bucket, "features", {"f1": ("41", "95", True)})
    require(layer_events_over("features", bucket)[0] == features, "the features layer has no dictionaries")
    failed = evidence_bucket()
    put_dictionaries(failed, "gold", REBUILT["gold"])
    events_of_failure = ecs_lineage.layer_table_events(ecs_lineage.S3Evidence(failed, BUCKET), DECLARED["gold"], invocation("gold"), facts("gold", "failed"))
    require(events_of_failure == [], "a job that did not succeed claims no dictionary")


def a_refused_dictionary_record_draws_no_edge() -> None:
    """A dictionary record that breaks a rule draws nothing and is named with its key on standard error. It never costs the layer its own table events: the
    dictionaries are extra to the publish."""
    plain, _ = layer_events_over("silver", evidence_bucket())
    rebuilt = REBUILT["silver"]
    entry = {"describes": "21", "snapshot": "81", "glossary": True}

    def lineage(glossary: Any = "99", **tables: Any) -> dict[str, Any]:
        return {"glossary_snapshot": glossary, "tables": tables}

    cases: list[tuple[str, dict[str, Any], str]] = [
        ("another run", {"run_id": RUN_OF["gold"]}, "another run"),
        ("another layer's namespace", {"namespace": "gold_dictionary"}, "namespace"),
        ("a table the job does not publish", {"lineage": lineage(s9=entry)}, "not a published table"),
        ("a snapshot that is no number", {"lineage": lineage(s1={**entry, "snapshot": "latest"})}, "snapshot"),
        ("a described snapshot that is no number", {"lineage": lineage(s1={**entry, "describes": 21})}, "snapshot"),
        ("an entry with another key", {"lineage": lineage(s1={**entry, "rows": 2})}, "keys"),
        ("a glossary use that is no boolean", {"lineage": lineage(s1={**entry, "glossary": "yes"})}, "glossary"),
        ("a glossary use without the glossary table's snapshot", {"lineage": lineage(None, s1=entry)}, "glossary"),
        ("a lineage with another key", {"lineage": {**lineage(s1=entry), "extra": 1}}, "keys"),
    ]
    for label, change, phrase in cases:
        bucket = evidence_bucket()
        put_dictionaries(bucket, "silver", rebuilt, **change)
        found, said = layer_events_over("silver", bucket)
        require(found == plain, f"{label}: an edge was drawn or a table event was lost")
        require(dictionary_key("silver") in said and phrase in said, f"{label}: the refusal must name the record and '{phrase}': {said!r}")
    bucket = evidence_bucket()
    put(bucket, dictionary_key("silver"), b"[nope")
    found, said = layer_events_over("silver", bucket)
    require(found == plain and "not JSON" in said, f"a record that is not JSON: {said!r}")


def catalogue_of_the_mirror() -> set[tuple[str, str]]:
    """The ``(schema, table)`` of every table that a lineage dataset can name, from the code that writes them (the bronze table map, the pin, the silver,
    gold and features publish plans and each model set's plan), not from the files ``declared_lineage`` reads. The silver and gold dictionaries of those
    tables and their two glossary tables are catalogued too, and are the datasets of the dictionaries' lineage events."""
    from scripts.features import features_publish

    schema = json.loads((ROOT / ecs_lineage.FEATURE_SCHEMA_FILE).read_text())
    derived = code_derived_lineage()
    found = {tuple(item["name"].split(".")[-2:]) for lineage in derived.values() for side in lineage.values() for item in side}
    for layer in ("silver", "gold"):
        names = [item["name"].split(".")[-1] for item in derived[layer]["outputs"]]
        found |= {(MIRROR_SCHEMA[f"{layer}_dictionary"], name) for name in [*names, "glossary"]}
    for model in schema["model_sets"]:
        found |= {(MIRROR_SCHEMA["features"], table) for table in features_publish.publish_plan("real", feature_set=model).tables}
    return {(str(schema_name), str(table)) for schema_name, table in found}


LAYER_DAGS = ["features_base_dag", *(f"features_m{number}_dag" for number in range(1, 7)), "gold_transform_dag", "silver_transform_dag"]


def layer_dag_names_resolve_in_the_catalogue() -> None:
    """Each DAG whose job sends per-table events (the silver, gold and features DAGs and the six model set DAGs) emits datasets that a stand-in of the
    OpenMetadata lineage route resolves to catalogued tables: every name is in the Glue database of its layer (inputs one layer below or in the layer itself, a
    model set's inputs and output in features), none is unresolved, every COMPLETE event draws an edge
    and the edges the stand-in counts are the table pairs of the events."""
    dags = json.loads((ROOT / ecs_lineage.HOST_FILE).read_text())["dags"]
    mapped = sorted(dag for dag, family in dags.items() if ecs_lineage.lineage_layer(family) in ecs_lineage.TABLE_EVENT_JOBS)
    require(mapped == sorted(LAYER_DAGS), f"the DAGs whose jobs send table events are {mapped}, not {sorted(LAYER_DAGS)}")
    wanted = catalogue_of_the_mirror()
    below = {"silver": "bronze", "gold": "silver", "features": "gold"}
    for dag in sorted(LAYER_DAGS):
        family = dags[dag]
        layer, model = ecs_lineage.lineage_layer(family), ecs_lineage.model_set_of(family)
        if model:
            bucket, declared, found = model_set_evidence(model=model)
            domain = [item["name"].split(".")[-1] for item in declared["inputs"]]
            reads = {item["name"].split(".")[-1]: [{"layer": "features", "table": table} for table in domain] for item in declared["outputs"]}
            put(bucket, f"metadata/dbt/features/{MODEL_RUN}/table_inputs.json", {"schema": 1, "layer": "features", "run_id": MODEL_RUN, "tables": reads})
        else:
            bucket, declared, found = template_bucket(), declared_today(family), facts(family)
        events = ecs_lineage.layer_table_events(ecs_lineage.S3Evidence(bucket, BUCKET), declared, {**invocation(layer), "dag_id": dag}, found)
        completes = [event for event in events if event["eventType"] == "COMPLETE"]
        require(len(completes) == len(declared["outputs"]), f"{dag}: {len(completes)} table events for {len(declared['outputs'])} published tables")
        names = {item["name"] for event in events for side in ("inputs", "outputs") for item in event[side]}
        inputs_in = tuple(
            f"hai_lakehouse.{schema}." for schema in {"features" if model else below[layer], layer}
        )  # a gold or features table may read its own layer
        require(
            all(item["name"].startswith(f"hai_lakehouse.{layer}.") for event in completes for item in event["outputs"]),
            f"{dag}: an output is not in {layer}",
        )
        require(all(item["name"].startswith(inputs_in) for event in completes for item in event["inputs"]), f"{dag}: an input is not in {inputs_in}")
        require(names <= {item["name"] for side in declared.values() for item in side}, f"{dag}: emitted a table it did not declare")
        if model:
            require({item["name"] for event in completes for item in event["outputs"]} == {declared["outputs"][0]["name"]}, f"{dag}: not the one set table")
        with receiving(catalogue=wanted) as receiver:
            for event in events:
                require(ecs_lineage.post_event(receiver.url, ecs_lineage.canonical(event).encode(), CREDENTIAL) == 200, f"{dag}: an event was refused")
        replies = [found for _, found in receiver.replies]
        require(
            all(reply["unresolvedDatasets"] == [] for reply in replies),
            f"{dag}: unresolved {[r['unresolvedDatasets'] for r in replies if r['unresolvedDatasets']][:2]}",
        )
        require(
            all(reply["lineageEdgesCreated"] > 0 for event, reply in zip(events, replies, strict=True) if event["eventType"] == "COMPLETE"),
            f"{dag}: a COMPLETE draws no edge",
        )
        require(sum(reply["lineageEdgesCreated"] for reply in replies) == len(table_pairs(events)), f"{dag}: edges differ from the table pairs")
    outside = ecs_lineage.dataset("gold", "fact_hai_measure")
    require(
        resolve({"eventType": "COMPLETE", "eventTime": "2026-11-04T10:00:00Z", "inputs": [], "outputs": [outside]}, set())[1]["unresolvedDatasets"]
        == [outside["name"]],
        "the stand-in resolves nothing outside its catalogue",
    )


CASES: dict[str, Callable[[], None]] = {
    "model_set_digest_is_bound_to_its_base_row": model_set_digest_is_bound_to_its_base_row,
    "model_set_families_carry_the_features_layer": model_set_families_carry_the_features_layer,
    "declared_lineage_follows_the_code": declared_lineage_follows_the_code,
    "declared_names_are_the_mirror_names": declared_names_are_the_mirror_names,
    "every_job_from_the_contract_files": every_job_from_the_contract_files,
    "every_job_with_declared_datasets": every_job_with_declared_datasets,
    "edges_equal_the_declared_lineage": edges_equal_the_declared_lineage,
    "names_equal_the_connector_names": names_equal_the_connector_names,
    "a_mirror_layer_without_dbt_models_needs_no_dbt_mapping": a_mirror_layer_without_dbt_models_needs_no_dbt_mapping,
    "layer_table_events_carry_each_tables_own_edges": layer_table_events_carry_each_tables_own_edges,
    "real_gold_edges_are_not_a_cross_product": real_gold_edges_are_not_a_cross_product,
    "a_rebuilt_dictionary_draws_its_edges": a_rebuilt_dictionary_draws_its_edges,
    "a_failed_dictionary_rebuild_draws_no_edge": a_failed_dictionary_rebuild_draws_no_edge,
    "a_refused_dictionary_record_draws_no_edge": a_refused_dictionary_record_draws_no_edge,
    "layer_task_event_names_no_dataset": layer_task_event_names_no_dataset,
    "table_inputs_record_refusals": table_inputs_record_refusals,
    "refused_records": refused_records,
    "a_refusal_shows_no_text_that_can_write_a_line": a_refusal_shows_no_text_that_can_write_a_line,
    "operator_returns_the_facets": operator_returns_the_facets,
    "unreadable_output_record": unreadable_output_record,
    "receiver_gets_the_bearer_and_the_timeout": receiver_gets_the_bearer_and_the_timeout,
    "replay_rebuilds_the_same_events": replay_rebuilds_the_same_events,
    "silver_replay_follows_the_staged_code_of_the_run": silver_replay_follows_the_staged_code_of_the_run,
    "silver_replay_of_a_failed_attempt_never_reads_the_times_record": silver_replay_of_a_failed_attempt_never_reads_the_times_record,
    "silver_lineage_reads_no_declaration_file_after_the_submit": silver_lineage_reads_no_declaration_file_after_the_submit,
    "silver_archive_is_read_within_limits_and_its_stream_is_always_closed": silver_archive_is_read_within_limits_and_its_stream_is_always_closed,
    "silver_failed_attempt_reads_no_evidence_object_and_no_archive": silver_failed_attempt_reads_no_evidence_object_and_no_archive,
    "silver_launch_lineage_follows_the_staged_code_of_the_run": silver_launch_lineage_follows_the_staged_code_of_the_run,
    "adopted_retry_keeps_its_lineage": adopted_retry_keeps_its_lineage,
    "event_times_leave_in_the_z_form": event_times_leave_in_the_z_form,
    "event_times_are_stored_as_the_launch_instant": event_times_are_stored_as_the_launch_instant,
    "stand_in_stores_time_as_openmetadata_does": stand_in_stores_time_as_openmetadata_does,
    "fractional_launch_times_replay_in_three_digits": fractional_launch_times_replay_in_three_digits,
    "utc_time_is_the_transports_helper": utc_time_is_the_transports_helper,
    "table_events_are_sent_for_the_project_transport_type": table_events_are_sent_for_the_project_transport_type,
    "layer_dag_names_resolve_in_the_catalogue": layer_dag_names_resolve_in_the_catalogue,
    "spec_copies_are_pinned": spec_copies_are_pinned,
    "module_check_agrees": module_check_agrees,
    "imports_stay_in_the_image": imports_stay_in_the_image,
    "lineage_is_built_inside_the_guard": lineage_is_built_inside_the_guard,
}
