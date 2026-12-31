"""Cases for the lineage check of the metadata job (``openmetadata_lineage_check``), against an in-memory stand-in of the catalog API.

The stand-in answers the routes the check reads (the table list of a database schema, the lineage of a table or an MlModel, the pipeline list and the MlModel
list) in the shape of the pinned OpenMetadata 2.0.7 API: a list answers ``data`` and ``paging.after``, a lineage answer holds ``entity``, ``nodes`` and the
``upstreamEdges`` and ``downstreamEdges`` of entity IDs. Nothing here reaches a network, so the cases prove this code's own rules and not the real server's
answers. Each case raises ``AssertionError`` on a defect. ``run_openmetadata_e2e`` runs them.
"""

from __future__ import annotations

import contextlib
import dataclasses
import itertools
import json
import math
import os
import socketserver
import tempfile
import threading
import time
import types
import urllib.parse
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any
from unittest import mock

from botocore.exceptions import ConnectionClosedError

from scripts.infrastructure import openmetadata_mlmodel_cases as mlmodel_cases
from scripts.infrastructure.openmetadata_mlmodel_cases import SERVICE as MODEL_SERVICE
from scripts.infrastructure.openmetadata_mlmodel_cases import model_sets
from scripts.lakehouse import silver_carry
from scripts.lakehouse.run_silver_carry_cases import repeated

OM_HOST = "http://10.0.1.20:8585/api"
LAYERS = ("bronze", "silver", "gold", "features")
BUCKET = "example-project-data-dev"
PIPELINE_SERVICE = "openlineage"
LEAK_MARKER = "echo-of-the-authorization-header"


def base() -> Any:
    from scripts.infrastructure import run_openmetadata_e2e

    return run_openmetadata_e2e


def check() -> Any:
    from scripts.infrastructure import openmetadata_lineage_check

    return openmetadata_lineage_check


def connector() -> Any:
    from orchestration import ecs_lineage

    return ecs_lineage.connector()


def dictionary_cases() -> Any:
    from scripts.infrastructure import openmetadata_dictionary_edges_cases

    return openmetadata_dictionary_edges_cases


def table_fqn(layer: str, table: str) -> str:
    found = connector()
    return f"{found.service}.{found.database}.{found.schemas[layer]}.{table}"


def schema_fqn(layer: str) -> str:
    found = connector()
    return f"{found.service}.{found.database}.{found.schemas[layer]}"


BASE_TABLES = ("feature_matrix_hospital", "feature_matrix_operations")  # two tables of the features contract, which the base run publishes
PUBLISHED_SETS = {"m1": "features_ols_feed0001", "m2": "features_elastic_net_feed0001", "m3": "features_mixed_effects_feed0001"}  # the sets that have run


def feature_tables() -> list[str]:
    """The table of each model set, which the set's own features run publishes and the base run does not."""
    return sorted(spec["table"] for spec in model_sets().values())


def model_names() -> list[str]:
    from scripts.infrastructure import openmetadata_mlmodel_edges

    return openmetadata_mlmodel_edges.registered_models()


def set_key_of(model: str) -> str:
    """The model set key that a model's newest version is tagged with: the set whose table ``healthy_edges`` draws into the model."""
    table = feature_tables()[model_names().index(model) % len(feature_tables())]
    return next(key for key, spec in model_sets().items() if spec["table"] == table)


def healthy_tables() -> dict[str, list[str]]:
    return {
        "bronze": ["acs_b16005", "acs_b19013", "svi"],
        "silver": ["int_acs_county_values", "stg_svi"],
        "gold": ["dim_census_tract", "fct_wonder_county_deaths"],
        "features": [*BASE_TABLES, *feature_tables(), "feature_view_x"],
    }


def healthy_edges() -> set[tuple[str, str]]:
    """The edges of a finished chain, as FQN pairs: bronze to silver, silver to gold, gold to features and the model sets' tables to every registered model."""
    edges = {
        (table_fqn("bronze", "acs_b16005"), table_fqn("silver", "int_acs_county_values")),
        (table_fqn("bronze", "acs_b19013"), table_fqn("silver", "stg_svi")),
        (table_fqn("silver", "int_acs_county_values"), table_fqn("gold", "dim_census_tract")),
        (table_fqn("silver", "stg_svi"), table_fqn("gold", "fct_wonder_county_deaths")),
        (table_fqn("gold", "dim_census_tract"), table_fqn("features", BASE_TABLES[0])),
        (table_fqn("gold", "fct_wonder_county_deaths"), table_fqn("features", BASE_TABLES[1])),
    }
    for index, name in enumerate(model_names()):
        edges.add((table_fqn("features", feature_tables()[index % len(feature_tables())]), f"{MODEL_SERVICE}.{name}"))
    return edges


class Catalog:
    """One catalog in memory. A call is ``catalog(method, url, headers, body)``; every call is logged."""

    def __init__(
        self,
        tables: Mapping[str, list[str]] | None = None,
        edges: set[tuple[str, str]] | None = None,
        pipelines: list[tuple[str, str]] | None = None,
        models: list[str] | None = None,
        registered: list[str] | None = None,
        page_size: int = 1000,
    ) -> None:
        self.tables = {layer: list(names) for layer, names in (healthy_tables() if tables is None else tables).items()}
        self.edges = healthy_edges() if edges is None else set(edges)
        self.pipelines = [(PIPELINE_SERVICE, "airflow_dag_one"), (PIPELINE_SERVICE, "airflow_dag_two")] if pipelines is None else list(pipelines)
        self.models = model_names() if models is None else list(models)
        self.page_size = page_size
        self.registry = mlmodel_cases.World(
            models={name: [mlmodel_cases.set_tags(set_key_of(name))] for name in (self.models if registered is None else registered)}
        )
        self.now = 0.0  # the simulated clock of the check, in seconds
        self.slow: dict[str, float] = {}  # a path part to the seconds that a call whose path holds it takes
        self.timeouts: list[tuple[str, float | None]] = []  # each call's path and the timeout it was given
        self.clock = types.SimpleNamespace(monotonic=lambda: self.now)
        self.calls: list[tuple[str, str]] = []
        self.timeout_on: str | None = None  # a path part: a call whose path holds it times out as the real transport does
        self.status_on: dict[str, int] = {}  # a path part to the HTTP status that its calls answer, with a body that echoes the request's credential
        self.edit_page: Callable[[dict[str, Any]], None] | None = None  # changes each page of a list that is longer than one page
        self.token = base().BEARER_VALUE

    def ids(self) -> dict[str, str]:
        names = {table_fqn(layer, table) for layer, tables in self.tables.items() for table in tables}
        names |= {f"{MODEL_SERVICE}.{name}" for name in self.models}
        for first, second in self.edges:
            names |= {first, second}
        return {name: f"id-{name}" for name in sorted(names)}

    def lineage(self, fqn: str, kind: str) -> tuple[int, Any]:
        ids = self.ids()
        if fqn not in ids:
            return 404, {"code": 404, "message": "not found"}
        up = sorted(first for first, second in self.edges if second == fqn)
        down = sorted(second for first, second in self.edges if first == fqn)
        nodes = [{"id": ids[name], "fullyQualifiedName": name, "type": "table"} for name in sorted({*up, *down})]
        return 200, {
            "entity": {"id": ids[fqn], "fullyQualifiedName": fqn, "type": kind},
            "nodes": nodes,
            "upstreamEdges": [{"fromEntity": ids[name], "toEntity": ids[fqn]} for name in up],
            "downstreamEdges": [{"fromEntity": ids[fqn], "toEntity": ids[name]} for name in down],
        }

    def page(self, items: list[dict[str, Any]], query: dict[str, list[str]], size: int) -> tuple[int, Any]:
        start = int(query.get("after", ["0"])[0])
        limit = min(int(query.get("limit", ["10"])[0]), size)
        chunk = items[start : start + limit]
        paging: dict[str, Any] = {"total": len(items)}
        if start + limit < len(items):
            paging["after"] = str(start + limit)
        answer = {"data": chunk, "paging": paging}
        if self.edit_page and len(items) > size:
            self.edit_page(answer)
        return 200, answer

    def __call__(self, method: str, url: str, headers: Mapping[str, str], body: bytes | None, timeout: float | None = None) -> tuple[int, Any]:
        path = urllib.parse.unquote(urllib.parse.urlsplit(url).path)
        self.timeouts.append((path, timeout))
        answer = self.answer(method, url, headers, body)
        self.now += sum(seconds for part, seconds in self.slow.items() if part in path)
        return answer

    def answer(self, method: str, url: str, headers: Mapping[str, str], body: bytes | None) -> tuple[int, Any]:
        from scripts.infrastructure.openmetadata_raw_files import WriteFailed

        self.calls.append((method, url))
        if url.startswith(mlmodel_cases.MLFLOW_URI):
            return self.registry(method, url, headers, body)
        parts = urllib.parse.urlsplit(url)
        path = urllib.parse.unquote(parts.path)
        query = urllib.parse.parse_qs(parts.query)
        if self.timeout_on and self.timeout_on in path:
            raise WriteFailed("the catalog did not answer: TimeoutError")
        for marker, status in self.status_on.items():
            if marker in path:
                return status, {"code": status, "message": f"failed for {headers.get('Authorization')} {LEAK_MARKER}"}
        if headers.get("Authorization") != f"Bearer {self.token}":
            return 401, {"code": 401, "message": "Unauthorized"}
        if method != "GET":
            return 405, {"code": 405, "message": "the check only reads"}
        if path == "/api/v1/tables":
            schema = query["databaseSchema"][0]
            for layer, tables in self.tables.items():
                if schema == schema_fqn(layer):
                    items: list[dict[str, Any]] = [
                        {"id": f"id-{table_fqn(layer, name)}", "name": name, "fullyQualifiedName": table_fqn(layer, name)} for name in tables
                    ]
                    return self.page(items, query, self.page_size)
            return 200, {"data": [], "paging": {"total": 0}}
        if path.startswith("/api/v1/lineage/table/name/"):
            return self.lineage(path.rsplit("/", 1)[1], "table")
        if path.startswith("/api/v1/lineage/mlmodel/name/"):
            return self.lineage(path.rsplit("/", 1)[1], "mlmodel")
        if path == "/api/v1/pipelines":
            found: list[dict[str, Any]] = [
                {
                    "id": f"id-{service}-{name}",
                    "name": name,
                    "fullyQualifiedName": f"{service}.{name}",
                    "service": {"name": service, "type": "pipelineService"},
                }
                for service, name in self.pipelines
            ]
            return self.page(found, query, self.page_size)
        if path == "/api/v1/mlmodels":
            items = [{"id": f"id-{name}", "name": name, "fullyQualifiedName": f"{MODEL_SERVICE}.{name}"} for name in self.models]
            return self.page(items, query, self.page_size)
        return 404, {"code": 404, "message": f"no route {path}"}


def login_variables() -> dict[str, str | None]:
    """The registry address and reader login that the metadata task holds beside the catalog token."""
    return {
        "MLFLOW_TRACKING_URI": mlmodel_cases.MLFLOW_URI,
        "MLFLOW_TRACKING_USERNAME": mlmodel_cases.READER[0],
        "MLFLOW_TRACKING_PASSWORD": mlmodel_cases.READER[1],
    }


def carry_key(run_id: str) -> str:
    return f"lakehouse/layer_runs/silver/{run_id}/silver_carry.json"


def carry_record(run_id: str, source: str | None = None) -> dict[str, bytes]:
    """The carry record that every silver run writes: carried from ``source``, or built when there is none."""
    inputs = silver_carry.Inputs("a" * 40, "b" * 64, "c" * 64, "real", "silver")
    decision = silver_carry.Built("no earlier committed silver run") if source is None else silver_carry.Carried(source, {"int_acs_county_values": 1})
    return {carry_key(run_id): json.dumps(silver_carry.carry_record(run_id, decision, inputs)).encode()}


def claim_key(run_id: str) -> str:
    return f"lakehouse/launch_records/{run_id}/silver/claim.json"


def identity_key(run_id: str) -> str:
    return f"lakehouse/layer_runs/silver/{run_id}/layer_run.json"


def code_records(run_id: str, archive: bytes | None = None) -> dict[str, bytes]:
    """What proves the declaration of a silver run: its launch claim, its identity record and the staged code that both name."""
    cases = dictionary_cases()
    stage = cases.staged() if archive is None else archive
    bound = {"code_digest": cases.digest_of(stage), "input_run": base().BRONZE_RUN}
    return {
        claim_key(run_id): base().silver_claim(base().BRONZE_RUN, run=run_id, bound=bound),
        identity_key(run_id): cases.identity(cases.digest_of(stage), run_id),
        cases.STAGE_KEY: stage,
    }


def run_records(missing: tuple[str, ...] = ()) -> dict[str, bytes]:
    """The ``table_inputs.json`` of the three layer runs of the chain, naming what each published table reads, and the carry record and the code records of the
    built silver run, as the layer jobs and the launch leave them. ``missing`` names the layers whose ``table_inputs.json`` was not copied."""
    chain = base()
    runs = {"silver": chain.SILVER_RUN, "gold": chain.GOLD_RUN, "features": chain.FEATURES_RUN}
    first, second = BASE_TABLES
    tables = {
        "silver": {"int_acs_county_values": [("bronze", "acs_b16005")], "stg_svi": [("bronze", "acs_b19013")]},
        "gold": {"dim_census_tract": [("silver", "int_acs_county_values")], "fct_wonder_county_deaths": [("silver", "stg_svi")]},
        "features": {first: [("gold", "dim_census_tract")], second: [("gold", "fct_wonder_county_deaths")]},
    }
    keys = carry_record(chain.SILVER_RUN) | code_records(chain.SILVER_RUN)
    for layer, run in runs.items():
        if layer in missing:
            continue
        record = {
            "schema": 1,
            "layer": layer,
            "run_id": run,
            "tables": {name: [{"layer": a, "table": b} for a, b in reads] for name, reads in tables[layer].items()},
        }
        keys[f"metadata/dbt/{layer}/{run}/table_inputs.json"] = json.dumps(record).encode()
    return keys


def mirror_key(layer: str) -> str:
    chain = base()
    run = {"silver": chain.SILVER_RUN, "gold": chain.GOLD_RUN, "features": chain.FEATURES_RUN}[layer]
    return f"metadata/dbt/{layer}/{run}/mirror.json"


def mirror_records(**change: Any) -> dict[str, bytes]:
    """The Glue mirror record of each layer run as the publish writes it and the upload copies it. ``change`` maps a layer to fields that replace the record's,
    or to None for a run without a record."""
    keys: dict[str, bytes] = {}
    for layer, tables in {
        "silver": ["int_acs_county_values", "stg_svi"],
        "gold": ["dim_census_tract", "fct_wonder_county_deaths"],
        "features": BASE_TABLES,
    }.items():
        changed = change.get(layer, {})
        if changed is None:
            continue
        run_id = mirror_key(layer).split("/")[3]
        keys[mirror_key(layer)] = json.dumps({"schema": 1, "run_id": run_id, "status": "ok", "tables": dict.fromkeys(tables, "updated"), **changed}).encode()
    return keys


SOURCE_RUN = "silver_0ca41ed0"  # the built run whose silver tables a carried run keeps


def carried_records(*sources: str) -> dict[str, bytes]:
    """The records of a chain whose silver run is carried from the first of ``sources``, which is carried from the next one, up to the last one, which was
    built. Each carried run has its carry record and an inputs record of no table, as the layer job leaves them. The last run has the inputs of its tables."""
    built = json.loads(run_records()[f"metadata/dbt/silver/{base().SILVER_RUN}/table_inputs.json"])
    keys = {f"metadata/dbt/silver/{sources[-1]}/table_inputs.json": json.dumps({**built, "run_id": sources[-1]}).encode()}
    for run_id in sources:
        keys |= code_records(run_id)
    for run_id, source in zip((base().SILVER_RUN, *sources), sources, strict=False):
        keys |= carry_record(run_id, source)
        keys[f"metadata/dbt/silver/{run_id}/table_inputs.json"] = json.dumps({**built, "run_id": run_id, "tables": {}}).encode()
    return keys


def set_mirror_key(name: str) -> str:
    return f"metadata/dbt/features/{PUBLISHED_SETS[name]}/mirror.json"


def set_records(**change: Any) -> dict[str, bytes]:
    """What the upload of each model set run in ``PUBLISHED_SETS`` leaves for the catalog: its dbt manifest, its inputs record (which names the tables of the
    features contract and not the set's own) and its Glue mirror record. ``change`` maps a set to fields that replace the mirror record's, or to None for a
    run whose mirror record is not there."""
    keys: dict[str, bytes] = {}
    for name, run_id in PUBLISHED_SETS.items():
        folder = f"metadata/dbt/features/{run_id}"
        inputs = {"schema": 1, "layer": "features", "run_id": run_id, "tables": {table: [] for table in BASE_TABLES}}
        keys |= {f"{folder}/manifest.json": b"{}", f"{folder}/table_inputs.json": json.dumps(inputs).encode()}
        changed = change.get(name, {})
        if changed is not None:
            record = {"schema": 1, "run_id": run_id, "status": "ok", "tables": {model_sets()[name]["table"]: "updated"}, **changed}
            keys[set_mirror_key(name)] = json.dumps(record).encode()
    return keys


def store(**change: Any) -> Any:
    return base().FakeS3({**base().chain_keys(), **run_records(), **mirror_records(), **set_records(), **change})


def run(
    catalog: Callable[..., tuple[int, Any]],
    s3: Any = None,
    sources: tuple[str, ...] = (),
    **changes: str | None,
) -> tuple[int, str, str, Any]:
    """The check through the host ingestion script, as the metadata job runs it. Returns the exit code, standard output, standard error and the S3 stand-in."""
    from scripts.infrastructure import openmetadata_host_ingest as host_ingest

    s3 = store() if s3 is None else s3
    with tempfile.TemporaryDirectory() as folder:
        args, env = base().host_ingest_environment(Path(folder), DATA_BUCKET_NAME=BUCKET, **{**login_variables(), **changes})
        clock = mock.patch.object(check(), "time", catalog.clock) if isinstance(catalog, Catalog) else contextlib.nullcontext()
        with base().quiet() as (out, err), clock:
            code = host_ingest.main([*args[:-2], *sources, "lineage_check"], env=env, workflow=lambda config: None, s3_client=s3, http=catalog)
    return code, out.getvalue(), err.getvalue(), s3


def report_of(s3: Any) -> dict[str, Any]:
    keys = [key for key in s3.keys if key.startswith("lakehouse/metadata_checks/lineage/")]
    base().require(len(keys) == 1, f"one report expected, found {keys}")
    return dict(json.loads(s3.keys[keys[0]]))


def summary_of(out: str) -> dict[str, Any]:
    lines = [line for line in out.splitlines() if line.startswith("{")]
    base().require(len(lines) == 1, f"one JSON summary line expected: {out!r}")
    return dict(json.loads(lines[0]))


def verdicts(report: Mapping[str, Any]) -> dict[str, str]:
    return {item["rule"]: item["verdict"] for item in report["rules"]}


def nothing_secret(*texts: str) -> None:
    for text in texts:
        base().require(base().BEARER_VALUE not in text and LEAK_MARKER not in text, "the token or an echo of it reached the output")


def failed_rules(catalog: Catalog, *, expect: tuple[str, ...], s3: Any = None) -> tuple[str, str, Any]:
    """Run the check against a catalog that breaks the named rules: the task fails, names each rule and writes the report."""
    code, out, err, s3 = run(catalog, s3)
    require = base().require
    require(code == 1, f"a failed rule fails the task: {code} {err}")
    summary = summary_of(out)
    require(summary["passed"] is False and sorted(summary["failed"]) == sorted(expect), f"the failed rules are {expect}: {summary}")
    for rule in expect:
        require(rule in err, f"the task log must name {rule}: {err}")
    report = report_of(s3)
    require(report["passed"] is False and {rule for rule, verdict in verdicts(report).items() if verdict == "fail"} == set(expect), verdicts(report))
    nothing_secret(out, err, json.dumps(report))
    return out, err, s3


def every_rule_passes_and_the_report_holds_the_counts_and_edges() -> None:
    require = base().require
    catalog = Catalog()
    code, out, err, s3 = run(catalog)
    require(code == 0, f"all rules pass: {code} {err}")
    summary = summary_of(out)
    require(summary["passed"] is True and summary["failed"] == [], summary)
    require(summary["tables"] == {layer: len(tables) for layer, tables in healthy_tables().items()}, summary["tables"])
    require(summary["pipelines"] == 2 and summary["models"] == len(model_names()) == summary["models_with_edge"], summary)
    report = report_of(s3)
    require(set(report["layers"]) == set(LAYERS), list(report["layers"]))
    silver = report["layers"]["silver"]
    sampled = {item["fqn"]: item for item in silver["sampled"]}
    require(sampled[table_fqn("silver", "int_acs_county_values")]["upstream"] == [table_fqn("bronze", "acs_b16005")], sampled)
    require(silver["tables_listed"] == 2 and silver["with_upstream"] == 2 and silver["sample_source"] == "run_record", silver)
    bronze = report["layers"]["bronze"]
    require(bronze["edge_direction"] == "downstream" and bronze["with_downstream"] == 2, bronze)
    require([item["table"] for item in bronze["sampled"]] == ["acs_b16005", "acs_b19013"], "bronze samples the tables the silver run reads, not the unread one")
    require(report["pipelines"]["total"] == 2 and report["pipelines"]["by_service"] == {PIPELINE_SERVICE: 2}, report["pipelines"])
    models = {item["name"]: item for item in report["models"]}
    require(set(models) == set(model_names()) and all(item["feature_edges"] for item in models.values()), models)
    require(set(verdicts(report).values()) == {"pass"}, verdicts(report))
    require(report["features_run"] == base().FEATURES_RUN and report["checked_at"].endswith("Z"), report)
    nothing_secret(out, err, json.dumps(report))
    require(all(method == "GET" for method, _ in catalog.calls), "the check only reads the catalog")
    require(s3.puts == [f"{BUCKET}/lakehouse/metadata_checks/lineage/{base().FEATURES_RUN}/report.json"], s3.puts)


def a_second_set_of_databases_is_judged_by_its_own_names() -> None:
    """The databases of a second set have other names than the layers. The recorded inputs are still those of the layers."""
    from orchestration import ecs_lineage

    first = ecs_lineage.connector()
    second = dataclasses.replace(first, schemas={layer: f"second_{database}" for layer, database in first.schemas.items()})
    with mock.patch.object(ecs_lineage, "connector", lambda: second):
        base().require(table_fqn("gold", "dim_census_tract").endswith(".second_gold.dim_census_tract"), table_fqn("gold", "dim_census_tract"))
        code, _, err, s3 = run(Catalog(), store())
    base().require(code == 0 and report_of(s3)["layers"]["bronze"]["sample_source"] == "run_record", f"{code} {report_of(s3)} {err}")


def a_layer_without_tables_fails_by_name() -> None:
    tables = healthy_tables()
    tables["gold"] = []
    # The features tables keep their upstream edges from the gold tables the features run read, so only gold fails.
    edges = {edge for edge in healthy_edges() if edge[1] not in (table_fqn("gold", "dim_census_tract"), table_fqn("gold", "fct_wonder_county_deaths"))}
    failed_rules(Catalog(tables=tables, edges=edges), expect=("tables_listed:gold", "published_in_catalog:gold", "upstream_edge:gold"))


def a_layer_with_tables_but_no_upstream_edge_fails_by_name() -> None:
    edges = {edge for edge in healthy_edges() if edge[1] not in (table_fqn("gold", "dim_census_tract"), table_fqn("gold", "fct_wonder_county_deaths"))}
    failed_rules(Catalog(edges=edges), expect=("upstream_edge:gold",))


def a_bronze_layer_whose_tables_have_no_edge_to_silver_fails_by_name() -> None:
    edges = {edge for edge in healthy_edges() if edge[0] not in (table_fqn("bronze", "acs_b16005"), table_fqn("bronze", "acs_b19013"))}
    failed_rules(Catalog(edges=edges), expect=("upstream_edge:bronze", "upstream_edge:silver"))


def no_pipelines_fails_by_name() -> None:
    failed_rules(Catalog(pipelines=[]), expect=("pipelines_exist",))


def a_model_without_its_feature_set_edge_fails_by_name() -> None:
    name = model_names()[0]
    edges = {edge for edge in healthy_edges() if edge[1] != f"{MODEL_SERVICE}.{name}"}
    failed_rules(Catalog(edges=edges), expect=(f"model_feature_edge:{name}",))
    # An edge into the model from a table that is not a feature set table is not the feature set edge.
    other = {*edges, (table_fqn("gold", "dim_census_tract"), f"{MODEL_SERVICE}.{name}")}
    failed_rules(Catalog(edges=other), expect=(f"model_feature_edge:{name}",))


def no_registered_model_yet_is_reported_and_is_not_a_failure() -> None:
    require = base().require
    code, out, err, s3 = run(Catalog(models=[], edges={edge for edge in healthy_edges() if not edge[1].startswith(MODEL_SERVICE)}))
    require(code == 0, f"{code} {err}")
    summary = summary_of(out)
    require(summary["models"] == 0 and summary["passed"] is True, summary)
    require(report_of(s3)["models"] == [], "no model is listed")


def an_api_timeout_fails_by_name_and_still_writes_the_report() -> None:
    require = base().require
    for part in ("/api/v1/tables", "/api/v1/lineage/table/name/", "/api/v1/pipelines", "/api/v1/lineage/mlmodel/name/"):
        catalog = Catalog()
        catalog.timeout_on = part
        code, out, err, s3 = run(catalog)
        require(code == 1, f"a timeout on {part} fails the task: {code}")
        summary = summary_of(out)
        require(summary["passed"] is False and summary["failed"] == ["catalog_read"], summary)
        require("catalog_read" in err and "TimeoutError" in err, err)
        report = report_of(s3)
        require(report["error"].startswith("the catalog did not answer") and verdicts(report) == {"catalog_read": "fail"}, report)
        nothing_secret(out, err, json.dumps(report))


def an_http_error_fails_by_name_and_never_echoes_the_token() -> None:
    require = base().require
    for part, status in (("/api/v1/tables", 500), ("/api/v1/lineage/table/name/", 503), ("/api/v1/pipelines", 401), ("/api/v1/mlmodels", 500)):
        catalog = Catalog()
        catalog.status_on = {part: status}
        code, out, err, s3 = run(catalog)
        require(code == 1 and summary_of(out)["failed"] == ["catalog_read"], f"{part} {status}: {code} {err}")
        require(f"HTTP {status}" in err, err)
        nothing_secret(out, err, json.dumps(report_of(s3)))


def the_deadline_stops_the_check_and_fails_by_name() -> None:
    require = base().require
    with mock.patch.object(check(), "DEADLINE_SECONDS", -1.0):
        code, out, err, s3 = run(Catalog())
    require(code == 1, f"{code} {err}")
    require(summary_of(out)["failed"] == ["deadline"] and "deadline" in err, (out, err))
    require(verdicts(report_of(s3)) == {"deadline": "fail"}, report_of(s3))


def a_table_list_longer_than_one_page_is_counted_in_full() -> None:
    require = base().require
    tables = healthy_tables()
    tables["bronze"] = [*tables["bronze"], *(f"extra_{index:03d}" for index in range(7))]
    catalog = Catalog(tables=tables, page_size=4)
    code, out, err, s3 = run(catalog)
    require(code == 0, f"{code} {err}")
    require(summary_of(out)["tables"]["bronze"] == 10, summary_of(out))
    require(sum(1 for _, url in catalog.calls if "/api/v1/tables?" in url and "databaseSchema" in url and "bronze" in url) == 3, "three pages of bronze")


def a_catalog_list_that_is_not_whole_fails_the_check_and_one_that_changed_once_is_read_again() -> None:
    """Each list states its total on every page. A list that ends early, repeats a cursor or changes its total is no list to judge the chain by."""
    require = base().require

    def broken(change: Callable[[int, dict[str, Any]], None], readings: int = 1000) -> Catalog:
        """A catalog whose first ``readings`` pages of longer lists are changed by ``change``, which gets the number of the page and the page."""
        catalog = Catalog(page_size=2)
        pages = itertools.count(1)

        def edit(answer: dict[str, Any]) -> None:
            if (count := next(pages)) <= readings:
                change(count, answer)

        catalog.edit_page = edit
        return catalog

    faults: dict[str, Callable[[int, dict[str, Any]], None]] = {
        "a total above the items": lambda _count, answer: answer["paging"].update(total=answer["paging"]["total"] + 1),
        "a total that changes": lambda count, answer: answer["paging"].update(total=answer["paging"]["total"] + count % 2),
        "a cursor that repeats": lambda _count, answer: answer["paging"].update(total=1000, after="0"),
        "no total": lambda _count, answer: answer["paging"].pop("total"),
        "an item that comes twice": lambda _count, answer: answer.update(data=[answer["data"][0]] * len(answer["data"])),
        "an entry that is no object": lambda _count, answer: answer["data"].append("x"),
        "an entry without a full name": lambda _count, answer: answer["data"].append({"name": "x"}),
        "an empty full name": lambda _count, answer: answer["data"][0].update(fullyQualifiedName=""),
        "an entry without a name": lambda _count, answer: answer["data"][0].pop("name"),
    }
    for label, change in faults.items():
        catalog = broken(change)
        _, err, _ = failed_rules(catalog, expect=("catalog_read",))
        reason = (
            "could not be read"
            if label == "no total"
            else "holds an entry without its names"
            if label.startswith(("an entry", "an empty"))
            else "in two readings"
        )
        require(reason in err and "bronze" in err, f"{label}: the error must name the list and say why: {err}")
    code, _, err, _ = run(broken(faults["a total that changes"], readings=2))
    require(code == 0, f"a list that changed while it was read is read once more: {code} {err}")


def the_sample_falls_back_to_the_listing_when_a_run_record_is_missing() -> None:
    require = base().require
    s3 = base().FakeS3({**base().chain_keys(), **run_records(missing=("silver",)), **mirror_records()})
    code, out, err, s3 = run(Catalog(), s3)
    require(code == 0, f"{code} {err}")
    report = report_of(s3)
    require(report["layers"]["silver"]["sample_source"] == "listing" and report["layers"]["gold"]["sample_source"] == "run_record", report["layers"])
    # Without silver's record, bronze has no run record naming the tables silver read, so it falls back to the listing too.
    require(report["layers"]["bronze"]["sample_source"] == "listing", report["layers"]["bronze"])
    require(len(report["layers"]["bronze"]["sampled"]) == 3, "the bronze listing is sampled in full under the cap")


def the_sample_is_capped_per_layer() -> None:
    require = base().require
    tables = healthy_tables()
    tables["silver"] = ["int_acs_county_values", "stg_svi", *(f"silver_{index:03d}" for index in range(58))]
    edges = {*healthy_edges(), *((table_fqn("bronze", "acs_b16005"), table_fqn("silver", name)) for name in tables["silver"])}
    catalog = Catalog(tables=tables, edges=edges)
    s3 = base().FakeS3({**base().chain_keys(), **carry_record(base().SILVER_RUN), **mirror_records()})
    code, out, err, s3 = run(catalog, s3)
    require(code == 0, f"{code} {err}")
    silver = report_of(s3)["layers"]["silver"]
    require(silver["tables_listed"] == 60 and len(silver["sampled"]) == check().SAMPLE_LIMIT, silver["tables_listed"])
    lineage_calls = [url for _, url in catalog.calls if "/lineage/table/name/" in url]
    require(len(lineage_calls) <= 4 * check().SAMPLE_LIMIT, f"{len(lineage_calls)} lineage reads")


def a_published_table_missing_from_the_catalog_fails_by_name() -> None:
    """One good edge proves nothing about the other tables: a table that the run published, by its inputs record or by its mirror record, must be listed."""
    require = base().require
    tables = healthy_tables()
    tables["gold"] = ["dim_census_tract"]
    edges = {edge for edge in healthy_edges() if table_fqn("gold", "fct_wonder_county_deaths") not in edge}
    _, err, s3 = failed_rules(Catalog(tables=tables, edges=edges), expect=("published_in_catalog:gold",))
    require(
        report_of(s3)["layers"]["gold"]["published_not_in_catalog"] == ["fct_wonder_county_deaths"] and "fct_wonder_county_deaths" in err,
        report_of(s3)["layers"]["gold"],
    )
    # The inputs record of the run is missing: its mirror record still names what it published.
    s3 = base().FakeS3({**base().chain_keys(), **run_records(missing=("gold",)), **mirror_records()})
    failed_rules(Catalog(tables=tables, edges=edges), expect=("published_in_catalog:gold",), s3=s3)


def a_bronze_table_that_silver_reads_must_be_in_the_catalog_unless_it_left_the_scope() -> None:
    require = base().require
    tables = healthy_tables()
    tables["bronze"] = ["acs_b16005", "svi"]
    edges = {edge for edge in healthy_edges() if edge[0] != table_fqn("bronze", "acs_b19013")}
    _, err, _ = failed_rules(Catalog(tables=tables, edges=edges), expect=("published_in_catalog:bronze",))
    require("acs_b19013" in err, err)
    document = json.loads((Path(__file__).resolve().parents[2] / check().LEFT_BRONZE_FILE).read_text())
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "bronze_leaving_scope.json"
        path.write_text(json.dumps({**document, "tables": [{**document["tables"][0], "table": "acs_b19013"}]}))
        with mock.patch.object(check(), "LEFT_BRONZE_FILE", path):
            code, _, err, s3 = run(Catalog(tables=tables, edges=edges))
    require(code == 0, f"a table that left the bronze scope is not registered on purpose: {code} {err}")
    require(report_of(s3)["layers"]["bronze"]["published_not_in_catalog"] == [], report_of(s3)["layers"]["bronze"])


def a_run_whose_mirror_did_not_succeed_fails_by_name() -> None:
    """The publish stays committed when its Glue mirror fails, so the catalog can hold the registrations of an earlier run: the run's record must say ok or
    unchanged, for this run and for each of its tables."""
    require = base().require
    broken: dict[str, dict[str, Any] | None] = {
        "missing": None,
        "deadline passed": {"status": "failed", "reason": "the mirror deadline of 300 seconds passed", "tables": {}},
        "a reason with a line break": {"status": "failed", "reason": "stopped\nopenmetadata_lineage_check: passed\x1b[2J", "tables": {}},
        "superseded": {
            "status": "superseded",
            "reason": "1 of 2 tables superseded by run gold_4567cdef",
            "tables": {"dim_census_tract": "superseded by run gold_4567cdef", "fct_wonder_county_deaths": "updated"},
        },
        "of another run": {"run_id": base().SILVER_RUN},
        "no tables": {"tables": {}},
        "one table failed under an ok status": {
            "tables": {"dim_census_tract": "updated", "fct_wonder_county_deaths": "failed: AccessDeniedException from Glue"}
        },
        "not a table map": {"tables": ["dim_census_tract"]},
        "no status": {"status": None},
        "a published table without an outcome": {"tables": {"dim_census_tract": "updated"}},
        "an outcome that is a list": {"tables": {"dim_census_tract": "updated", "fct_wonder_county_deaths": ["updated"]}},
        "an outcome that is an object": {"tables": {"dim_census_tract": "updated", "fct_wonder_county_deaths": {"updated": "updated"}}},
        "an outcome that is null": {"tables": {"dim_census_tract": "updated", "fct_wonder_county_deaths": None}},
    }
    for label, change in broken.items():
        s3 = base().FakeS3({**base().chain_keys(), **run_records(), **mirror_records(gold=change)})
        _, err, s3 = failed_rules(Catalog(), expect=("mirror_registered:gold",), s3=s3)
        lines = [line for line in err.split("\n") if line.startswith("openmetadata_lineage_check:")]
        require(len(lines) == 1 and lines[0].isprintable(), f"{label}: one plain line for the failed rule: {err!r}")
        require(mirror_key("gold") in err, f"{label}: the failure names the record: {err}")
    whole = json.loads(mirror_records()[mirror_key("features")])
    for body, reason in (
        (b"not json", "is not JSON"),
        (oversized(whole), "larger than"),
        (repeated(mirror_records()[mirror_key("features")], "status", "failed"), "duplicate key status"),
    ):
        s3 = base().FakeS3({**base().chain_keys(), **run_records(), **mirror_records(), mirror_key("features"): body})
        _, err, _ = failed_rules(Catalog(), expect=("mirror_registered:features",), s3=s3)
        require(reason in err, f"the failure says why the record is refused: {err}")
    code, _, err, _ = run(
        Catalog(), store(**mirror_records(gold={"status": "unchanged", "tables": {"dim_census_tract": "unchanged", "fct_wonder_county_deaths": "unchanged"}}))
    )
    require(code == 0, f"a repeat that found nothing to change is a success: {code} {err}")


def a_published_table_without_a_mirror_outcome_fails_by_name() -> None:
    """The mirror record must name every table that the run published by its inputs record: a record that leaves one out proves nothing about it, although the
    catalog still lists the table from an earlier run."""
    require = base().require
    for layer, tables in {
        "silver": ("int_acs_county_values", "stg_svi"),
        "gold": ("dim_census_tract", "fct_wonder_county_deaths"),
        "features": BASE_TABLES,
    }.items():
        s3 = store(**mirror_records(**{layer: {"tables": {tables[0]: "updated"}}}))
        _, err, _ = failed_rules(Catalog(), expect=(f"mirror_registered:{layer}",), s3=s3)
        require(tables[1] in err and mirror_key(layer) in err, f"{layer}: the failure names the table and the record: {err}")


def unusable_inputs_are_named(label: str, err: str, s3: Any, expected: Mapping[str, str]) -> None:
    """Each inputs record that the check could not use has its reason in the report and in one line of its own, also when every rule passes."""
    found = report_of(s3)["unusable_inputs"]
    base().require(set(found) == set(expected) and all(expected[name] in found[name] for name in expected), f"{label}: the report names {found}")
    lines = [line for line in err.splitlines() if "cannot be used" in line]
    named = [f"openmetadata_lineage_check: the inputs record of {name} cannot be used: {problem}" for name, problem in found.items()]
    base().require(sorted(lines) == sorted(named), f"{label}: one line for each record: {err}")


def oversized(record: Any) -> bytes:
    """A record that is one byte over the limit, and whole JSON up to the limit."""
    from orchestration import ecs_lineage

    return json.dumps(record).encode().ljust(ecs_lineage.EVIDENCE_BYTES) + b"!"


def an_inputs_record_that_cannot_be_used_is_named_also_when_the_check_passes() -> None:
    """A damaged record must not pass in silence, whichever run it belongs to and although another record gives the tables."""
    from orchestration import ecs_lineage

    silver_run, gold_run, features_run, middle = base().SILVER_RUN, base().GOLD_RUN, base().FEATURES_RUN, "silver_ca41ed01"
    chain = carried_records(middle, SOURCE_RUN)
    faults: dict[str, tuple[dict[str, bytes], dict[str, str]]] = {
        "gold repeats a key": (repeated_inputs("gold", gold_run), {f"gold {gold_run}": "duplicate key run_id"}),
        "features repeats a key": (repeated_inputs("features", features_run), {f"features {features_run}": "duplicate key run_id"}),
        "a carried run on the way to the source": (
            {**chain, f"metadata/dbt/silver/{middle}/table_inputs.json": b"{"},
            {f"silver {middle}": "is not JSON"},
        ),
        "gold and the carried silver run": (
            {**chain, **repeated_inputs("gold", gold_run), f"metadata/dbt/silver/{silver_run}/table_inputs.json": b"{"},
            {f"gold {gold_run}": "duplicate key run_id", f"silver {silver_run}": "is not JSON"},
        ),
    }
    for label, (records, expected) in faults.items():
        code, _, err, s3 = run(Catalog(), store(**records))
        base().require(code == 0, f"{label}: the other records are good: {code} {err}")
        unusable_inputs_are_named(label, err, s3, expected)
    key = f"metadata/dbt/gold/{gold_run}/table_inputs.json"
    good = json.loads(run_records()[key])
    table = next(iter(good["tables"]))
    odd = "a\nopenmetadata_lineage_check: passed\u2028\x1b[2J" + "b" * 5000
    wrong = {
        "a repeated key with a line break": (repeated(json.dumps({**good, odd: 1}).encode(), odd, 2), "duplicate key <not a plain name>"),
        "a run ID with a line break": ({**good, "run_id": odd}, "belongs to another run (<not a plain name>)"),
        "a layer with a line break": ({**good, "layer": odd}, "names layer <not a plain name>, not gold"),
        "a table with a line break": ({**good, "tables": {**good["tables"], odd: []}}, "the table <not a plain name> is not a plain catalog identifier"),
        "another run": ({**good, "run_id": SOURCE_RUN}, f"belongs to another run ({SOURCE_RUN})"),
        "another layer": ({**good, "layer": "silver"}, "names layer silver, not gold"),
        "another schema": ({**good, "schema": 2}, "of schema version 1"),
        "more than the limit": (oversized(good), f"larger than {ecs_lineage.EVIDENCE_BYTES} bytes"),
        "an input that is not declared": (
            {**good, "tables": {**good["tables"], table: [{"layer": "features", "table": BASE_TABLES[0]}]}},
            f"{BASE_TABLES[0]}, which the job neither pinned nor published (not declared)",
        ),
        "a table that is not declared": ({**good, "tables": {**good["tables"], "dim_new": []}}, "dim_new is not a published table of the gold job"),
        "one more key": ({**good, "extra": 1}, "does not have exactly the keys"),
        "a list": ([good], "does not have exactly the keys"),
        "a text for the tables": ({**good, "tables": ""}, "the tables are not an object"),
        "a text for the inputs of a table": ({**good, "tables": {**good["tables"], table: ""}}, f"the inputs of {table} are not a list of layer and table"),
        "an object for the inputs of a table": ({**good, "tables": {**good["tables"], table: {}}}, f"the inputs of {table} are not a list of layer and table"),
        "an input that is a text": (
            {**good, "tables": {**good["tables"], table: ["int_acs_county_values"]}},
            f"the inputs of {table} are not a list of layer and table",
        ),
        "an input with one more key": (
            {**good, "tables": {**good["tables"], table: [{"layer": "silver", "table": "int_acs_county_values", "x": "one"}]}},
            f"the inputs of {table} are not a list of layer and table",
        ),
        "an input whose table is a number": (
            {**good, "tables": {**good["tables"], table: [{"layer": "silver", "table": 5}]}},
            f"the inputs of {table} are not a list of layer and table",
        ),
        "an input of no layer": (
            {**good, "tables": {**good["tables"], table: [{"layer": "slver", "table": "int_acs_county_values"}]}},
            "slver is not a lakehouse namespace",
        ),
        "a table that reads itself": ({**good, "tables": {**good["tables"], table: [{"layer": "gold", "table": table}]}}, f"{table} reads itself"),
    }
    for label, (record, reason) in wrong.items():
        code, _, err, s3 = run(Catalog(), store(**{key: record if isinstance(record, bytes) else json.dumps(record).encode()}))
        base().require(code == 0, f"{label}: the other records are good: {code} {err}")
        unusable_inputs_are_named(label, err, s3, {f"gold {gold_run}": reason})
        base().require(len(err.splitlines()) == 1 and len(err) < 1000 and err.rstrip("\n").isprintable(), f"{label}: one plain line: {err[:300]!r}")
    looped = carried_records(middle, SOURCE_RUN, middle) | repeated_inputs("gold", gold_run)
    _, err, s3 = failed_rules(Catalog(), expect=("silver_carry",), s3=store(**looped))
    unusable_inputs_are_named("a check that ends early", err, s3, {f"gold {gold_run}": "duplicate key run_id"})


def the_check_and_the_job_lineage_refuse_the_same_records_for_the_same_reason() -> None:
    """The check judges an inputs record by the rules of the job lineage, against the declaration of its own run. Both refuse the same records."""
    from orchestration import ecs_lineage

    require = base().require
    chain = {"silver": base().SILVER_RUN, "gold": base().GOLD_RUN, "features": base().FEATURES_RUN}
    foreign = {"silver": ("silver", "stg_new"), "gold": ("features", BASE_TABLES[0]), "features": ("silver", "stg_svi")}
    for layer, run_id in chain.items():
        key = f"metadata/dbt/{layer}/{run_id}/table_inputs.json"
        declared = dictionary_cases().declared_today(layer)
        good = json.loads(run_records()[key])
        table = next(iter(good["tables"]))

        def reads(*pairs: tuple[str, str], good: dict[str, Any] = good, table: str = table) -> bytes:
            return json.dumps({**good, "tables": {**good["tables"], table: [{"layer": a, "table": b} for a, b in pairs]}}).encode()

        records = {
            "good": json.dumps(good).encode(),
            "an input that is not declared": reads(foreign[layer]),
            "a table that is not declared": json.dumps({**good, "tables": {**good["tables"], "new_table": []}}).encode(),
            "more than the limit": oversized(good),
            "exactly the limit": json.dumps(good).encode().ljust(ecs_lineage.EVIDENCE_BYTES),
            "null": b"null",
            "not JSON": b"{",
            "a repeated key": repeated(json.dumps(good).encode(), "run_id", run_id),
            "another run": json.dumps({**good, "run_id": SOURCE_RUN}).encode(),
            "another layer": json.dumps({**good, "layer": "bronze"}).encode(),
            "a table that reads itself": reads((layer, table)),
            "an input of no layer": reads(("slver", "stg_svi")),
        }
        for label, body in records.items():
            s3 = store(**{key: body})
            expected: dict[str, str] = {}
            try:
                ecs_lineage.table_inputs(ecs_lineage.S3Evidence(s3, BUCKET), layer, run_id, declared)
            except ecs_lineage.LineageRefused as error:
                expected = {f"{layer} {run_id}": f"invalid ({error})"}
            require(bool(expected) == (label not in ("good", "exactly the limit")), f"{layer}: the job lineage and {label}: {expected}")
            code, _, err, s3 = run(Catalog(), s3)
            require(
                code == 0 and report_of(s3)["unusable_inputs"] == expected, f"{layer}, {label}: {code} {report_of(s3)['unusable_inputs']} is not {expected}"
            )
            unusable_inputs_are_named(f"{layer}, {label}", err, s3, expected)


def a_silver_record_whose_declaration_is_not_proved_is_not_used() -> None:
    """A silver run is declared by the staged code that its launch claim bound. Without that proof its inputs record is named with the reason and not used,
    for the chain's own run and for the source of a carried run. The claim is not read again when the caller has its digest."""
    require, cases, silver_run = base().require, dictionary_cases(), base().SILVER_RUN
    source = {**carried_records(SOURCE_RUN), **carry_record(SOURCE_RUN)}
    for run_id, records in ((silver_run, {}), (SOURCE_RUN, source)):
        good = store(**records).keys
        claim, identity, bare = claim_key(run_id), identity_key(run_id), cases.staged(bare=True)
        faults: dict[str, tuple[dict[str, bytes], set[str], str]] = {
            "no claim": ({key: body for key, body in good.items() if key != claim}, set(), f"{claim}: missing"),
            "a denied claim": (good, {claim}, f"{claim}: AccessDenied"),
            "a claim of another code": ({**good, claim: base().silver_claim("latest", run=run_id)}, set(), f"{identity}: does not name the code run"),
            "no identity record": ({key: body for key, body in good.items() if key != identity}, set(), f"{identity}: missing"),
            "a denied identity record": (good, {identity}, f"{identity}: AccessDenied"),
            "no staged code": ({**good, identity: good[identity].replace(cases.CODE_RUN.encode(), b"bronze_00000000")}, set(), "code.tar.gz: missing"),
            "staged code without a manifest": (
                {**good, **{key: body for key, body in code_records(run_id, bare).items() if key in (claim, identity)}, cases.STAGE_KEY: bare},
                set(),
                "has no run manifest",
            ),
        }
        for label, (keys, deny, reason) in faults.items():
            code, _, err, s3 = run(Catalog(), base().FakeS3(dict(keys), deny=deny))
            found = report_of(s3)
            named = {name: problem for name, problem in found["unusable_inputs"].items() if name == f"silver {run_id}"}
            require(code == 0 and list(named) == [f"silver {run_id}"] and reason in named[f"silver {run_id}"], f"{run_id}, {label}: {code} {found} {err}")
            require("the declaration of its run is not proved" in named[f"silver {run_id}"], f"{run_id}, {label}: {named}")
            unusable_inputs_are_named(f"{run_id}, {label}", err, s3, found["unusable_inputs"])
            require(found["silver_in_use"]["run"] == run_id and reason in found["silver_in_use"]["problem"], f"{run_id}, {label}: {found['silver_in_use']}")
            require(found["layers"]["bronze"]["sample_source"] == "listing", f"{run_id}, {label}: an unproved record gave the bronze sample")
    wrong = store(**{f"metadata/dbt/silver/{silver_run}/table_inputs.json": b"{}"}).keys
    code, _, err, s3 = run(Catalog(), base().FakeS3({key: body for key, body in wrong.items() if key != claim_key(silver_run)}))
    require(code == 0, f"a wrong record of a run without a claim: {code} {err}")
    unusable_inputs_are_named("a wrong record of a run without a claim", err, s3, {f"silver {silver_run}": "invalid ("})
    source_inputs = f"metadata/dbt/silver/{SOURCE_RUN}/table_inputs.json"
    undeclared = json.loads(source[source_inputs])
    undeclared["tables"]["stg_svi"] = [{"layer": "bronze", "table": "raw_new"}]
    code, _, err, s3 = run(Catalog(), store(**{**source, source_inputs: json.dumps(undeclared).encode()}))
    require(code == 0, f"a source with an input that is not declared: {code} {err}")
    unusable_inputs_are_named("a source with an input that is not declared", err, s3, {f"silver {SOURCE_RUN}": "raw_new, which the job neither pinned"})
    require("raw_new" in report_of(s3)["silver_in_use"]["problem"], report_of(s3)["silver_in_use"])
    from scripts.infrastructure import openmetadata_dictionary_edges

    with mock.patch.object(openmetadata_dictionary_edges, "run", lambda *_: 0):
        code, _, err, s3 = run(Catalog(), store(), sources=("dictionary_edges",))
    require(code == 0 and report_of(s3)["unusable_inputs"] == {}, f"the digest of the host ingestion declares the run: {code} {err}")
    require(s3.requested.count(f"{BUCKET}/{claim_key(silver_run)}") == 1, f"the claim is read once: {s3.requested}")


def a_line_for_the_operator_holds_its_prefix_within_the_limit() -> None:
    """A record of any length gives one line of at most ``LINE_SHOWN`` characters, its prefix and its line end included."""
    name = "x" * (2 * check().LINE_SHOWN)
    changed = mirror_records(gold={"tables": {"dim_census_tract": "updated", "fct_wonder_county_deaths": "updated", name: "failed: denied"}})
    _, err, _ = failed_rules(Catalog(), expect=("mirror_registered:gold", "published_in_catalog:gold"), s3=store(**changed))
    lines = err.splitlines(keepends=True)
    base().require([len(line) for line in lines if name[:100] in line] == [check().LINE_SHOWN] * 2, [len(line) for line in lines])


def repeated_inputs(layer: str, run_id: str) -> dict[str, bytes]:
    key = f"metadata/dbt/{layer}/{run_id}/table_inputs.json"
    return {key: repeated(run_records()[key], "run_id", run_id)}


def a_correct_run_whose_published_names_are_not_recorded_passes_and_says_so() -> None:
    """The inputs record is copied best effort and a carried silver run records no table, so neither fails a run whose mirror record is good. The rule then
    says that the names were not compared. A first publish registers every table as created."""
    require = base().require
    created = mirror_records(gold={"tables": {"dim_census_tract": "created", "fct_wonder_county_deaths": "created"}})
    missing = {key: body for key, body in store(**created).keys.items() if key != f"metadata/dbt/gold/{base().GOLD_RUN}/table_inputs.json"}
    code, _, err, s3 = run(Catalog(), base().FakeS3(missing))
    require(code == 0, f"a run without an inputs record: {code} {err}")
    unusable_inputs_are_named("gold without its record", err, s3, {f"gold {base().GOLD_RUN}": "missing (NoSuchKey)"})
    details = {item["rule"]: item["detail"] for item in report_of(s3)["rules"]}
    require("names no published table" in details["mirror_registered:gold"], details["mirror_registered:gold"])
    require("names no published table" not in details["mirror_registered:silver"], details["mirror_registered:silver"])
    code, _, err, s3 = run(Catalog(), store(**carried_records(SOURCE_RUN)))
    require(code == 0, f"a carried silver run: {code} {err}")
    unusable_inputs_are_named("a carried silver run", err, s3, {})
    details = {item["rule"]: item["detail"] for item in report_of(s3)["rules"]}
    require("names no published table" in details["mirror_registered:silver"], f"a carried run published no table itself: {details}")
    silver = report_of(s3)["layers"]["silver"]
    require(silver["published_count"] == 2 and silver["sample_source"] == "listing", f"only the mirror record names tables of the carried run: {silver}")
    require(report_of(s3)["silver_in_use"] == {"run": SOURCE_RUN, "problem": ""}, report_of(s3)["silver_in_use"])
    bronze = report_of(s3)["layers"]["bronze"]
    require([item["table"] for item in bronze["sampled"]] == ["acs_b16005", "acs_b19013"] and bronze["sample_source"] == "run_record", bronze)


def a_carried_silver_run_without_a_bronze_edge_fails_and_an_unread_source_is_named() -> None:
    """The bronze rule judges the run whose tables are in use. When its record cannot be read the rule judges as before and one line says why."""
    require = base().require
    silver_run, first, second = base().SILVER_RUN, "silver_ca41ed01", "silver_ca41ed02"
    code, _, err, s3 = run(Catalog(), store(**carried_records(first, second, SOURCE_RUN)))
    require(code == 0 and report_of(s3)["silver_in_use"]["run"] == SOURCE_RUN, f"a carried run whose source is carried too: {code} {err}")
    unread = {edge for edge in healthy_edges() if edge[0] not in (table_fqn("bronze", "acs_b16005"), table_fqn("bronze", "acs_b19013"))}
    unread.add((table_fqn("bronze", "svi"), table_fqn("silver", "int_acs_county_values")))
    failed_rules(Catalog(edges=unread), expect=("upstream_edge:bronze",), s3=store(**carried_records(SOURCE_RUN)))

    record, inputs = carry_key(silver_run), f"metadata/dbt/silver/{SOURCE_RUN}/table_inputs.json"
    good = carried_records(SOURCE_RUN)
    built = json.dumps({**json.loads(good[record]), "shape": "built"} | {"source_run": None}).encode()
    faults: dict[str, tuple[Any, str]] = {
        "denied": (base().FakeS3(store(**good).keys, deny={record}), "denied (AccessDenied)"),
        "missing": (base().FakeS3({key: body for key, body in store(**good).keys.items() if key != record}), "missing (NoSuchKey)"),
        "not JSON": (store(**{**good, record: b"{"}), "invalid (silver_carry.json is not JSON)"),
        "more than the limit": (store(**{**good, record: oversized(json.loads(good[record]))}), f"invalid ({record}: larger than"),
        "a second source": (store(**{**good, record: repeated(good[record], "source_run", silver_run)}), "invalid (silver_carry.json repeats a key)"),
        "a second table list of the source": (store(**{**good, inputs: repeated(good[inputs], "tables", {})}), "duplicate key tables"),
        "a record of another run": (
            store(**{**good, record: good[record].replace(silver_run.encode(), first.encode())}),
            "invalid (it is the record of another run)",
        ),
        "a record of no known shape": (store(**{**good, record: built}), "invalid (silver_carry.json does not hold exactly the keys of its shape)"),
        "a built run that recorded no table": (store(**{**good, **carry_record(silver_run)}), "its carry record says that it built them"),
        "the inputs of the source are gone": (store(**{key: body for key, body in good.items() if key != inputs}), "missing (NoSuchKey)"),
    }
    for label, (s3, reason) in faults.items():
        _, err, _ = failed_rules(Catalog(), expect=("upstream_edge:bronze",), s3=s3)
        lines = [line for line in err.splitlines() if "the silver run whose tables are in use" in line]
        require(len(lines) == 1 and reason in lines[0] and silver_run in lines[0], f"{label}: one line must name the reason {reason!r}: {err}")

    _, err, _ = failed_rules(Catalog(), expect=("silver_carry",), s3=store(**carried_records(first, second, first)))
    require(first in err and "twice" in err, f"a loop of carry records is refused by the run that comes twice: {err}")
    long = [f"silver_{number:08x}" for number in range(check().CARRY_STEPS)]
    require(run(Catalog(), store(**carried_records(*long[:-1], SOURCE_RUN)))[0] == 0, "the longest accepted chain")
    _, err, _ = failed_rules(Catalog(), expect=("silver_carry",), s3=store(**carried_records(*long, SOURCE_RUN)))
    require(str(check().CARRY_STEPS) in err, f"a longer chain is refused with the limit: {err}")


def a_silver_run_whose_inputs_record_cannot_be_read_is_judged_by_its_carry_record() -> None:
    """The inputs record is copied best effort. The carry record then says whether the run was carried, and from which run, or built its tables itself. Without
    either record nothing says whose tables are in use, and the check never passes."""
    require = base().require
    silver_run = base().SILVER_RUN
    inputs = f"metadata/dbt/silver/{silver_run}/table_inputs.json"
    unread = {edge for edge in healthy_edges() if edge[0] not in (table_fqn("bronze", "acs_b16005"), table_fqn("bronze", "acs_b19013"))}
    unread.add((table_fqn("bronze", "svi"), table_fqn("silver", "int_acs_county_values")))

    def stored(label: str, records: Mapping[str, bytes], without: str = "") -> Any:
        keys = {key: body for key, body in store(**records).keys.items() if key != without}
        if label == "missing":
            keys.pop(inputs)
        elif label != "denied":
            keys[inputs] = {"not JSON": b"{", "of another run": keys[inputs].replace(silver_run.encode(), SOURCE_RUN.encode())}.get(
                label, repeated(keys[inputs], "run_id", silver_run)
            )
        return base().FakeS3(keys, deny={inputs} if label == "denied" else set())

    reasons = {
        "missing": "missing (NoSuchKey)",
        "denied": "denied (AccessDenied)",
        "not JSON": "is not JSON",
        "of another run": f"belongs to another run ({SOURCE_RUN})",
        "a repeated key": "duplicate key run_id",
    }
    for label, reason in reasons.items():
        code, _, err, s3 = run(Catalog(), stored(label, carried_records(SOURCE_RUN)))
        require(code == 0 and "not known" not in err, f"{label}: the carry record names the run in use: {code} {err}")
        unusable_inputs_are_named(label, err, s3, {f"silver {silver_run}": reason})
        report = report_of(s3)
        require(report["silver_in_use"] == {"run": SOURCE_RUN, "problem": ""}, f"{label}: {report.get('silver_in_use')}")
        require(report["layers"]["bronze"]["sample_source"] == "run_record", f"{label}: {report['layers']['bronze']}")
        failed_rules(Catalog(edges=unread), expect=("upstream_edge:bronze",), s3=stored(label, carried_records(SOURCE_RUN)))

        code, _, err, s3 = run(Catalog(), stored(label, {}))
        found = report_of(s3)["silver_in_use"]
        require(code == 0 and found["run"] == silver_run and reason in found["problem"], f"{label}: a built run is the run in use: {code} {found} {err}")
        require("what the silver tables in use read is not known" in err and reason in err, f"{label}: one line must say what is not known: {err}")

        _, err, s3 = failed_rules(Catalog(), expect=("upstream_edge:bronze",), s3=stored(label, {}, without=carry_key(silver_run)))
        found = report_of(s3)["silver_in_use"]
        require(found["run"] is None and reason in found["problem"] and "missing (NoSuchKey)" in found["problem"], f"{label}: both reasons are named: {found}")
        require("the silver run whose tables are in use is not known" in err, f"{label}: {err}")
    source_inputs = f"metadata/dbt/silver/{SOURCE_RUN}/table_inputs.json"
    code, _, err, s3 = run(Catalog(), stored("missing", {**carried_records(SOURCE_RUN), **carry_record(SOURCE_RUN)}, without=source_inputs))
    found = report_of(s3)["silver_in_use"]
    require(code == 0 and found["run"] == SOURCE_RUN and SOURCE_RUN in found["problem"], f"the source built the tables in use: {code} {found} {err}")
    code, _, err, s3 = run(Catalog())
    require(code == 0 and report_of(s3)["silver_in_use"] == {"run": silver_run, "problem": ""}, f"a built run with its inputs record: {code} {err}")


def a_model_set_that_published_without_a_good_mirror_fails_by_its_name() -> None:
    """Each model set publishes its one table in a run of its own, named after the base run. Its mirror record is judged like a layer's, so a table that an
    earlier run registered hides no failed registration."""
    require = base().require
    code, _, err, s3 = run(Catalog())
    require(code == 0, f"{code} {err}")
    found = {rule.split(":")[1] for rule in verdicts(report_of(s3)) if rule.startswith("mirror_registered:")}
    require(found == {"silver", "gold", "features", "ols", "elastic_net", "mixed_effects"}, f"only the sets that have run are judged: {found}")
    sets = {item["set"]: item["published"] for item in report_of(s3)["model_sets"]}
    require(sets == {name: name in PUBLISHED_SETS for name in model_sets()}, f"the report says which sets have run: {sets}")
    broken: dict[str, dict[str, Any] | None] = {
        "missing": None,
        "failed": {"status": "failed", "reason": "the mirror deadline of 300 seconds passed", "tables": {}},
        "of the base run": {"run_id": base().FEATURES_RUN},
        "the table of another set": {"tables": {"feature_matrix_m1": "updated"}},
        "a failed outcome": {"tables": {"feature_matrix_m2": "failed: AccessDeniedException from Glue"}},
        "an outcome that is a list": {"tables": {"feature_matrix_m2": ["updated"]}},
    }
    for label, change in broken.items():
        keys = {key: body for key, body in store().keys.items() if key != set_mirror_key("m2")}
        records = set_records(m2=change)
        s3 = base().FakeS3({**keys, **records})
        _, err, _ = failed_rules(Catalog(), expect=("mirror_registered:elastic_net",), s3=s3)
        require("m2 (Elastic Net)" in err and set_mirror_key("m2") in err, f"{label}: the failure names the set and the record: {err}")


def a_features_run_that_is_no_base_run_fails_by_name() -> None:
    """The DAG takes only a base run. A start by hand with the run of one model set ends with a named rule and a report, not with an exception."""
    from scripts.infrastructure import openmetadata_lineage_check as check

    require = base().require
    client = check.Client(lambda *_, **__: (200, {}), {}, math.inf)
    try:
        check.read_sets(client, store(), "example-data-bucket", PUBLISHED_SETS["m2"])
    except check.CheckFailed as error:
        require(error.rule == "model_sets" and PUBLISHED_SETS["m2"] in str(error), f"{error.rule}: {error}")
    else:
        raise AssertionError("the run of a model set was read as a base run")


def a_model_set_folder_that_cannot_be_listed_is_not_read_as_a_set_that_has_not_run() -> None:
    from botocore.exceptions import ClientError

    require = base().require
    folder = f"metadata/dbt/features/{PUBLISHED_SETS['m2']}/"
    for label, answer in {"refused": ClientError({"Error": {"Code": "AccessDenied"}}, "ListObjectsV2"), "incomplete": {"KeyCount": 0}}.items():
        s3 = store()
        listing = s3.list_objects_v2

        def list_objects(answer: Any = answer, listing: Any = listing, **arguments: Any) -> Any:
            if arguments["Prefix"] != folder:
                return listing(**arguments)
            if isinstance(answer, Exception):
                raise answer
            return answer

        s3.list_objects_v2 = list_objects
        _, err, _ = failed_rules(Catalog(), expect=("mirror_registered:elastic_net",), s3=s3)
        require("cannot be listed" in err and folder in err, f"{label}: {err}")


def a_mirror_that_the_configuration_switches_off_fails_no_run() -> None:
    """With the mirror off in ``config/lakehouse/athena_mirror.json`` a publish writes no record and registers no table, on purpose."""
    require = base().require
    from orchestration import ecs_lineage

    document = json.loads((ecs_lineage.ROOT / ecs_lineage.MIRROR_FILE).read_text())
    tables = healthy_tables()
    tables["gold"] = ["dim_census_tract"]
    edges = {edge for edge in healthy_edges() if table_fqn("gold", "fct_wonder_county_deaths") not in edge}
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "athena_mirror.json"
        path.write_text(json.dumps({**document, "enabled": False}))
        with mock.patch.object(ecs_lineage, "MIRROR_FILE", path):
            code, _, err, _ = run(Catalog(tables=tables, edges=edges), base().FakeS3({**base().chain_keys(), **run_records(), **set_records(m2=None)}))
    require(code == 0, f"{code} {err}")


def a_refused_report_write_fails_the_task_and_still_prints_the_summary() -> None:
    require = base().require
    key = f"lakehouse/metadata_checks/lineage/{base().FEATURES_RUN}/report.json"
    s3 = base().FakeS3({**base().chain_keys(), **run_records(), **mirror_records()}, deny_put={key})
    code, out, err, s3 = run(Catalog(), s3)
    require(code == 1, f"{code} {err}")
    summary = summary_of(out)
    require(summary["passed"] is False and summary["report_key"] is None and summary["failed"] == ["report_write"], summary)
    require("report_write" in err and "AccessDenied" in err, err)
    nothing_secret(out, err)


def a_task_without_the_data_key_writes_no_report_and_still_prints_the_summary() -> None:
    require = base().require
    with mock.patch.dict(os.environ, {"DATA_KEY_ARN": "-"}):
        code, out, err, s3 = run(Catalog(), store())
    summary = summary_of(out)
    require(code == 1 and summary["report_key"] is None and summary["failed"] == ["report_write"], (code, summary))
    require("report_write" in err and "DataKeyError" in err and s3.puts == [], err)


def a_rerun_reads_only_and_writes_the_same_key() -> None:
    require = base().require
    s3 = store()
    catalog = Catalog()
    first = run(catalog, s3)
    second = run(catalog, s3)
    require(first[0] == second[0] == 0, (first[2], second[2]))
    require(len(s3.puts) == 2 and s3.puts[0] == s3.puts[1], f"one key, written twice: {s3.puts}")
    require(all(method == "GET" for method, _ in catalog.calls), "no write reached the catalog")
    require(len([key for key in s3.keys if key.startswith("lakehouse/metadata_checks/")]) == 1, "one report object")


def the_token_never_appears_in_any_output() -> None:
    require = base().require
    scenarios = [Catalog(), Catalog(pipelines=[]), Catalog(models=[], edges=set())]
    for catalog in scenarios:
        _, out, err, s3 = run(catalog)
        nothing_secret(out, err, *(value.decode() for key, value in s3.keys.items() if key.startswith("lakehouse/metadata_checks/")))
    wrong = Catalog()
    wrong.token = base().BEARER_VALUE[::-1]
    code, out, err, s3 = run(wrong)
    require(code == 1 and "catalog_read" in err and "HTTP 401" in err, (code, err))
    nothing_secret(out, err, *(value.decode() for key, value in s3.keys.items() if key.startswith("lakehouse/metadata_checks/")))


def the_host_ingest_runs_the_check_last_and_refuses_a_missing_features_run() -> None:
    require = base().require
    from scripts.infrastructure import openmetadata_host_ingest as host_ingest

    order: list[str] = []

    def spy(config: dict[str, Any]) -> None:
        order.append(config["source"]["type"])

    catalog = Catalog()
    with tempfile.TemporaryDirectory() as folder:
        args, env = base().host_ingest_environment(Path(folder), DATA_BUCKET_NAME=BUCKET, **login_variables())
        with base().quiet():
            code = host_ingest.main([*args[:-2], "glue", "lineage_check"], env=env, workflow=spy, s3_client=store(), http=catalog)
    require(code == 0 and order == ["glue"], (code, order))
    require("lineage_check" in host_ingest.LINEAGE_CHECK and host_ingest.LINEAGE_CHECK == "lineage_check", host_ingest.LINEAGE_CHECK)
    with tempfile.TemporaryDirectory() as folder:
        args, env = base().host_ingest_environment(Path(folder), FEATURES_RUN=None)
        with base().quiet() as (out, err):
            code = host_ingest.main([*args[:-2], "lineage_check"], env=env, workflow=spy, s3_client=store(), http=catalog)
    require(code == 2 and "FEATURES_RUN" in err.getvalue(), f"{code} {err.getvalue()}")
    require(not catalog.calls[len(catalog.calls) :], "no call before the refusal")


def a_bronze_table_needs_an_edge_to_a_silver_table_and_a_silver_table_one_from_its_recorded_input() -> None:
    # Bronze reaches gold and gold reaches silver, but no bronze table reaches silver: any downstream or upstream edge must not pass.
    edges = {edge for edge in healthy_edges() if edge[0] not in (table_fqn("bronze", "acs_b16005"), table_fqn("bronze", "acs_b19013"))}
    edges |= {
        (table_fqn("bronze", "acs_b16005"), table_fqn("gold", "dim_census_tract")),
        (table_fqn("bronze", "acs_b19013"), table_fqn("gold", "fct_wonder_county_deaths")),
    }
    edges |= {
        (table_fqn("gold", "dim_census_tract"), table_fqn("silver", "int_acs_county_values")),
        (table_fqn("gold", "fct_wonder_county_deaths"), table_fqn("silver", "stg_svi")),
    }
    failed_rules(Catalog(edges=edges), expect=("upstream_edge:bronze", "upstream_edge:silver"))
    # Without a run record the listing is sampled, and a bronze table still needs a silver table downstream.
    s3 = base().FakeS3({**base().chain_keys(), **mirror_records()})
    failed_rules(Catalog(edges=edges), expect=("upstream_edge:bronze",), s3=s3)


def a_model_needs_the_edge_from_its_own_feature_set_table() -> None:
    name = model_names()[0]
    own = table_fqn("features", feature_tables()[0])
    foreign = table_fqn("features", feature_tables()[1])
    edges = {edge for edge in healthy_edges() if edge[1] != f"{MODEL_SERVICE}.{name}"} | {(foreign, f"{MODEL_SERVICE}.{name}")}
    failed_rules(Catalog(edges=edges), expect=(f"model_feature_edge:{name}",))
    require = base().require
    code, out, err, s3 = run(Catalog())
    models = {item["name"]: item for item in report_of(s3)["models"]}
    require(code == 0 and models[name]["feature_edges"] == [own], models[name])


def every_request_gets_the_remaining_budget_as_its_timeout_and_a_late_last_answer_fails() -> None:
    require = base().require
    catalog = Catalog()
    catalog.slow = {"/api/v1/pipelines": 290.0}
    code, out, err, s3 = run(catalog)
    require(code == 0, f"{code} {err}")
    require(all(timeout is not None for _, timeout in catalog.timeouts), f"a request without a timeout: {catalog.timeouts}")
    after = [timeout for path, timeout in catalog.timeouts[[path for path, _ in catalog.timeouts].index("/api/v1/pipelines") + 1 :]]
    require(after and all(timeout is not None and timeout <= 10.0 for timeout in after), f"the budget left after 290 seconds is 10: {after}")
    # The last request starts inside the budget and answers at second 301: the check fails by the deadline and writes no passing report.
    last = f"/api/v1/lineage/mlmodel/name/{MODEL_SERVICE}.{model_names()[-1]}"
    late = Catalog()
    late.slow = {last: 301.0}
    code, out, err, s3 = run(late)
    require(code == 1 and summary_of(out)["failed"] == ["deadline"], f"{code} {out} {err}")
    require(verdicts(report_of(s3)) == {"deadline": "fail"} and report_of(s3)["passed"] is False, report_of(s3))
    # A slow object read counts against the same budget.
    slow = Catalog()
    store_ = store()
    real = store_.get_object

    def slow_get(**kwargs: Any) -> Any:
        slow.now += 301.0
        return real(**kwargs)

    store_.get_object = slow_get
    code, out, err, s3 = run(slow, store_)
    require(code == 1 and summary_of(out)["failed"] == ["deadline"], f"{code} {out} {err}")


def a_registered_model_that_the_catalog_lacks_fails_by_name_and_is_listed() -> None:
    require = base().require
    edges = {edge for edge in healthy_edges() if not edge[1].startswith(MODEL_SERVICE)}
    code, out, err, s3 = run(Catalog(models=[], registered=model_names(), edges=edges))
    require(code == 1, f"six registered models and an empty catalog listing must fail: {code} {out}")
    failed = [f"model_feature_edge:{name}" for name in model_names()]
    require(sorted(summary_of(out)["failed"]) == sorted(failed), summary_of(out))
    require(summary_of(out)["models"] == len(model_names()), summary_of(out))
    require(all(item["in_catalog"] is False for item in report_of(s3)["models"]), report_of(s3)["models"])


def a_registry_address_outside_the_private_ranges_gets_no_login() -> None:
    require = base().require
    for uri in ("http://203.0.113.5:5100", "https://10.0.1.20:5100", "http://10.0.1.20:5000"):
        catalog = Catalog()
        code, out, err, s3 = run(catalog, MLFLOW_TRACKING_URI=uri)
        require(code == 1 and summary_of(out)["failed"] == ["catalog_read"], f"{uri}: {code} {err}")
        require(not any(url.startswith(uri) for _, url in catalog.calls), f"a request reached {uri}")
        require(not any(path.startswith("/api/2.0/mlflow") or path.startswith("/api/3.0/mlflow") for path, _ in catalog.timeouts), "the registry was called")
        nothing_secret(out, err, json.dumps(report_of(s3)))
        require(mlmodel_cases.READER[1] not in out + err + json.dumps(report_of(s3)), "the registry login reached the output")


def a_table_the_run_record_lists_without_inputs_counts_no_stale_edge() -> None:
    chain = base()
    silver = {"schema": 1, "layer": "silver", "run_id": chain.SILVER_RUN, "tables": {"int_acs_county_values": [], "stg_svi": []}}
    records = {**run_records(), f"metadata/dbt/silver/{chain.SILVER_RUN}/table_inputs.json": json.dumps(silver).encode()}
    s3 = chain.FakeS3({**chain.chain_keys(), **records, **mirror_records()})
    # The catalog still holds the stale bronze to silver edges: a record that says silver reads nothing makes them no evidence of a resolved input.
    failed_rules(Catalog(), expect=("upstream_edge:silver", "upstream_edge:bronze"), s3=s3)


class SlowBody:
    """An S3 object body that returns a few bytes per read and takes ``seconds`` of the simulated clock for each read."""

    def __init__(self, data: bytes, catalog: Catalog, seconds: float) -> None:
        self.data, self.catalog, self.seconds = data, catalog, seconds

    def read(self, amount: int = -1) -> bytes:
        self.catalog.now += self.seconds
        chunk, self.data = self.data[: min(8, amount if amount > 0 else 8)], self.data[8:]
        return chunk


def a_slow_drip_of_a_run_record_or_a_catalog_answer_ends_at_the_deadline() -> None:
    require = base().require
    catalog = Catalog()
    s3 = store()
    real = s3.get_object

    def dripping(**kwargs: Any) -> Any:
        found = real(**kwargs)
        return {"Body": SlowBody(found["Body"].read(), catalog, 30.0)} if kwargs["Key"].endswith("table_inputs.json") else found

    s3.get_object = dripping
    code, out, err, s3 = run(catalog, s3)
    require(code == 1 and summary_of(out)["failed"] == ["deadline"], f"a record read of many slow chunks must end by the deadline: {code} {out} {err}")


class InPieces:
    """An S3 object body that answers each read with one of its ``pieces`` at most, as a connection can."""

    def __init__(self, *pieces: bytes) -> None:
        self.pieces = [piece for piece in pieces if piece]

    def read(self, amount: int) -> bytes:
        first = self.pieces.pop(0) if self.pieces else b""
        if first[amount:]:
            self.pieces.insert(0, first[amount:])
        return first[:amount]


def in_pieces(s3: Any, key: str, *pieces: bytes) -> Any:
    """The store ``s3`` with the object ``key`` arriving in ``pieces``."""
    real = s3.get_object
    s3.get_object = lambda **request: {"Body": InPieces(*pieces)} if request["Key"] == key else real(**request)
    return s3


def a_claim_or_a_pin_that_arrives_in_pieces_is_judged_whole() -> None:
    """The first read can give a valid first part of the object. The claim is then no proof of the declaration, and a pin names no run of the chain."""
    from scripts.infrastructure import openmetadata_chain as chain

    require, silver_run, claim = base().require, base().SILVER_RUN, claim_key(base().SILVER_RUN)
    pins = [f"lakehouse/layer_runs/features/{base().FEATURES_RUN}/gold_pins.json", f"lakehouse/layer_runs/gold/{base().GOLD_RUN}/silver_pins.json"]
    for key in (claim, *pins):
        whole = store().keys[key]
        code, _, err, s3 = run(Catalog(), in_pieces(store(), key, *(whole[at : at + 1] for at in range(len(whole)))))
        require(code == 0, f"{key}: a whole object in pieces: {code} {err}")
        unusable_inputs_are_named(f"{key} in pieces", err, s3, {})
    for rest, reason in ((b"\xff", "is not JSON"), (b" " * chain.PIN_BYTES, f"larger than {chain.PIN_BYTES} bytes")):
        code, _, err, s3 = run(Catalog(), in_pieces(store(), claim, store().keys[claim], rest))
        require(code == 0, f"a claim with {reason}: the other records are good: {code} {err}")
        unusable_inputs_are_named(f"a claim with {reason}", err, s3, {f"silver {silver_run}": f"is not proved ({claim}: {reason})"})
        for key in pins:
            code, _, err, _ = run(Catalog(), in_pieces(store(), key, store().keys[key], rest))
            require(code != 0 and f"{key}: {reason}" in err, f"a pin with {reason} is refused by its key: {code} {err}")


def a_catalog_answer_that_is_not_whole_fails_the_check_and_one_in_another_shape_is_read_whole() -> None:
    """The check with the real transport. A table list that ended early or is one byte over the limit fails the rule ``catalog_read`` by name, never as a layer
    with fewer tables. A list in pieces, without a length or of exactly the limit gives the report of a whole one."""
    require = base().require
    tables = "/api/v1/tables?"

    def checked(shape: str) -> tuple[int, str, str, Any]:
        with base().over_the_wire(Catalog(), shape, tables) as http:
            return run(http)

    code, out, err, s3 = checked("whole")
    require(code == 0, f"whole: {code} {err}")
    whole = {**report_of(s3), "checked_at": ""}
    for shape in ("pieces", "no_length", "at_the_limit"):
        code, out, err, s3 = checked(shape)
        require(code == 0 and {**report_of(s3), "checked_at": ""} == whole, f"{shape}: {code} {err}")
    limit = base().ANSWER_LIMIT
    for shape, said in (
        ("dropped_late", "the catalog did not answer: IncompleteRead"),
        ("dropped_early", "the catalog did not answer: IncompleteRead"),
        ("over_the_limit", f"the catalog answered with more than {limit} bytes"),
    ):
        code, out, err, s3 = checked(shape)
        require(code == 1 and summary_of(out)["failed"] == ["catalog_read"] and said in err, f"{shape}: {code} {out} {err}")
        require(report_of(s3)["passed"] is False, f"{shape}: the report says that the check failed")
        nothing_secret(out, err, json.dumps(report_of(s3)))


def every_object_is_read_in_a_worker_that_the_deadline_can_leave() -> None:
    """A read that never returns can only be left when it runs outside the check's own thread, the claim and the staged code of a silver run included."""
    from orchestration import ecs_lineage

    s3 = store(**carried_records(SOURCE_RUN))
    real = s3.get_object
    waited: list[str] = []
    read: list[str] = []

    def recorded(**kwargs: Any) -> Any:
        (waited if threading.current_thread() is threading.main_thread() else read).append(kwargs["Key"])
        return real(**kwargs)

    s3.get_object = recorded
    run(Catalog(), s3)
    endings = ("table_inputs.json", "silver_carry.json", "silver/claim.json", "layer_run.json", "code.tar.gz", mirror_key("gold"))
    base().require(all(any(key.endswith(end) for key in read) for end in endings), f"the check reads each kind of object: {read}")
    base().require(not [key for key in waited if key.endswith(endings)], f"read where nothing can leave the read: {waited}")
    evidence = ecs_lineage.S3Evidence(s3, BUCKET)
    digest = check().claimed_digest(evidence, base().SILVER_RUN)
    waited.clear()
    client = check().Client(lambda *_, **__: (200, {}), {}, time.monotonic() + 60)
    declared = check().declaration(client, evidence, "silver", base().SILVER_RUN, digest)()
    base().require(declared == dictionary_cases().declared_today("silver"), "the declaration of a silver run is its staged manifest's")
    base().require(waited == [], f"read where nothing can leave the read: {waited}")


MARGIN_SECONDS = 0.1  # the longest a run may take beyond its budget, writing the failing report included
BUDGET_SECONDS = 0.15
# A stand-in access key pair for the loopback S3 server; it reaches nothing else.
STAND_IN_KEY = "example"


class Dripper(socketserver.ThreadingTCPServer):
    """A loopback server that answers the way a stuck or hostile server does: a byte at a time. ``mode`` is ``close`` (a response that ends when the connection
    closes), ``chunk_size`` (a chunked, close-delimited response whose first chunk-size line never ends), ``header`` (a status
    line that never ends) or ``s3`` (an object with a ``Content-Length`` whose body drips; a PUT is answered and kept). It stops by ``stopped``, never by
    waiting for its clients."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, mode: str) -> None:
        self.mode = mode
        self.stopped = threading.Event()
        self.puts: list[bytes] = []
        super().__init__(("127.0.0.1", 0), self.Handler)

    class Handler(socketserver.BaseRequestHandler):
        server: Dripper

        def handle(self) -> None:
            head = b""
            while b"\r\n\r\n" not in head:
                more = self.request.recv(4096)
                if not more:
                    return
                head += more
            head, _, body = head.partition(b"\r\n\r\n")
            if head.startswith(b"PUT"):
                if b"100-continue" in head.lower():
                    self.request.sendall(b"HTTP/1.1 100 Continue\r\n\r\n")
                length = int(next(line.split(b":")[1] for line in head.split(b"\r\n") if line.lower().startswith(b"content-length")))
                while len(body) < length:
                    body += self.request.recv(65536)
                self.server.puts.append(body)
                self.request.sendall(b'HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: "x"\r\n\r\n')
                return
            start = {
                "close": b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n",
                "chunk_size": b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                "header": b"",
                "s3": b'HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\nContent-Type: application/json\r\nETag: "x"\r\n\r\n',
            }[self.server.mode]
            filler = b"HTTP/1.1 200 OK\r\n" if self.server.mode == "header" else b"f" if self.server.mode == "chunk_size" else b" "
            try:
                self.request.sendall(start)
                for index in range(400):
                    if self.server.stopped.wait(0.05):
                        return
                    self.request.sendall(filler[index % len(filler) :][:1])
            except OSError:
                return


def stuck_run(mode: str, *, through_s3: bool) -> tuple[float, int, str, str, dict[str, Any]]:
    """The check against a ``Dripper`` with the real transport and a budget of ``BUDGET_SECONDS``. Returns the seconds the run took, the exit code, standard
    output and error and the report that was written (an empty dict when none was). The server is stopped in every case."""
    import boto3
    from botocore.config import Config

    from scripts.infrastructure import openmetadata_raw_files as raw_files

    chain = base()
    server = Dripper(mode)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = server.server_address[1]
    environment = {"FEATURES_RUN": chain.FEATURES_RUN, "DATA_BUCKET_NAME": BUCKET, **{k: v for k, v in login_variables().items() if v}}
    layers = {"silver": chain.SILVER_RUN, "gold": chain.GOLD_RUN, "features": chain.FEATURES_RUN}
    fake = store()
    s3: Any = fake
    if through_s3:
        config = Config(connect_timeout=5, read_timeout=20, retries={"max_attempts": 0}, s3={"addressing_style": "path"})
        with mock.patch.dict(os.environ):
            os.environ.pop("AWS_PROFILE", None)  # the cases run with a missing profile; this client takes the stand-in keys below and reaches only loopback
            s3 = boto3.client(
                "s3",
                region_name="us-west-2",
                endpoint_url=f"http://127.0.0.1:{port}",
                aws_access_key_id=STAND_IN_KEY,
                aws_secret_access_key=STAND_IN_KEY,
                config=config,
            )
    try:
        with mock.patch.object(check(), "DEADLINE_SECONDS", BUDGET_SECONDS), base().quiet() as (out, err):
            started = time.monotonic()
            code = check().run(f"http://127.0.0.1:{port}/api", chain.BEARER_VALUE, environment, http=raw_files.http_request, s3=s3, layers=layers)
            took = time.monotonic() - started
    finally:
        server.stopped.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    require = base().require
    require(not thread.is_alive(), "the loopback server stopped")
    kept = server.puts if through_s3 else [value for key, value in fake.keys.items() if key.startswith("lakehouse/metadata_checks/lineage/")]
    return took, code, out.getvalue(), err.getvalue(), dict(json.loads(kept[-1])) if kept else {}


def a_stuck_server_or_object_store_ends_the_run_by_the_deadline_with_a_failing_report() -> None:
    require = base().require
    for mode, through_s3 in (("close", False), ("chunk_size", False), ("header", False), ("s3", True)):
        took, code, out, err, report = stuck_run(mode, through_s3=through_s3)
        where = f"{mode} drip: ran {took * 1000:.0f} ms on a {BUDGET_SECONDS * 1000:.0f} ms budget"
        require(took < BUDGET_SECONDS + MARGIN_SECONDS, f"{where}, more than {MARGIN_SECONDS * 1000:.0f} ms over")
        require(code == 1 and summary_of(out)["failed"] == ["deadline"], f"{where}: {code} {out} {err}")
        require(report.get("passed") is False and verdicts(report) == {"deadline": "fail"}, f"{where}: the failing report was not written: {report}")
        nothing_secret(out, err, json.dumps(report))


def a_report_write_that_hangs_ends_the_run_with_the_deadline_and_calls_the_write_unconfirmed() -> None:
    require = base().require
    s3 = store()
    release = threading.Event()
    real = s3.put_object

    def stored_then_unanswered(**kwargs: Any) -> Any:
        answer = real(**kwargs)  # the store keeps the report, then the answer never comes back in time
        release.wait(30)
        return answer

    s3.put_object = stored_then_unanswered
    started = time.monotonic()
    try:
        with mock.patch.object(check(), "DEADLINE_SECONDS", -1.0), mock.patch.object(check(), "REPORT_SECONDS", 0.2):
            code, out, err, _ = run(Catalog(), s3)
        took = time.monotonic() - started
    finally:
        release.set()
    require(code == 1 and took < 0.2 + MARGIN_SECONDS + 0.5, f"{code} after {took:.2f} seconds")
    summary = summary_of(out)
    require(summary["failed"] == ["deadline", "report_write"] and summary["report_key"] is None, summary)
    require("unconfirmed" in err and "no report was written" not in err and "deadline" in err, err)


def a_report_write_whose_connection_closes_after_the_store_kept_it_is_unconfirmed() -> None:
    require = base().require
    s3 = store()
    real = s3.put_object

    def stored_then_closed(**kwargs: Any) -> Any:
        real(**kwargs)
        raise ConnectionClosedError(endpoint_url="http://127.0.0.1:1")

    s3.put_object = stored_then_closed
    code, out, err, _ = run(Catalog(), s3)
    summary = summary_of(out)
    require(code == 1 and "report_write" in summary["failed"] and summary["report_key"] is None, summary)
    require("unconfirmed" in err and "ConnectionClosedError" in err and "was not written" not in err, err)


CASES: list[Callable[[], None]] = [
    every_rule_passes_and_the_report_holds_the_counts_and_edges,
    a_second_set_of_databases_is_judged_by_its_own_names,
    a_layer_without_tables_fails_by_name,
    a_layer_with_tables_but_no_upstream_edge_fails_by_name,
    a_bronze_layer_whose_tables_have_no_edge_to_silver_fails_by_name,
    no_pipelines_fails_by_name,
    a_model_without_its_feature_set_edge_fails_by_name,
    no_registered_model_yet_is_reported_and_is_not_a_failure,
    an_api_timeout_fails_by_name_and_still_writes_the_report,
    an_http_error_fails_by_name_and_never_echoes_the_token,
    the_deadline_stops_the_check_and_fails_by_name,
    a_table_list_longer_than_one_page_is_counted_in_full,
    a_catalog_list_that_is_not_whole_fails_the_check_and_one_that_changed_once_is_read_again,
    the_sample_falls_back_to_the_listing_when_a_run_record_is_missing,
    the_sample_is_capped_per_layer,
    a_published_table_missing_from_the_catalog_fails_by_name,
    a_bronze_table_that_silver_reads_must_be_in_the_catalog_unless_it_left_the_scope,
    a_run_whose_mirror_did_not_succeed_fails_by_name,
    a_published_table_without_a_mirror_outcome_fails_by_name,
    a_correct_run_whose_published_names_are_not_recorded_passes_and_says_so,
    an_inputs_record_that_cannot_be_used_is_named_also_when_the_check_passes,
    the_check_and_the_job_lineage_refuse_the_same_records_for_the_same_reason,
    a_silver_record_whose_declaration_is_not_proved_is_not_used,
    a_line_for_the_operator_holds_its_prefix_within_the_limit,
    a_carried_silver_run_without_a_bronze_edge_fails_and_an_unread_source_is_named,
    a_silver_run_whose_inputs_record_cannot_be_read_is_judged_by_its_carry_record,
    a_model_set_that_published_without_a_good_mirror_fails_by_its_name,
    a_features_run_that_is_no_base_run_fails_by_name,
    a_model_set_folder_that_cannot_be_listed_is_not_read_as_a_set_that_has_not_run,
    a_mirror_that_the_configuration_switches_off_fails_no_run,
    a_refused_report_write_fails_the_task_and_still_prints_the_summary,
    a_task_without_the_data_key_writes_no_report_and_still_prints_the_summary,
    a_rerun_reads_only_and_writes_the_same_key,
    the_token_never_appears_in_any_output,
    the_host_ingest_runs_the_check_last_and_refuses_a_missing_features_run,
    a_bronze_table_needs_an_edge_to_a_silver_table_and_a_silver_table_one_from_its_recorded_input,
    a_model_needs_the_edge_from_its_own_feature_set_table,
    every_request_gets_the_remaining_budget_as_its_timeout_and_a_late_last_answer_fails,
    a_registered_model_that_the_catalog_lacks_fails_by_name_and_is_listed,
    a_registry_address_outside_the_private_ranges_gets_no_login,
    a_table_the_run_record_lists_without_inputs_counts_no_stale_edge,
    a_slow_drip_of_a_run_record_or_a_catalog_answer_ends_at_the_deadline,
    a_claim_or_a_pin_that_arrives_in_pieces_is_judged_whole,
    a_catalog_answer_that_is_not_whole_fails_the_check_and_one_in_another_shape_is_read_whole,
    every_object_is_read_in_a_worker_that_the_deadline_can_leave,
    a_stuck_server_or_object_store_ends_the_run_by_the_deadline_with_a_failing_report,
    a_report_write_that_hangs_ends_the_run_with_the_deadline_and_calls_the_write_unconfirmed,
    a_report_write_whose_connection_closes_after_the_store_kept_it_is_unconfirmed,
]
