"""Cases for the lineage check of the metadata job (``openmetadata_lineage_check``), against an in-memory stand-in of the catalog API.

The stand-in answers the routes the check reads (the table list of a database schema, the lineage of a table or an MlModel, the pipeline list and the MlModel
list) in the shape of the pinned OpenMetadata 2.0.7 API: a list answers ``data`` and ``paging.after``, a lineage answer holds ``entity``, ``nodes`` and the
``upstreamEdges`` and ``downstreamEdges`` of entity IDs. Nothing here reaches a network, so the cases prove this code's own rules and not the real server's
answers. Each case raises ``AssertionError`` on a defect. ``run_openmetadata_e2e`` runs them.
"""

from __future__ import annotations

import contextlib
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
        "bronze": ["raw_a", "raw_b", "raw_unread"],
        "silver": ["silver_a", "silver_b"],
        "gold": ["dim_a", "fct_b"],
        "features": [*BASE_TABLES, *feature_tables(), "feature_view_x"],
    }


def healthy_edges() -> set[tuple[str, str]]:
    """The edges of a finished chain, as FQN pairs: bronze to silver, silver to gold, gold to features and the model sets' tables to every registered model."""
    edges = {
        (table_fqn("bronze", "raw_a"), table_fqn("silver", "silver_a")),
        (table_fqn("bronze", "raw_b"), table_fqn("silver", "silver_b")),
        (table_fqn("silver", "silver_a"), table_fqn("gold", "dim_a")),
        (table_fqn("silver", "silver_b"), table_fqn("gold", "fct_b")),
        (table_fqn("gold", "dim_a"), table_fqn("features", BASE_TABLES[0])),
        (table_fqn("gold", "fct_b"), table_fqn("features", BASE_TABLES[1])),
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

    @staticmethod
    def page(items: list[dict[str, Any]], query: dict[str, list[str]], size: int) -> tuple[int, Any]:
        start = int(query.get("after", ["0"])[0])
        limit = min(int(query.get("limit", ["10"])[0]), size)
        chunk = items[start : start + limit]
        paging: dict[str, Any] = {"total": len(items)}
        if start + limit < len(items):
            paging["after"] = str(start + limit)
        return 200, {"data": chunk, "paging": paging}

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
                {"id": f"id-{service}-{name}", "name": name, "service": {"name": service, "type": "pipelineService"}} for service, name in self.pipelines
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


def run_records(missing: tuple[str, ...] = ()) -> dict[str, bytes]:
    """The ``table_inputs.json`` of the three layer runs of the chain, naming what each published table reads, as the layer jobs leave them."""
    chain = base()
    runs = {"silver": chain.SILVER_RUN, "gold": chain.GOLD_RUN, "features": chain.FEATURES_RUN}
    first, second = BASE_TABLES
    tables = {
        "silver": {"silver_a": [("bronze", "raw_a")], "silver_b": [("bronze", "raw_b")]},
        "gold": {"dim_a": [("silver", "silver_a")], "fct_b": [("silver", "silver_b")]},
        "features": {first: [("gold", "dim_a")], second: [("gold", "fct_b")]},
    }
    keys: dict[str, bytes] = {}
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
    for layer, tables in {"silver": ["silver_a", "silver_b"], "gold": ["dim_a", "fct_b"], "features": BASE_TABLES}.items():
        changed = change.get(layer, {})
        if changed is None:
            continue
        run_id = mirror_key(layer).split("/")[3]
        keys[mirror_key(layer)] = json.dumps({"schema": 1, "run_id": run_id, "status": "ok", "tables": dict.fromkeys(tables, "updated"), **changed}).encode()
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
    require(sampled[table_fqn("silver", "silver_a")]["upstream"] == [table_fqn("bronze", "raw_a")], sampled)
    require(silver["tables_listed"] == 2 and silver["with_upstream"] == 2 and silver["sample_source"] == "run_record", silver)
    bronze = report["layers"]["bronze"]
    require(bronze["edge_direction"] == "downstream" and bronze["with_downstream"] == 2, bronze)
    require([item["table"] for item in bronze["sampled"]] == ["raw_a", "raw_b"], "bronze samples the tables the silver run reads, not the unread one")
    require(report["pipelines"]["total"] == 2 and report["pipelines"]["by_service"] == {PIPELINE_SERVICE: 2}, report["pipelines"])
    models = {item["name"]: item for item in report["models"]}
    require(set(models) == set(model_names()) and all(item["feature_edges"] for item in models.values()), models)
    require(set(verdicts(report).values()) == {"pass"}, verdicts(report))
    require(report["features_run"] == base().FEATURES_RUN and report["checked_at"].endswith("Z"), report)
    nothing_secret(out, err, json.dumps(report))
    require(all(method == "GET" for method, _ in catalog.calls), "the check only reads the catalog")
    require(s3.puts == [f"{BUCKET}/lakehouse/metadata_checks/lineage/{base().FEATURES_RUN}/report.json"], s3.puts)


def a_layer_without_tables_fails_by_name() -> None:
    tables = healthy_tables()
    tables["gold"] = []
    # The features tables keep their upstream edges from the gold tables the features run read, so only gold fails.
    edges = {edge for edge in healthy_edges() if edge[1] not in (table_fqn("gold", "dim_a"), table_fqn("gold", "fct_b"))}
    failed_rules(Catalog(tables=tables, edges=edges), expect=("tables_listed:gold", "published_in_catalog:gold", "upstream_edge:gold"))


def a_layer_with_tables_but_no_upstream_edge_fails_by_name() -> None:
    edges = {edge for edge in healthy_edges() if edge[1] not in (table_fqn("gold", "dim_a"), table_fqn("gold", "fct_b"))}
    failed_rules(Catalog(edges=edges), expect=("upstream_edge:gold",))


def a_bronze_layer_whose_tables_have_no_edge_to_silver_fails_by_name() -> None:
    edges = {edge for edge in healthy_edges() if edge[0] not in (table_fqn("bronze", "raw_a"), table_fqn("bronze", "raw_b"))}
    failed_rules(Catalog(edges=edges), expect=("upstream_edge:bronze", "upstream_edge:silver"))


def no_pipelines_fails_by_name() -> None:
    failed_rules(Catalog(pipelines=[]), expect=("pipelines_exist",))


def a_model_without_its_feature_set_edge_fails_by_name() -> None:
    name = model_names()[0]
    edges = {edge for edge in healthy_edges() if edge[1] != f"{MODEL_SERVICE}.{name}"}
    failed_rules(Catalog(edges=edges), expect=(f"model_feature_edge:{name}",))
    # An edge into the model from a table that is not a feature set table is not the feature set edge.
    other = {*edges, (table_fqn("gold", "dim_a"), f"{MODEL_SERVICE}.{name}")}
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
    tables["silver"] = ["silver_a", "silver_b", *(f"silver_{index:03d}" for index in range(58))]
    edges = {*healthy_edges(), *((table_fqn("bronze", "raw_a"), table_fqn("silver", name)) for name in tables["silver"])}
    catalog = Catalog(tables=tables, edges=edges)
    s3 = base().FakeS3({**base().chain_keys(), **mirror_records()})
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
    tables["gold"] = ["dim_a"]
    edges = {edge for edge in healthy_edges() if table_fqn("gold", "fct_b") not in edge}
    _, err, s3 = failed_rules(Catalog(tables=tables, edges=edges), expect=("published_in_catalog:gold",))
    require(report_of(s3)["layers"]["gold"]["published_not_in_catalog"] == ["fct_b"] and "fct_b" in err, report_of(s3)["layers"]["gold"])
    # The inputs record of the run is missing: its mirror record still names what it published.
    s3 = base().FakeS3({**base().chain_keys(), **run_records(missing=("gold",)), **mirror_records()})
    failed_rules(Catalog(tables=tables, edges=edges), expect=("published_in_catalog:gold",), s3=s3)


def a_bronze_table_that_silver_reads_must_be_in_the_catalog_unless_it_left_the_scope() -> None:
    require = base().require
    tables = healthy_tables()
    tables["bronze"] = ["raw_a", "raw_unread"]
    edges = {edge for edge in healthy_edges() if edge[0] != table_fqn("bronze", "raw_b")}
    _, err, _ = failed_rules(Catalog(tables=tables, edges=edges), expect=("published_in_catalog:bronze",))
    require("raw_b" in err, err)
    left = json.loads((Path(__file__).resolve().parents[2] / "config/lakehouse/bronze_leaving_scope.json").read_text())["tables"][0]["table"]
    records = {key: body.replace(b"raw_b", left.encode()) for key, body in run_records().items()}
    code, _, err, s3 = run(Catalog(tables=tables, edges=edges), base().FakeS3({**base().chain_keys(), **records, **mirror_records()}))
    require(code == 0, f"a table that left the bronze scope is not registered on purpose: {code} {err}")
    require(report_of(s3)["layers"]["bronze"]["published_not_in_catalog"] == [], report_of(s3)["layers"]["bronze"])


def a_run_whose_mirror_did_not_succeed_fails_by_name() -> None:
    """The publish stays committed when its Glue mirror fails, so the catalog can hold the registrations of an earlier run: the run's record must say ok or
    unchanged, for this run and for each of its tables."""
    require = base().require
    broken: dict[str, dict[str, Any] | None] = {
        "missing": None,
        "deadline passed": {"status": "failed", "reason": "the mirror deadline of 300 seconds passed", "tables": {}},
        "superseded": {
            "status": "superseded",
            "reason": "1 of 2 tables superseded by run gold_4567cdef",
            "tables": {"dim_a": "superseded by run gold_4567cdef", "fct_b": "updated"},
        },
        "of another run": {"run_id": base().SILVER_RUN},
        "no tables": {"tables": {}},
        "one table failed under an ok status": {"tables": {"dim_a": "updated", "fct_b": "failed: AccessDeniedException from Glue"}},
        "not a table map": {"tables": ["dim_a"]},
        "no status": {"status": None},
        "a published table without an outcome": {"tables": {"dim_a": "updated"}},
        "an outcome that is a list": {"tables": {"dim_a": "updated", "fct_b": ["updated"]}},
        "an outcome that is an object": {"tables": {"dim_a": "updated", "fct_b": {"updated": "updated"}}},
        "an outcome that is null": {"tables": {"dim_a": "updated", "fct_b": None}},
    }
    for label, change in broken.items():
        s3 = base().FakeS3({**base().chain_keys(), **run_records(), **mirror_records(gold=change)})
        _, err, s3 = failed_rules(Catalog(), expect=("mirror_registered:gold",), s3=s3)
        require(mirror_key("gold") in err, f"{label}: the failure names the record: {err}")
    s3 = base().FakeS3({**base().chain_keys(), **run_records(), **mirror_records(), mirror_key("features"): b"not json"})
    failed_rules(Catalog(), expect=("mirror_registered:features",), s3=s3)
    code, _, err, _ = run(Catalog(), store(**mirror_records(gold={"status": "unchanged", "tables": {"dim_a": "unchanged", "fct_b": "unchanged"}})))
    require(code == 0, f"a repeat that found nothing to change is a success: {code} {err}")


def a_published_table_without_a_mirror_outcome_fails_by_name() -> None:
    """The mirror record must name every table that the run published by its inputs record: a record that leaves one out proves nothing about it, although the
    catalog still lists the table from an earlier run."""
    require = base().require
    for layer, tables in {"silver": ("silver_a", "silver_b"), "gold": ("dim_a", "fct_b"), "features": BASE_TABLES}.items():
        s3 = store(**mirror_records(**{layer: {"tables": {tables[0]: "updated"}}}))
        _, err, _ = failed_rules(Catalog(), expect=(f"mirror_registered:{layer}",), s3=s3)
        require(tables[1] in err and mirror_key(layer) in err, f"{layer}: the failure names the table and the record: {err}")


def a_correct_run_whose_published_names_are_not_recorded_passes_and_says_so() -> None:
    """The inputs record is copied best effort and a carried silver run records no table, so neither fails a run whose mirror record is good. The rule then
    says that the names were not compared. A first publish registers every table as created."""
    require = base().require
    silver = json.dumps({"schema": 1, "layer": "silver", "run_id": base().SILVER_RUN, "tables": {}}).encode()
    created = mirror_records(gold={"tables": {"dim_a": "created", "fct_b": "created"}})
    missing = {key: body for key, body in store(**created).keys.items() if key != f"metadata/dbt/gold/{base().GOLD_RUN}/table_inputs.json"}
    code, _, err, s3 = run(Catalog(), base().FakeS3(missing))
    require(code == 0, f"a run without an inputs record: {code} {err}")
    details = {item["rule"]: item["detail"] for item in report_of(s3)["rules"]}
    require("names no published table" in details["mirror_registered:gold"], details["mirror_registered:gold"])
    require("names no published table" not in details["mirror_registered:silver"], details["mirror_registered:silver"])
    carried = store(**{f"metadata/dbt/silver/{base().SILVER_RUN}/table_inputs.json": silver})
    code, _, err, s3 = run(Catalog(), carried)
    found = verdicts(report_of(s3))
    require(found["mirror_registered:silver"] == "pass" and found["published_in_catalog:silver"] == "pass", f"a carried silver run: {err}")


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
    tables["gold"] = ["dim_a"]
    edges = {edge for edge in healthy_edges() if table_fqn("gold", "fct_b") not in edge}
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
    edges = {edge for edge in healthy_edges() if edge[0] not in (table_fqn("bronze", "raw_a"), table_fqn("bronze", "raw_b"))}
    edges |= {(table_fqn("bronze", "raw_a"), table_fqn("gold", "dim_a")), (table_fqn("bronze", "raw_b"), table_fqn("gold", "fct_b"))}
    edges |= {(table_fqn("gold", "dim_a"), table_fqn("silver", "silver_a")), (table_fqn("gold", "fct_b"), table_fqn("silver", "silver_b"))}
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
    silver = {"schema": 1, "layer": "silver", "run_id": chain.SILVER_RUN, "tables": {"silver_a": [], "silver_b": []}}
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
    the_sample_falls_back_to_the_listing_when_a_run_record_is_missing,
    the_sample_is_capped_per_layer,
    a_published_table_missing_from_the_catalog_fails_by_name,
    a_bronze_table_that_silver_reads_must_be_in_the_catalog_unless_it_left_the_scope,
    a_run_whose_mirror_did_not_succeed_fails_by_name,
    a_published_table_without_a_mirror_outcome_fails_by_name,
    a_correct_run_whose_published_names_are_not_recorded_passes_and_says_so,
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
    a_stuck_server_or_object_store_ends_the_run_by_the_deadline_with_a_failing_report,
    a_report_write_that_hangs_ends_the_run_with_the_deadline_and_calls_the_write_unconfirmed,
    a_report_write_whose_connection_closes_after_the_store_kept_it_is_unconfirmed,
]
