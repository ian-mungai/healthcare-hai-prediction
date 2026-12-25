"""Read the lineage of one chain run back from the persistent OpenMetadata catalog and decide by explicit rules whether native ingestion resolved it.

Runs in the ingestion image as the last source of ``openmetadata_host_ingest`` (``lineage_check``), after ``mlmodel_edges``. An HTTP success from the lineage
receiver proves nothing, so this step asks the catalog what it holds. It only reads: every request is a GET, so a retry has no effect.

What is read, through the catalog API with the ingestion bot token (``OM_INGESTION_TOKEN``, held in memory, never printed or written):

- each layer database of the Glue mirror (``bronze``, ``silver``, ``gold``, ``features``; the names come from ``config/lakehouse/athena_mirror.json`` and
  ``config/metadata/ingestion/glue.json`` through ``orchestration.ecs_lineage.connector``): the tables listed;
- a bounded sample of tables per layer (``SAMPLE_LIMIT``): the tables the chain run published that read other tables, from the run's ``table_inputs.json`` under
  ``metadata/dbt/<layer>/<run>/``, or the table listing when that record cannot be read. The lineage of each sampled table, one level up and one level down;
- every pipeline of every pipeline service (the Airflow lineage events create them);
- every registered model of the model contract that the catalog holds as an MlModel of the MLflow service: its upstream edges.

The rules (a rule that fails fails the task by its name):

- ``tables_listed:<layer>``: the layer database lists at least one table;
- ``upstream_edge:<layer>``: at least one sampled table has an upstream edge from a table it reads. Where the run record lists the table, the
  edge must come from one of its inputs (a table listed with no input has no counted edge); otherwise any upstream edge counts.
  Bronze is the exception the design makes: bronze tables read only raw S3 files,
  which the catalog does not resolve (``orchestration/ecs_lineage.py``), so the edge of a bronze table is the one to silver. Its rule asks for a
  downstream edge to a table of the silver schema (to one of the silver tables that the silver run record says read it, where the record names them);
- ``pipelines_exist``: the catalog lists at least one pipeline;
- ``model_feature_edge:<model>``: the model has an upstream edge from the table of its own model set, which the registry's newest version tags name
  (``openmetadata_mlmodel_edges.existing_models``, read with the registry login of the task, whose address must pass ``registry_address_is_valid``). Every model
  the registry holds is judged: one that the catalog has no MlModel of fails its rule. No registered model yet is reported and is not a failure;
- ``catalog_read`` and ``deadline``: a request failed, timed out or answered unexpectedly, or the check passed its deadline, also while its last request
  was running. Each request gets the budget that remains as its total time, to the last byte of its body, and an object body is read in chunks with the deadline
  checked between them. No other rule is judged then.

The full result is written as JSON to ``lakehouse/metadata_checks/lineage/<features run>/report.json`` in the data bucket, which the project user can read, and
a one-line JSON summary goes to standard output. A refused write is the rule ``report_write``. Exit codes: 0 every rule passed and the report is written, 1 a
rule failed or the report write was refused or unconfirmed. Output names tables, models and status codes, never the token.
"""

from __future__ import annotations

import base64
import json
import math
import threading
import time
import urllib.parse
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any, Protocol

from orchestration import ecs_lineage
from scripts import data_key
from scripts.infrastructure import openmetadata_mlmodel_edges as mlmodel_edges
from scripts.infrastructure.aws_answers import MalformedAnswer, error_code, mapping, refused
from scripts.infrastructure.openmetadata_raw_files import TIMEOUT_SECONDS, WriteFailed, http_request

LAYERS = ("bronze", "silver", "gold", "features")
RUN_LAYERS = ("silver", "gold", "features")  # the layers whose runs the chain records
SAMPLE_LIMIT = 25  # sampled tables per layer
PAGE_LIMIT = 1000  # the largest page of the catalog's lists
MAX_PAGES = 20
DEADLINE_SECONDS = 300.0  # the whole check: at most about 130 requests of at most 20 seconds each, and a typical answer takes milliseconds
REPORT_KEY = "lakehouse/metadata_checks/lineage/{run}/report.json"  # readable by the project user (lakehouse/*), the one prefix the task role may write
RECORD_BYTES = 2 * 1024**2
CHUNK_BYTES = 64 * 1024
REPORT_SECONDS = 5.0  # the allowance of the one report write, which runs when the check's own budget may be spent
PIPELINE_NAMES_SHOWN = 50
MISSING_SHOWN = 50
SCHEMA_VERSION = 1


class TimedHttp(Protocol):
    """A request function that takes a per-call ``timeout`` in seconds, as ``http_request`` does."""

    def __call__(self, method: str, url: str, headers: Mapping[str, str], body: bytes | None, timeout: float = ...) -> tuple[int, Any]: ...


class CheckFailed(RuntimeError):
    """A request failed or the deadline passed. ``rule`` is the rule it fails by name; the message names status codes and exception classes, never the token."""

    def __init__(self, message: str, rule: str = "catalog_read") -> None:
        super().__init__(message)
        self.rule = rule


def bounded(function: Callable[[], Any], seconds: float, rule: str = "deadline") -> Any:
    """The result of ``function`` run in a daemon worker thread, waited for at most ``seconds``. The wait does not depend on the I/O the worker does: a socket
    timeout measures inactivity, and a body that drips, a close-delimited answer or a read inside one call outlasts a timer or a chunk loop. On expiry the
    worker is left to die with the process (nothing joins it) and ``CheckFailed`` is raised by ``rule``. An exception of the worker is raised here."""
    holder: dict[str, Any] = {}
    finished = threading.Event()

    def work() -> None:
        try:
            holder["value"] = function()
        except Exception as error:
            holder["error"] = error
        finally:
            finished.set()

    threading.Thread(target=work, daemon=True).start()
    if not finished.wait(max(0.0, seconds)):
        raise CheckFailed(f"an operation did not end within the {DEADLINE_SECONDS:.0f} second deadline", rule)
    if "error" in holder:
        raise holder["error"]
    return holder.get("value")


class Client:
    """Bounded GET requests of one run: each call checks the deadline and turns a transport failure into ``CheckFailed`` by its class."""

    def __init__(self, http: TimedHttp, headers: Mapping[str, str], deadline: float) -> None:
        self.http = http
        self.headers = headers
        self.deadline = deadline
        self.requests = 0

    def remaining(self) -> float:
        """The seconds left of the budget. Raises ``CheckFailed`` by the rule ``deadline`` when none is left."""
        left = self.deadline - time.monotonic()
        if left <= 0:
            raise CheckFailed(f"the check passed its {DEADLINE_SECONDS:.0f} second deadline", "deadline")
        return left

    def send(self, method: str, url: str, headers: Mapping[str, str], body: bytes | None) -> tuple[int, Any]:
        """One request with the remaining budget (at most the request limit) as its timeout. The deadline is checked again when the answer is back."""
        self.requests += 1
        budget = self.remaining()
        try:
            answer = bounded(lambda: self.http(method, url, headers, body, timeout=min(budget, TIMEOUT_SECONDS)), budget)
        except WriteFailed as error:
            self.remaining()
            raise CheckFailed(str(error)) from None
        self.remaining()
        return answer

    def run(self, function: Callable[[], Any]) -> Any:
        """``function`` (an object store operation) in a worker, within the budget that remains."""
        answer = bounded(function, self.remaining())
        self.remaining()
        return answer

    def get(self, url: str) -> tuple[int, Any]:
        return self.send("GET", url, self.headers, None)

    def pages(self, url: str, what: str) -> list[dict[str, Any]]:
        """Every item of a catalog list, page by page (at most ``MAX_PAGES`` pages)."""
        items: list[dict[str, Any]] = []
        after = ""
        for _ in range(MAX_PAGES):
            status, page = self.get(f"{url}{'&' if '?' in url else '?'}limit={PAGE_LIMIT}{f'&after={urllib.parse.quote(after)}' if after else ''}")
            if status != 200 or not isinstance(page, dict) or not isinstance(page.get("data"), list):
                raise CheckFailed(f"the catalog answered HTTP {status} when {what} were listed")
            items.extend(item for item in page["data"] if isinstance(item, dict))
            after = str((page.get("paging") or {}).get("after") or "")
            if not after:
                return items
        raise CheckFailed(f"more than {MAX_PAGES} pages of {what}")


def layer_database(layer: str) -> str:
    """The catalog name of a layer's database schema, as the Glue connector creates it."""
    found = ecs_lineage.connector()
    return f"{found.service}.{found.database}.{found.schemas[layer]}"


def table_name(layer: str, table: str) -> str:
    return ecs_lineage.connector_fqn(ecs_lineage.dataset(layer, table))


def read_bounded(client: Client, body: Any) -> bytes:
    """An object body in chunks, at most ``RECORD_BYTES``, with the deadline checked between chunks, so a slow body ends the check by its deadline."""
    chunks: list[bytes] = []
    size = 0
    while size <= RECORD_BYTES:
        client.remaining()
        chunk = body.read(CHUNK_BYTES)
        if not isinstance(chunk, bytes):
            raise MalformedAnswer("the answer holds no valid Body")
        if not chunk:
            break
        chunks.append(chunk)
        size += len(chunk)
    return b"".join(chunks)[:RECORD_BYTES]


def published_inputs(client: Client, s3: Any, bucket: str, layers: Mapping[str, str]) -> dict[str, dict[str, list[tuple[str, str]]]]:
    """For each layer run of the chain whose ``table_inputs.json`` can be read: each published table with the (layer, table) pairs its model reads. A layer
    whose record is missing, unreadable or of another run is left out, and its sample then comes from the table listing."""
    found: dict[str, dict[str, list[tuple[str, str]]]] = {}
    if s3 is None:
        return found
    for layer in RUN_LAYERS:
        run = layers.get(layer)
        if run is None:
            continue
        key = ecs_lineage.INPUTS_KEY.format(layer=layer, run=run)
        client.remaining()
        try:

            def read_record(key: str = key) -> bytes:
                return read_bounded(client, mapping(s3.get_object(Bucket=bucket, Key=key)).get("Body"))

            body = client.run(read_record)
        except CheckFailed:
            raise
        except Exception:  # the object cannot be read
            client.remaining()
            continue
        try:
            record = json.loads(body)
            tables = record["tables"]
            if record["layer"] != layer or record["run_id"] != run or not isinstance(tables, dict):
                continue
            found[layer] = {str(name): [(str(item["layer"]), str(item["table"])) for item in reads] for name, reads in tables.items()}
        except (ValueError, KeyError, TypeError, RecursionError):
            continue
        finally:
            client.remaining()
    return found


def sample_of(layer: str, listed: set[str], published: Mapping[str, Mapping[str, list[tuple[str, str]]]]) -> tuple[list[str], str]:
    """The tables to read the lineage of, at most ``SAMPLE_LIMIT``, and where they came from. A layer with a run record samples the tables the run published
    that read something (bronze: the tables the silver run read); every other case samples the listing in name order."""
    if layer == "bronze":
        read = {table for reads in published.get("silver", {}).values() for source, table in reads if source == "bronze"}
        chosen = sorted(read & listed)
    else:
        chosen = sorted(name for name, reads in published.get(layer, {}).items() if reads and name in listed)
    if chosen:
        return chosen[:SAMPLE_LIMIT], "run_record"
    return sorted(listed)[:SAMPLE_LIMIT], "listing"


def lineage(client: Client, api: str, kind: str, fqn: str, down: int) -> tuple[list[str], list[str]]:
    """The names of the entities with a direct edge into and out of an entity: (upstream, downstream)."""
    status, answer = client.get(f"{api}/v1/lineage/{kind}/name/{urllib.parse.quote(fqn, safe='')}?upstreamDepth=1&downstreamDepth={down}")
    if status != 200 or not isinstance(answer, dict):
        raise CheckFailed(f"the lineage of {fqn} cannot be read: HTTP {status}")
    entity = str((answer.get("entity") or {}).get("id") or "")
    names = {str(node.get("id")): str(node.get("fullyQualifiedName")) for node in answer.get("nodes") or [] if isinstance(node, dict)}

    def named(edges: Any, near: str, far: str) -> list[str]:
        return sorted(
            {names.get(str(edge.get(far)), str(edge.get(far))) for edge in edges or [] if isinstance(edge, dict) and entity and str(edge.get(near)) == entity}
        )

    return named(answer.get("upstreamEdges"), "toEntity", "fromEntity"), named(answer.get("downstreamEdges"), "fromEntity", "toEntity")


def read_layer(client: Client, api: str, layer: str, published: Mapping[str, Mapping[str, list[tuple[str, str]]]]) -> dict[str, Any]:
    database = layer_database(layer)
    listed = [
        str(item.get("name")) for item in client.pages(f"{api}/v1/tables?databaseSchema={urllib.parse.quote(database, safe='')}", f"the tables of {database}")
    ]
    names = set(listed)
    sampled, source = sample_of(layer, names, published)
    expected = {name: reads for name, reads in published.get(layer, {}).items()}
    silver_schema = layer_database("silver")
    sample = []
    for table in sampled:
        up, down = lineage(client, api, "table", f"{database}.{table}", 1)
        if layer == "bronze":
            # The silver tables that the silver run record says read this bronze table (none, when it names none), or else any table of the silver schema.
            wanted = sorted(table_name("silver", name) for name, reads in published.get("silver", {}).items() if ("bronze", table) in reads)
            valid = [fqn for fqn in down if (fqn in wanted if "silver" in published else fqn.startswith(f"{silver_schema}."))]
        else:
            # A table that the run record lists decides by its inputs, an empty list included: it reads nothing, so an edge into it is stale and proves nothing.
            wanted = sorted(table_name(source_layer, source_table) for source_layer, source_table in expected.get(table, []))
            valid = [fqn for fqn in up if (fqn in wanted if table in expected else True)]
        sample.append({"table": table, "fqn": f"{database}.{table}", "expected_inputs": wanted, "upstream": up, "downstream": down, "valid_edges": valid})
    missing = sorted(name for name in published.get(layer, {}) if name not in names)
    return {
        "database": database,
        "tables_listed": len(listed),
        "sample_source": source,
        "edge_direction": "downstream" if layer == "bronze" else "upstream",
        "sampled": sample,
        "with_upstream": sum(1 for item in sample if item["upstream"]),
        "with_downstream": sum(1 for item in sample if item["downstream"]),
        "with_valid_edge": sum(1 for item in sample if item["valid_edges"]),
        "published_count": len(published.get(layer, {})),
        "published_not_in_catalog": missing[:MISSING_SHOWN],
    }


def read_pipelines(client: Client, api: str) -> dict[str, Any]:
    items = client.pages(f"{api}/v1/pipelines", "the pipelines")
    services: dict[str, int] = {}
    for item in items:
        service = str((item.get("service") or {}).get("name") or "unknown")
        services[service] = services.get(service, 0) + 1
    return {"total": len(items), "by_service": dict(sorted(services.items())), "names": sorted(str(item.get("name")) for item in items)[:PIPELINE_NAMES_SHOWN]}


def model_tables(client: Client, environment: Mapping[str, str]) -> dict[str, str]:
    """Each contract model that the registry holds with the catalog name of the table of its own model set, as ``openmetadata_mlmodel_edges`` resolves it."""
    missing = [name for name in ("MLFLOW_TRACKING_URI", *mlmodel_edges.TRACKING_LOGIN) if not environment.get(name)]
    if missing:
        raise CheckFailed(f"the model sets cannot be read from the registry: these variables are not set: {', '.join(missing)}")
    if not mlmodel_edges.registry_address_is_valid(environment["MLFLOW_TRACKING_URI"]):
        raise CheckFailed(
            "the model sets cannot be read: MLFLOW_TRACKING_URI must be http://<private IPv4 address>:5100, with a 10., 172.16 to 172.31 or 192.168. address"
        )
    login = base64.b64encode(f"{environment[mlmodel_edges.TRACKING_LOGIN[0]]}:{environment[mlmodel_edges.TRACKING_LOGIN[1]]}".encode()).decode()
    registry = mlmodel_edges.Client(client.send, math.inf)  # the budget is enforced by ``send``
    try:
        sets = mlmodel_edges.existing_models(registry, environment["MLFLOW_TRACKING_URI"], {"Authorization": f"Basic {login}"})
    except mlmodel_edges.StepFailed as error:
        raise CheckFailed(f"the model sets cannot be read from the registry: {error}") from None
    tables = mlmodel_edges.model_sets()
    return {name: mlmodel_edges.table_fqn(tables[key]) for name, key in sets.items()}


def read_models(client: Client, api: str, environment: Mapping[str, str]) -> list[dict[str, Any]]:
    """Each contract model that the registry holds, with its upstream edges and the one from the table of its own set. A registered model that the catalog
    lacks is listed with ``in_catalog`` false and fails its rule."""
    service = mlmodel_edges.MODEL_SERVICE
    held = {str(item.get("name")) for item in client.pages(f"{api}/v1/mlmodels?service={urllib.parse.quote(service, safe='')}", "the registered models")}
    own = model_tables(client, environment)
    models = []
    for name in mlmodel_edges.registered_models():
        if name not in own:
            continue
        entry: dict[str, Any] = {
            "name": name,
            "fqn": f"{service}.{name}",
            "expected_table": own[name],
            "in_catalog": name in held,
            "upstream": [],
            "feature_edges": [],
        }
        if name in held:
            up, _ = lineage(client, api, "mlmodel", f"{service}.{name}", 0)
            entry.update(upstream=up, feature_edges=[fqn for fqn in up if fqn == own[name]])
        models.append(entry)
    return models


def judge(result: Mapping[str, Any]) -> list[dict[str, str]]:
    """The verdict of every rule, in a fixed order."""
    rules: list[dict[str, str]] = []

    def add(rule: str, passed: bool, detail: str) -> None:
        rules.append({"rule": rule, "verdict": "pass" if passed else "fail", "detail": detail})

    for layer in LAYERS:
        data = result["layers"][layer]
        add(f"tables_listed:{layer}", data["tables_listed"] > 0, f"{data['tables_listed']} tables listed in {data['database']}")
        found = data["with_valid_edge"]
        what = "a downstream edge to a silver table that reads it" if layer == "bronze" else "an upstream edge from a table it reads"
        add(f"upstream_edge:{layer}", found > 0, f"{found} of {len(data['sampled'])} sampled tables have {what}")
    add("pipelines_exist", result["pipelines"]["total"] > 0, f"{result['pipelines']['total']} pipelines")
    for model in result["models"]:
        add(
            f"model_feature_edge:{model['name']}",
            bool(model["feature_edges"]),
            f"{len(model['feature_edges'])} edges into {model['fqn']} from its own feature set table {model['expected_table']}"
            if model["in_catalog"]
            else f"the registry holds the model but the catalog has no MlModel {model['fqn']}",
        )
    return rules


def summary(result: Mapping[str, Any], key: str | None) -> dict[str, Any]:
    layers = result.get("layers", {})
    models = result.get("models", [])
    return {
        "check": "openmetadata_lineage",
        "passed": result["passed"],
        "failed": [item["rule"] for item in result["rules"] if item["verdict"] == "fail"],
        "features_run": result["features_run"],
        "tables": {layer: data["tables_listed"] for layer, data in layers.items()},
        "with_edge": {layer: data["with_valid_edge"] for layer, data in layers.items()},
        "pipelines": result.get("pipelines", {}).get("total", 0),
        "models": len(models),
        "models_with_edge": sum(1 for model in models if model["feature_edges"]),
        "report_key": key,
    }


# Once the PUT is sent, a write that gets no readable answer in time has an unknown outcome: the store may hold the report. A refusal and a request that was
# never sent have a known one.
UNCONFIRMED = "unconfirmed"


def write_report(s3: Any, bucket: str, key: str, result: Mapping[str, Any]) -> str | None:
    """Put the report. Returns None when it is written, else the reason, which names an exception class or an error code and holds no text of the answer."""
    if s3 is None or not bucket:
        return "no S3 client or no DATA_BUCKET_NAME"
    body = json.dumps(result, indent=2, sort_keys=True).encode()
    try:
        answer = bounded(
            lambda: s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json", **data_key.put_arguments()), REPORT_SECONDS, "report_write"
        )
        mapping(answer)
    except data_key.DataKeyError as error:
        return type(error).__name__
    except CheckFailed:
        return f"{UNCONFIRMED}: the write got no answer within {REPORT_SECONDS:g} seconds, so a report may or may not exist"
    except Exception as error:
        if refused(error):
            return error_code(error)
        return f"{UNCONFIRMED}: the write ended with {error_code(error)}, so a report may or may not exist"
    return None


def run(
    api: str,
    token: str,
    environment: Mapping[str, str],
    http: TimedHttp = http_request,
    s3: Any = None,
    layers: Mapping[str, str] | None = None,
) -> int:
    """The check against the catalog at ``api`` for the chain of ``FEATURES_RUN``. ``layers`` maps silver, gold and features to the chain's run IDs."""
    import sys

    features_run = environment.get("FEATURES_RUN", "")
    bucket = environment.get("DATA_BUCKET_NAME", "")
    client = Client(http, {"Authorization": f"Bearer {token}", "Accept": "application/json"}, time.monotonic() + DEADLINE_SECONDS)
    result: dict[str, Any] = {
        "schema": SCHEMA_VERSION,
        "checked_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "features_run": features_run,
        "chain_runs": dict(layers or {}),
        "layers": {},
        "pipelines": {},
        "models": [],
    }
    try:
        published = published_inputs(client, s3, bucket, layers or {})
        for layer in LAYERS:
            result["layers"][layer] = read_layer(client, api, layer, published)
        result["pipelines"] = read_pipelines(client, api)
        result["models"] = read_models(client, api, environment)
        client.remaining()
        result["rules"] = judge(result)
    except CheckFailed as error:
        result["error"] = str(error)
        result["rules"] = [{"rule": error.rule, "verdict": "fail", "detail": str(error)}]
    result["requests"] = client.requests
    result["passed"] = all(item["verdict"] == "pass" for item in result["rules"])
    key = REPORT_KEY.format(run=features_run)
    refusal = write_report(s3, bucket, key, result)
    failed = [item["rule"] for item in result["rules"] if item["verdict"] == "fail"]
    if refusal is not None:
        failed.append("report_write")
        outcome = "is unconfirmed" if refusal.startswith(UNCONFIRMED) else "was not written"
        sys.stderr.write(f"openmetadata_lineage_check: report_write: the report {key} {outcome} ({refusal})\n")
    line = summary(result, key if refusal is None else None)
    line["failed"] = failed
    line["passed"] = not failed
    sys.stdout.write(json.dumps(line, sort_keys=True, separators=(",", ":")) + "\n")
    for item in result["rules"]:
        if item["verdict"] == "fail":
            sys.stderr.write(f"openmetadata_lineage_check: {item['rule']}: {item['detail']}\n")
    return 1 if failed else 0
