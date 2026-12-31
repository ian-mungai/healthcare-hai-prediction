"""Read the lineage of one chain run back from the persistent OpenMetadata catalog and decide by explicit rules whether native ingestion resolved it.

Runs in the ingestion image as the last source of ``openmetadata_host_ingest`` (``lineage_check``), after ``mlmodel_edges``. An HTTP success from the lineage
receiver proves nothing, so this step asks the catalog what it holds. It only reads: every request is a GET, so a retry has no effect.

What is read, through the catalog API with the ingestion bot token (``OM_INGESTION_TOKEN``, held in memory, never printed or written):

- each layer database of the Glue mirror (``bronze``, ``silver``, ``gold``, ``features``; the names come from ``config/lakehouse/athena_mirror.json`` and
  ``config/metadata/ingestion/glue.json`` through ``orchestration.ecs_lineage.connector``): the tables listed;
- a bounded sample of tables per layer (``SAMPLE_LIMIT``): the tables the chain run published that read other tables, from the run's ``table_inputs.json`` under
  ``metadata/dbt/<layer>/<run>/``, or the table listing when that record cannot be read. The lineage of each sampled table, one level up and one level down;
- the Glue mirror record of each layer run of the chain, which the run's upload copies to ``mirror.json`` in the same folder: how the registration of each table
  that the run published ended. The Glue connector lists what the mirror registered;
- the mirror record of each model set that belongs to the features run. A set publishes its one table in a features run of its own, whose name comes from the
  base run (``orchestration.training_contract.model_features_run_id``);
- every pipeline of every pipeline service (the Airflow lineage events create them);
- every registered model of the model contract that the catalog holds as an MlModel of the MLflow service: its upstream edges.

The rules (a rule that fails fails the task by its name):

- ``tables_listed:<layer>``: the layer database lists at least one table;
- ``mirror_registered:<layer>`` (silver, gold and features): the mirror record of the chain's run is there, says that every table was registered and names
  every table of the run's inputs record. A failed mirror leaves the publish committed, so without this rule the catalog could show the registrations of an
  earlier run. The inputs record is copied best effort, and a carried silver run records no table: the names are not compared then, and the rule says so;
- ``mirror_registered:<model set>`` (``mirror_registered:elastic_net``): the same for the one table of a set that has run. A set without any object under its
  run's folder has not published and gets no rule. A set may publish while this check runs, after the connector read Glue, so no rule asks the catalog
  listing for its table;
- ``published_in_catalog:<layer>``: the layer database lists every table that the run published, by its mirror and inputs records (bronze: every table that the
  silver run read). Two kinds of names are left out on purpose and fail neither rule: every name while ``config/lakehouse/athena_mirror.json`` switches the
  mirror off, and a bronze table of ``config/lakehouse/bronze_leaving_scope.json``;
- ``upstream_edge:<layer>``: at least one sampled table has an upstream edge from a table it reads. Where the run record lists the table, the
  edge must come from one of its inputs (a table listed with no input has no counted edge); otherwise any upstream edge counts.
  Bronze is the exception the design makes: bronze tables read only raw S3 files,
  which the catalog does not resolve (``orchestration/ecs_lineage.py``), so the edge of a bronze table is the one to silver. Its rule asks for a
  downstream edge to a table of the silver schema (to one of the silver tables that the silver run record says read it, where the record names them).
  The report's ``silver_in_use`` names the run whose silver tables are in use. A carried silver run records no table and an inputs record can be missing, so
  the carry record then says whether the run was carried and from which run, or built the tables itself. The inputs of the run in use decide which bronze
  tables are sampled, which edges count and which bronze tables the catalog must list. When a run built the tables and its inputs record cannot be read, one
  line says so and any edge to silver counts. When no record says whose tables are in use, one line says why, no edge counts and this rule fails;
- ``silver_carry``: the carry records of the silver runs form a loop or name more than ``CARRY_STEPS`` carried runs in a row. No other rule is judged then;
- ``pipelines_exist``: the catalog lists at least one pipeline;
- ``model_feature_edge:<model>``: the model has an upstream edge from the table of its own model set, which the registry's newest version tags name
  (``openmetadata_mlmodel_edges.existing_models``, read with the registry login of the task, whose address must pass ``registry_address_is_valid``). Every model
  the registry holds is judged: one that the catalog has no MlModel of fails its rule. No registered model yet is reported and is not a failure;
- ``model_sets``: the features run is not a base run, so no model set belongs to it. No other rule is judged then;
- ``catalog_read`` and ``deadline``: a request failed, timed out or answered unexpectedly, or the check passed its deadline, also while its last request
  was running. Each request gets the budget that remains as its total time, to the last byte of its body. No other rule is judged then.

An inputs record is judged by the job lineage's own function (``ecs_lineage.table_inputs``), so the check uses no record that the job lineage refuses. The
tables it may name are those of the run's declaration: for gold and features the files of the code in use, for a silver run the run manifest of the staged code
that its launch claim bound, also for the runs that a carried run leads to. A record that cannot be used, or whose run has no proved declaration, fails no rule
by itself: it is copied best effort and another record can give the tables. Each one is named with its reason on one line and in ``unusable_inputs`` of the
report, also when the check passes. No object over ``ecs_lineage.EVIDENCE_BYTES`` is used.

The full result is written as JSON to ``lakehouse/metadata_checks/lineage/<features run>/report.json`` in the data bucket, which the project user can read, and
a one-line JSON summary goes to standard output. A refused write is the rule ``report_write``. Exit codes: 0 every rule passed and the report is written, 1 a
rule failed or the report write was refused or unconfirmed. Output names tables, models and status codes, never the token.
"""

from __future__ import annotations

import base64
import json
import sys
import threading
import time
import urllib.parse
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from functools import partial
from typing import Any, Protocol

from orchestration import ecs_lineage, training_contract
from scripts import data_key, s3_listing
from scripts.infrastructure import openmetadata_bootstrap as bootstrap
from scripts.infrastructure import openmetadata_chain as chain
from scripts.infrastructure import openmetadata_mlmodel_edges as mlmodel_edges
from scripts.infrastructure.aws_answers import error_code, mapping, refused
from scripts.infrastructure.openmetadata_raw_files import TIMEOUT_SECONDS, WriteFailed
from scripts.lakehouse import silver_carry

LAYERS = ("bronze", "silver", "gold", "features")
RUN_LAYERS = ("silver", "gold", "features")  # the layers whose runs the chain records
LINE_SHOWN = 4000  # the most characters of one line for the operator
SAMPLE_LIMIT = 25  # sampled tables per layer
PAGE_LIMIT = 1000  # the largest page of the catalog's lists
DEADLINE_SECONDS = 300.0  # the whole check: at most about 140 requests of at most 20 seconds each, and a typical answer takes milliseconds
REPORT_KEY = "lakehouse/metadata_checks/lineage/{run}/report.json"  # readable by the project user (lakehouse/*), the one prefix the task role may write
MIRROR_KEY = "metadata/dbt/{layer}/{run}/mirror.json"  # the copy of a layer run's mirror record (scripts/lakehouse/layer_run.py upload_mirror_record)
RUN_FOLDER = "metadata/dbt/{layer}/{run}/"  # what the upload of a layer run copies for the catalog
CARRY_KEY = "lakehouse/layer_runs/silver/{run}/" + silver_carry.RECORD
CARRY_STEPS = 100  # the most carried runs in a row that are followed to the run whose silver tables are in use
UNREAD_KINDS = {"AccessDenied": "denied", "403": "denied", "NoSuchKey": "missing", "404": "missing"}
MIRRORED = ("ok", "unchanged")  # the statuses of a mirror that registered every table
REGISTERED = frozenset({"created", "updated", "unchanged"})  # the outcomes of a registration that stands (glue_mirror.register)
NOT_COMPARED = "every table it names was registered; the run's inputs record names no published table to compare"
LEFT_BRONZE_FILE = "config/lakehouse/bronze_leaving_scope.json"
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
        """Every item of a catalog list, by the shared rules of a whole list (``openmetadata_bootstrap.whole_list``)."""

        def page_at(cursor: str) -> Any:
            status, page = self.get(f"{url}{'&' if '?' in url else '?'}limit={PAGE_LIMIT}{cursor}")
            if status != 200:
                raise CheckFailed(f"the catalog answered HTTP {status} when {what} were listed")
            return page

        try:
            return bootstrap.whole_list(page_at, f"the list of {what}")
        except bootstrap.ListFailed as error:
            raise CheckFailed(str(error)) from None


def layer_database(layer: str) -> str:
    """The catalog name of a layer's database schema, as the Glue connector creates it."""
    found = ecs_lineage.connector()
    return f"{found.service}.{found.database}.{found.schemas[layer]}"


def table_name(layer: str, table: str) -> str:
    return ecs_lineage.connector_fqn(ecs_lineage.dataset(layer, table))


class Unread(Exception):
    """An object cannot be read. The text is the error code of the answer or the class of another failure."""


class Undeclared(ValueError):
    """The declaration of a run is not proved, so nothing says which tables its inputs record may name. The text is the reason."""


class Records(ecs_lineage.S3Evidence):
    """The evidence reader of the job lineage, for the records that this check judges: one that is missing, denied or unread is ``Unread`` by its code."""

    def stored(self, key: str) -> bytes:
        try:
            found = super().stored(key)
        except ecs_lineage.EvidenceUnavailable as error:
            raise Unread(str(error).removeprefix(f"{key}: ")) from None
        if found is None:
            raise Unread("NoSuchKey")
        return found


def claimed_digest(evidence: ecs_lineage.S3Evidence, run: str) -> str:
    """The code digest that the launch claim of a silver run bound."""
    try:
        return str(chain.silver_claim(evidence.client, evidence.bucket, run)[1])
    except chain.ChainError as error:
        raise ecs_lineage.LineageRefused(str(error)) from None


def declaration(client: Client, evidence: ecs_lineage.S3Evidence, layer: str, run_id: str, silver_digest: str | None) -> Callable[[], Mapping[str, Any]]:
    """How the declaration of one layer run is read: a silver run's from the run manifest of the staged code its launch claim bound, within the check's budget,
    and that of a run of another layer from files (the recorded limit of ``orchestration/ecs_lineage.py``)."""
    if layer != "silver":
        return lambda: ecs_lineage.declared_lineage(layer)

    def manifest() -> Mapping[str, Any]:
        if silver_digest is None or not ecs_lineage.DIGEST.fullmatch(silver_digest):
            raise ecs_lineage.LineageRefused(f"the silver launch claim of run {run_id} names no code digest, so its staged code is not known")
        return client.run(lambda: ecs_lineage.manifest_declared(evidence, run_id, silver_digest))

    return manifest


Reads = dict[str, list[tuple[str, str]]]  # each table of a run with the (layer, table) pairs that its model reads


def run_inputs(client: Client, s3: Any, bucket: str, layer: str, run: str, silver_digest: str | None) -> Reads:
    """The tables that the ``table_inputs.json`` of a run names, by the rules of the job lineage (``ecs_lineage.table_inputs``) and against the declaration of
    that run. The digest of a silver run's code is ``silver_digest`` or, without one, that of its own launch claim, which this task may read for every silver
    run. Raises ``Unread`` for a record that cannot be read, ``Undeclared`` for a run whose declaration is not proved and ``LineageRefused`` for a record that
    the job lineage refuses too."""
    evidence = ecs_lineage.S3Evidence(s3, bucket)

    def declared() -> Mapping[str, Any]:
        try:
            digest = claimed_digest(evidence, run) if layer == "silver" and silver_digest is None else silver_digest
            return declaration(client, evidence, layer, run, digest)()
        except (ecs_lineage.LineageRefused, ecs_lineage.EvidenceUnavailable) as error:
            raise Undeclared(str(error)) from None

    tables = client.run(lambda: ecs_lineage.table_inputs(Records(s3, bucket), layer, run, declared))
    layers = {database: name for name, database in ecs_lineage.connector().schemas.items()}
    return {table: [(layers[database], name) for _, database, name in (item["name"].split(".") for item in reads)] for table, reads in tables.items()}


def say(text: str) -> None:
    """One line for the operator, at most ``LINE_SHOWN`` characters with its prefix and its line end. Text of a record or of the catalog can hold line breaks
    and control characters, so each of them becomes a space."""
    plain = " ".join("".join(mark if mark.isprintable() else " " for mark in text).split())
    sys.stderr.write(f"openmetadata_lineage_check: {plain}"[: LINE_SHOWN - 1] + "\n")


def read_problem(error: Exception) -> str:
    """Why a record of a run cannot be used: it is missing, denied or unread, its run has no proved declaration, or it was read and is invalid."""
    if isinstance(error, Undeclared):
        return f"the declaration of its run is not proved ({error})"
    return f"{UNREAD_KINDS.get(str(error), 'unread')} ({error})" if isinstance(error, Unread) else f"invalid ({error})"


def read_inputs(client: Client, s3: Any, bucket: str, layer: str, run: str, silver_digest: str | None, unusable: dict[str, str]) -> tuple[Reads | None, str]:
    """``run_inputs``, or None and the reason when the record cannot be used. An empty answer is a proven one: the run recorded that it published no table.
    The reason is also kept in ``unusable`` under the layer and the run, because another record can give the tables and the check can still pass."""
    try:
        return run_inputs(client, s3, bucket, layer, run, silver_digest), ""
    except (Unread, ValueError) as error:
        problem = unusable[f"{layer} {run}"] = read_problem(error)
        return None, problem


def carried_from(record: bytes, run: str) -> str | None:
    """The run that the carry record of ``run`` names as its source, or None for a built run. Raises ``CarryError`` for another record."""
    try:
        found, _ = silver_carry.parse_record(record)
    except RecursionError:
        raise silver_carry.CarryError("it is nested too deeply") from None
    if found["run_id"] != run:
        raise silver_carry.CarryError("it is the record of another run")
    return str(found["source_run"]) if found["shape"] == silver_carry.CARRIED else None


def silver_in_use(
    client: Client, s3: Any, bucket: str, run: str, reads: Reads | None, problem: str, unusable: dict[str, str]
) -> tuple[Reads | None, dict[str, str | None]]:
    """What the silver tables in use read, and the run that wrote them. ``reads`` and ``problem`` are what ``read_inputs`` gave for ``run``.

    A run that recorded tables wrote them. Otherwise its carry record is followed to its source, which can be carried too, or says that the run built its
    tables. Three answers: the tables with their run; None with the run when its inputs record cannot be used, so what its tables read is not known; no table
    without a run when no record says whose tables are in use. ``problem`` of the answer gives the reason. A loop, or more than ``CARRY_STEPS`` carried runs in
    a row, raises ``CheckFailed`` by ``silver_carry``."""
    followed = [run]
    while not reads:
        current = followed[-1]
        inputs = f"the inputs record of {current} is {problem}" if reads is None else f"the inputs record of {current} names no table"
        try:
            source = carried_from(client.run(partial(Records(s3, bucket).stored, CARRY_KEY.format(run=current))), current)
        except (Unread, silver_carry.CarryError, ecs_lineage.LineageRefused) as error:
            return {}, {"run": None, "problem": f"{inputs} and its carry record is {read_problem(error)}"}
        if source is None and reads is None:
            return None, {"run": current, "problem": inputs}
        if source is None:
            return {}, {"run": None, "problem": f"{inputs} and its carry record says that it built them"}
        if source in followed:
            raise CheckFailed(f"the carry records of the silver runs name {source} twice, so they lead to no built run", "silver_carry")
        if len(followed) > CARRY_STEPS:
            raise CheckFailed(f"more than {CARRY_STEPS} silver runs in a row are carried, from {run} on", "silver_carry")
        followed.append(source)
        reads, problem = read_inputs(client, s3, bucket, "silver", source, None, unusable)
    return reads, {"run": followed[-1], "problem": ""}


def mirror_is_on() -> bool:
    """Whether the publishes register their tables in Glue at all (``config/lakehouse/athena_mirror.json``)."""
    return json.loads((ecs_lineage.ROOT / ecs_lineage.MIRROR_FILE).read_text())["enabled"] is True


def mirror_problem(record: Any, run: str, expected: Iterable[str]) -> str:
    """Why a mirror record does not prove that ``run`` registered each of its tables, the ``expected`` ones included, or ``""``."""
    if not isinstance(record, dict) or record.get("run_id") != run:
        return "it is not the mirror record of this run"
    if record.get("status") not in MIRRORED:
        return f"the mirror ended {str(record.get('status'))[:40]}: {str(record.get('reason', 'no reason recorded'))[:300]}"
    tables = record.get("tables")
    if not isinstance(tables, dict) or not tables:
        return "it names no table"
    failed = sorted(name for name, outcome in tables.items() if not isinstance(outcome, str) or outcome not in REGISTERED)
    if failed:
        return f"{len(failed)} tables were not registered: {', '.join(failed[:MISSING_SHOWN])}"
    absent = sorted(set(expected) - set(tables))
    return f"it has no outcome for {len(absent)} published tables: {', '.join(absent[:MISSING_SHOWN])}" if absent else ""


def read_mirror(client: Client, s3: Any, bucket: str, layer: str, run: str, expected: Iterable[str]) -> dict[str, Any]:
    """The mirror record of one layer run: its key, why it does not prove the registrations of the ``expected`` tables (empty when it does), the tables it
    names and whether there were ``expected`` names to compare."""
    compared = bool(expected)
    if s3 is None:
        return {"key": None, "problem": "the check has no S3 client", "tables": [], "names_compared": compared}
    key = MIRROR_KEY.format(layer=layer, run=run)
    try:
        record = client.run(partial(Records(s3, bucket).read, key))
    except (Unread, ecs_lineage.LineageRefused) as error:
        return {"key": key, "problem": f"it cannot be read: {error_name(error)}", "tables": [], "names_compared": compared}
    tables = record.get("tables") if isinstance(record, dict) and record.get("run_id") == run else None
    return {
        "key": key,
        "problem": mirror_problem(record, run, expected),
        "tables": sorted(tables) if isinstance(tables, dict) else [],
        "names_compared": compared,
    }


def error_name(error: Exception) -> str:
    """The code of an S3 answer, the reason of a refused record, or the class of another failure."""
    return str(error) if isinstance(error, (Unread, ecs_lineage.LineageRefused)) else error_code(error)


def read_sets(client: Client, s3: Any, bucket: str, base_run: str) -> list[dict[str, Any]]:
    """The mirror record of each model set that ran for the features run ``base_run``, judged for the set's one table. The run's folder is listed first,
    because a set that has not run and a set whose mirror record is missing both answer the read of the record with no such key."""
    tables = mlmodel_edges.model_sets()
    try:
        runs = {name: training_contract.model_features_run_id(base_run, name) for name in tables}
    except ValueError as error:
        raise CheckFailed(f"the features run has no model sets: {error}", "model_sets") from None
    found = []
    for name, table in tables.items():
        run = runs[name]
        entry: dict[str, Any] = {"set": name, "label": training_contract.model_label(name), "slug": training_contract.MODEL_NAMES[name], "run": run}
        folder = RUN_FOLDER.format(layer="features", run=run)
        try:
            page = mapping(client.run(partial(s3.list_objects_v2, Bucket=bucket, Prefix=folder, MaxKeys=1)))
            following = s3_listing.following(page, s3_listing.OBJECTS)
            if not page.get("Contents") and following is not None:
                raise s3_listing.IncompleteListing("an empty page is not the last one")
        except CheckFailed:
            raise
        except Exception as error:
            found.append({**entry, "published": None, "key": folder, "problem": f"the folder cannot be listed: {error_name(error)}"})
            continue
        if not page.get("Contents"):
            found.append({**entry, "published": False, "key": None, "problem": ""})
            continue
        mirror = read_mirror(client, s3, bucket, "features", run, [table])
        found.append({**entry, "published": True, "key": mirror["key"], "problem": mirror["problem"]})
    return found


def published_names(layer: str, published: Mapping[str, Mapping[str, list[tuple[str, str]]]], mirrored: list[str]) -> set[str]:
    """The tables of a layer that the catalog must list: what the run published, or for bronze what the silver run read, without the names that the project
    leaves out on purpose."""
    if not mirror_is_on():
        return set()
    if layer == "bronze":
        left = {item["table"] for item in json.loads((ecs_lineage.ROOT / LEFT_BRONZE_FILE).read_text())["tables"]}
        return {table for reads in published.get("silver", {}).values() for source, table in reads if source == "bronze"} - left
    return {*published.get(layer, {}), *mirrored}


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


def read_layer(
    client: Client, api: str, layer: str, published: Mapping[str, Mapping[str, list[tuple[str, str]]]], mirror: Mapping[str, Any] | None
) -> dict[str, Any]:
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
    wanted_names = published_names(layer, published, mirror["tables"] if mirror else [])
    missing = sorted(wanted_names - names)
    return {
        "database": database,
        "tables_listed": len(listed),
        "sample_source": source,
        "edge_direction": "downstream" if layer == "bronze" else "upstream",
        "sampled": sample,
        "with_upstream": sum(1 for item in sample if item["upstream"]),
        "with_downstream": sum(1 for item in sample if item["downstream"]),
        "with_valid_edge": sum(1 for item in sample if item["valid_edges"]),
        "published_count": len(wanted_names),
        "missing_count": len(missing),
        "published_not_in_catalog": missing[:MISSING_SHOWN],
        "mirror": None if mirror is None else {name: mirror[name] for name in ("key", "problem", "names_compared")},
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
    registry = mlmodel_edges.Client(client.send)  # the budget is enforced by ``send``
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
        if data["mirror"] is not None:
            problem = data["mirror"]["problem"]
            passed = "every table was registered" if data["mirror"]["names_compared"] else NOT_COMPARED
            add(f"mirror_registered:{layer}", not problem, f"{data['mirror']['key']}: {problem or passed}")
        absent = data["published_not_in_catalog"]
        add(
            f"published_in_catalog:{layer}",
            not absent,
            f"{data['missing_count']} of {data['published_count']} published tables are not in {data['database']}{': ' if absent else ''}{', '.join(absent)}",
        )
        found = data["with_valid_edge"]
        what = "a downstream edge to a silver table that reads it" if layer == "bronze" else "an upstream edge from a table it reads"
        add(f"upstream_edge:{layer}", found > 0, f"{found} of {len(data['sampled'])} sampled tables have {what}")
    for item in result["model_sets"]:
        if item["published"] is not False:
            detail = f"the model set {item['label']}: {item['key']}: {item['problem'] or 'its table was registered'}"
            add(f"mirror_registered:{item['slug']}", not item["problem"], detail)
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


def run(api: str, token: str, environment: Mapping[str, str], http: TimedHttp, s3: Any, layers: Mapping[str, str], silver_digest: str | None = None) -> int:
    """The check against the catalog at ``api`` for the chain of ``FEATURES_RUN``. ``layers`` maps silver, gold and features to the chain's run IDs and
    ``silver_digest`` is the code digest that the silver run's launch claim bound, when the caller has read it."""
    features_run = environment.get("FEATURES_RUN", "")
    bucket = environment.get("DATA_BUCKET_NAME", "")
    client = Client(http, {"Authorization": f"Bearer {token}", "Accept": "application/json"}, time.monotonic() + DEADLINE_SECONDS)
    unusable: dict[str, str] = {}
    result: dict[str, Any] = {
        "schema": SCHEMA_VERSION,
        "checked_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "features_run": features_run,
        "chain_runs": dict(layers),
        "unusable_inputs": unusable,
        "layers": {},
        "model_sets": [],
        "pipelines": {},
        "models": [],
    }
    try:
        recorded = {layer: read_inputs(client, s3, bucket, layer, layers[layer], silver_digest, unusable) for layer in RUN_LAYERS}
        published = {layer: reads for layer, (reads, _) in recorded.items() if reads is not None}
        in_use, result["silver_in_use"] = silver_in_use(client, s3, bucket, layers["silver"], *recorded["silver"], unusable)
        read_by_silver = {layer: reads for layer, reads in {**published, "silver": in_use}.items() if reads is not None}
        if problem := result["silver_in_use"]["problem"]:
            unknown = "what the silver tables in use read" if in_use is None else "the silver run whose tables are in use"
            say(f"{unknown} is not known for {layers['silver']}: {problem}")
        judged = RUN_LAYERS if mirror_is_on() else ()
        for layer in LAYERS:
            mirror = read_mirror(client, s3, bucket, layer, layers[layer], published.get(layer, {})) if layer in judged else None
            result["layers"][layer] = read_layer(client, api, layer, read_by_silver if layer == "bronze" else published, mirror)
        if judged and s3 is not None:
            result["model_sets"] = read_sets(client, s3, bucket, layers["features"])
        result["pipelines"] = read_pipelines(client, api)
        result["models"] = read_models(client, api, environment)
        client.remaining()
        result["rules"] = judge(result)
    except CheckFailed as error:
        result["error"] = str(error)
        result["rules"] = [{"rule": error.rule, "verdict": "fail", "detail": str(error)}]
    for name, problem in unusable.items():
        say(f"the inputs record of {name} cannot be used: {problem}")
    result["requests"] = client.requests
    result["passed"] = all(item["verdict"] == "pass" for item in result["rules"])
    key = REPORT_KEY.format(run=features_run)
    refusal = write_report(s3, bucket, key, result)
    failed = [item["rule"] for item in result["rules"] if item["verdict"] == "fail"]
    if refusal is not None:
        failed.append("report_write")
        outcome = "is unconfirmed" if refusal.startswith(UNCONFIRMED) else "was not written"
        say(f"report_write: the report {key} {outcome} ({refusal})")
    line = summary(result, key if refusal is None else None)
    line["failed"] = failed
    line["passed"] = not failed
    sys.stdout.write(json.dumps(line, sort_keys=True, separators=(",", ":")) + "\n")
    for item in result["rules"]:
        if item["verdict"] == "fail":
            say(f"{item['rule']}: {item['detail']}")
    return 1 if failed else 0
