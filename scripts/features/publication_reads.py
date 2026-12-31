"""Read the features publication consistently: pick the committed row, verify every table head, open the catalog (design p3c sections 3.3 and 3.5).

The Feast offline store reads the current ``main`` of a table when it loads it (design fact F1), and a publisher can move ``main`` of some tables (one
compare-and-swap commit each) and stop before it writes its ``publish_runs`` row. So an unchanged ``publish_runs`` head does not prove that the tables
match it. Every reader of the features namespace (``feast_job``, ``historical``) selects one row R, loads each table R names fresh from the catalog and
requires its ``main`` snapshot to equal R's, before it reads and again after it has fully consumed its result (``consistent_read``). ``main`` only moves
forward, so equal heads before and after mean every table stayed at R during the read.

This module imports neither Feast nor PyIceberg at load time (``open_catalog`` imports PyIceberg when it is called), so the host checks run in ``.venv``.
It records and raises names, counts, hashes and snapshot IDs only, never row values, tokens or secrets.
"""

from __future__ import annotations

import contextlib
import hashlib
import http.client
import importlib
import json
import os
import re
import shutil
import sys
import tempfile
import time
import urllib.parse
from collections.abc import Callable, Iterator, Mapping, MutableMapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from orchestration.training_contract import RUN_ID as RUN_ID_PATTERN
from orchestration.training_contract import STORED_RUN as STORED_RUN_PATTERN
from scripts.features import retired_publications

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = REPO_ROOT / "data_contracts/features/feature_schema.json"
DEPLOYMENT_PATH = Path("/workspace/infra/deployment.auto.tfvars.json")

CATALOG_NAME = "hai"
WAREHOUSE = "hai_lakehouse"
RUNS_TABLE = "publish_runs"
ACCESS_DELEGATION_PROPERTY = "header.X-Iceberg-Access-Delegation"
SPINE_TABLE = "int_hospital_spine"
MODES = ("publish_fixture", "real")
NAMESPACES = {"publish_fixture": "features_e2e", "real": "features"}
CATALOG_TYPES = {"publish_fixture": "sql", "real": "rest"}
MODE_OF_NAMESPACE = {namespace: mode for mode, namespace in NAMESPACES.items()}
POLARIS_ENDPOINT = "http://polaris:8181/api/catalog"
OAUTH_PATH = "/v1/oauth/tokens"
READER_ROLE = "lakehouse_reader"
TOKEN_TIMEOUT_SECONDS = 10.0
TOKEN_ATTEMPTS = 2
S3_PROXY = "http://hai-egress:3128"
S3_CONNECT_TIMEOUT = 5
S3_REQUEST_TIMEOUT = 30
RUN_ID = re.compile(RUN_ID_PATTERN)
# The run IDs that a stored row names, the stamp form of before the run ID redesign too: a reader of rows takes ``STORED_RUN``, a request takes ``RUN_ID``.
STORED_RUN = re.compile(STORED_RUN_PATTERN)
IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
REGION = re.compile(r"[a-z]{2}(-[a-z]+)+-[0-9]")
BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
DATA_BUCKET_VARIABLE = "DATA_BUCKET_NAME"
VARIABLE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\$([A-Za-z_][A-Za-z0-9_]*)")
# The S3 registry objects a Feast job may write (design 6.5 and section 7 item 4): one for the real registry, one for the probe.
REGISTRY_KEYS = {"apply": "lakehouse/feast/registry.pb", "materialize": "lakehouse/feast/registry.pb", "probe": "lakehouse/feast_e2e/registry.pb"}
# Iceberg type of each schema file type (the file names the SQL type the dbt contract uses).
ICEBERG_TYPES = {"varchar": "string", "double": "double", "bigint": "long", "boolean": "boolean", "timestamp with time zone": "timestamptz"}
FEAST_TYPES = ("Float64", "Int64", "String", "Bool")
LISTED_MAX = 5


class ReadError(RuntimeError):
    """A read is refused or fails; the message carries names, counts and snapshot IDs, never row values or credentials."""


class Scan(Protocol):
    def to_arrow(self) -> Any: ...


class IcebergTable(Protocol):
    def snapshot_by_name(self, name: str) -> Any: ...

    def snapshot_by_id(self, snapshot_id: int) -> Any: ...

    def scan(self, *, selected_fields: tuple[str, ...], snapshot_id: int | None = None) -> Scan: ...

    def schema(self) -> Any: ...

    def schemas(self) -> Mapping[int, Any]: ...


class IcebergCatalog(Protocol):
    def load_table(self, identifier: str) -> IcebergTable: ...


@dataclass(frozen=True)
class Publication:
    """One committed features set R: the ``publish_runs`` row and the snapshot ID of ``main`` that it names for each table.

    ``base_run`` is the base run a model set run read; it is None for a base run, the single path and any row written before the column existed."""

    namespace: str
    run_id: str
    committed_at: str
    snapshot_set: Mapping[str, int]
    base_run: str | None = None

    @property
    def snapshot_set_sha256(self) -> str:
        return hashlib.sha256(json.dumps(dict(sorted(self.snapshot_set.items())), separators=(",", ":")).encode()).hexdigest()


def listed(items: Sequence[str]) -> str:
    """At most five names or messages, then the count of the rest."""
    shown = "; ".join(items[:LISTED_MAX])
    return shown if len(items) <= LISTED_MAX else f"{shown}; and {len(items) - LISTED_MAX} more"


class RunsTableAbsent(ReadError):
    """The catalog answers that the namespace exists and that its runs table does not."""


def table_is_absent(catalog: Any, namespace: str, error: Exception) -> bool:
    """True when ``error`` is PyIceberg's answer that a table does not exist and the catalog then answers for the namespace. PyIceberg turns every HTTP 404
    of a table load into this error, also for an absent namespace or a wrong address, so the error alone proves nothing."""
    if (type(error).__module__, type(error).__name__) != ("pyiceberg.exceptions", "NoSuchTableError"):
        return False
    try:
        catalog.load_namespace_properties(namespace)
    except Exception:
        return False
    return True


def load_table(catalog: IcebergCatalog, namespace: str, name: str) -> IcebergTable:
    """Load a table fresh from the catalog; any failure names the table and the error type, not its text. An absent runs table is ``RunsTableAbsent``."""
    try:
        return catalog.load_table(f"{namespace}.{name}")
    except Exception as error:
        kind = RunsTableAbsent if name == RUNS_TABLE and table_is_absent(catalog, namespace, error) else ReadError
        raise kind(f"{namespace}.{name} cannot be loaded from the catalog ({type(error).__name__})") from None


def as_utc(value: Any) -> datetime:
    """A commit time as an aware UTC datetime; a naive time is read as UTC, a text time as ISO 8601."""
    moment = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(moment, datetime):
        raise ValueError("not a time")
    return moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment.astimezone(UTC)


def parse_snapshot_set(run_id: str, raw: Any) -> dict[str, int]:
    """The table-to-snapshot map of one row; anything but a non-empty object of identifiers and positive integers is refused."""
    try:
        document = json.loads(raw) if isinstance(raw, str | bytes) else raw
    except ValueError:
        raise ReadError(f"publish run {run_id}: snapshot_set is not valid JSON") from None
    if not isinstance(document, dict) or not document:
        raise ReadError(f"publish run {run_id}: snapshot_set is not a non-empty object")
    parsed: dict[str, int] = {}
    for name, snapshot in document.items():
        if not isinstance(name, str) or not IDENT.fullmatch(name):
            raise ReadError(f"publish run {run_id}: snapshot_set names a table that is not a plain identifier")
        if isinstance(snapshot, bool) or not isinstance(snapshot, int) or snapshot <= 0:
            raise ReadError(f"publish run {run_id}: snapshot_set gives {name} a snapshot ID that is not a positive integer")
        parsed[name] = snapshot
    return parsed


def read_publication(catalog: IcebergCatalog, namespace: str, run_id: str | None = None) -> Publication:
    """The head ``publish_runs`` row, or the row of the named run.

    The head is the newest ``committed_at``, ties broken by the larger ``run_id`` (a fixed tie-break, not a time): the order of the gold head query in
    ``gold_publish.py``. A run that the namespace retired by its commit time (``retired_publications``) is no publication: the head skips it and a named one is
    refused by name.
    """
    table = load_table(catalog, namespace, RUNS_TABLE)
    fields = ("run_id", "committed_at", "snapshot_set", *(("base_run",) if any(item.name == "base_run" for item in table.schema().fields) else ()))
    rows = table.scan(selected_fields=fields).to_arrow().to_pylist()
    if not rows:
        raise ReadError(f"{namespace}.{RUNS_TABLE} has no committed publication")
    parsed = []
    for row in rows:
        identity = row.get("run_id")
        if not isinstance(identity, str) or not STORED_RUN.fullmatch(identity):
            raise ReadError(f"{namespace}.{RUNS_TABLE} holds a row whose run_id is not a run ID")
        try:
            committed = as_utc(row.get("committed_at"))
        except (TypeError, ValueError):
            raise ReadError(f"publish run {identity}: committed_at is not a time") from None
        parsed.append((committed, identity, row.get("snapshot_set"), row.get("base_run")))
    live = [item for item in parsed if not retired_publications.is_retired(namespace, item[0])]
    if run_id is not None and any(item[1] == run_id for item in parsed) and not any(item[1] == run_id for item in live):
        raise ReadError(f"publish run {run_id} is retired: {namespace} ignores the runs committed before {retired_publications.cutover(namespace)}")
    if not live:
        raise ReadError(
            f"{namespace}.{RUNS_TABLE} has no committed publication: its {len(parsed)} rows are retired runs committed before "
            f"{retired_publications.cutover(namespace)}"
        )
    parsed = live
    if run_id is None:
        committed, identity, raw, base = max(parsed, key=lambda item: (item[0], item[1]))
    else:
        matches = [item for item in parsed if item[1] == run_id]
        if len(matches) != 1:
            raise ReadError(f"{namespace}.{RUNS_TABLE} has {len(matches)} rows for run {run_id}; exactly one is required")
        committed, identity, raw, base = matches[0]
    if base is not None and (not isinstance(base, str) or not STORED_RUN.fullmatch(base)):
        raise ReadError(f"publish run {identity}: base_run is not a run ID")
    return Publication(namespace, identity, committed.isoformat(), parse_snapshot_set(identity, raw), base)


def verify_heads(catalog: IcebergCatalog, publication: Publication, moment: str) -> None:
    """Require the ``main`` snapshot of every table of R to equal R's; each table is loaded fresh, and all differences are listed."""
    differences = []
    for name, expected in sorted(publication.snapshot_set.items()):
        snapshot = load_table(catalog, publication.namespace, name).snapshot_by_name("main")
        if snapshot is None:
            differences.append(f"{name} has no main snapshot")
        elif int(snapshot.snapshot_id) != expected:
            differences.append(f"{name}: main is {snapshot.snapshot_id}, publication {publication.run_id} names {expected}")
    if differences:
        raise ReadError(f"{moment}: {len(differences)} of {len(publication.snapshot_set)} tables are not at the publication ({listed(differences)})")


def consistent_read[T](catalog: IcebergCatalog, publication: Publication, read: Callable[[], T]) -> T:
    """Verify the heads, run ``read``, verify the heads again and return the result.

    ``read`` must return a fully consumed (materialized) result: a lazy result would be consumed after the second check. An error in ``read``
    propagates unchanged and the second check does not run. A difference at the second check raises, so the caller never receives the result.
    """
    verify_heads(catalog, publication, "before the read")
    result = read()
    verify_heads(catalog, publication, "after the read")
    return result


def read_schema(path: Path = SCHEMA_PATH) -> tuple[dict[str, Any], str]:
    """The committed feature schema and its SHA-256 (``feature_schema_sha256``: the digest of the file's bytes)."""
    try:
        data = path.read_bytes()
        document = json.loads(data)
    except (OSError, ValueError):
        raise ReadError(f"{path.name} is missing or not valid JSON") from None
    if not isinstance(document, dict) or not isinstance(document.get("tables"), dict) or not isinstance(document.get("servable"), list):
        raise ReadError(f"{path.name} has no tables or servable list")
    return document, hashlib.sha256(data).hexdigest()


def base_control(entry: str) -> str:
    """The lower-case column prefix of an excluded control entry such as ``C283.benchmark_category`` (the whole control is excluded)."""
    return re.sub(r"[^a-z0-9]", "_", entry.split(".", 1)[0].lower())


def reference_lists(schema: Mapping[str, Any]) -> tuple[list[str], list[str]]:
    """The predictor references (``<view>:<column>``) and the offline-only references (labels and weights) that the schema registers, sorted."""
    predictors, labels = [], []
    for table in schema["tables"].values():
        for column in table["columns"]:
            if column["role"] == "predictor":
                predictors.append(f"{column['view']}:{column['name']}")
            elif column["role"] in ("label", "weight"):
                labels.append(f"{column['view']}:{column['name']}")
    return sorted(predictors), sorted(labels)


def view_problems(schema: Mapping[str, Any]) -> list[str]:
    """Schema-level problems of the registered views: a predictor view with a label, identifier, key or excluded control, or a servable list that
    differs from the registered predictors (failure mode LC11; the Feast-level half compares the parsed repository)."""
    problems = []
    excluded = {base_control(entry) for entry in schema.get("excluded_controls", [])}
    predictors, _ = reference_lists(schema)
    for name, table in schema["tables"].items():
        lifted = {base_control(entry) for entry in table.get("restriction", {}).get("controls", [])}
        for column in table["columns"]:
            role, view, column_name = column["role"], column.get("view"), column["name"]
            if role in ("key", "event_time", "identifier", "grouping") and view is not None:
                problems.append(f"{name}.{column_name}: a {role} column is registered in view {view}")
            if role == "predictor":
                if table["role"] != "predictor" or view != name:
                    problems.append(f"{name}.{column_name}: a predictor column sits outside its own predictor view")
                if column.get("feast_type") not in FEAST_TYPES:
                    problems.append(f"{name}.{column_name}: the Feast type is not one of {', '.join(FEAST_TYPES)}")
                if column_name.split("__", 1)[0] in excluded - lifted:
                    problems.append(f"{name}.{column_name}: the control is excluded from predictors")
            if role in ("label", "weight") and (table["role"] != "label" or not str(view).startswith("label_")):
                problems.append(f"{name}.{column_name}: a {role} column sits outside a label view")
    if predictors != sorted(schema["servable"]):
        problems.append("the servable list differs from the registered predictor columns")
    return problems


def model_view_problems(schema: Mapping[str, Any], registered: Mapping[str, tuple[bool, tuple[str, ...]]]) -> list[str]:
    """Differences between the model sets of the schema and the model views the repository registers: a missing view, another online flag or other columns,
    and a ``model_`` view that no set owns."""
    problems = []
    owned = set()
    for set_id, entry in sorted(schema.get("model_sets", {}).items()):
        owned.add(entry["view"])
        wanted = (bool(entry["online"]), tuple(sorted(column["name"] for column in entry["columns"] if column["role"] == "predictor")))
        found = registered.get(entry["view"])
        if found is None:
            problems.append(f"{entry['view']}: the repository registers no view for model set {set_id}")
        elif found != wanted:
            problems.append(f"{entry['view']}: the registered online flag or columns differ from model set {set_id}")
    problems += [f"{name}: a model view that no model set owns" for name in sorted(registered) if name.startswith("model_") and name not in owned]
    return problems


def column_problems(schema: Mapping[str, Any], iceberg: Mapping[str, Mapping[str, str]]) -> list[str]:
    """Differences between the schema file and the Iceberg schemas (table to column to type text): names only, no values."""
    problems = []
    for name, table in sorted(schema["tables"].items()):
        if name not in iceberg:
            problems.append(f"{name}: the table is missing")
            continue
        expected = {column["name"]: ICEBERG_TYPES.get(column["type"], f"unmapped:{column['type']}") for column in table["columns"]}
        actual = dict(iceberg[name])
        missing = sorted(set(expected) - set(actual))
        extra = sorted(set(actual) - set(expected))
        retyped = sorted(column for column in set(expected) & set(actual) if expected[column] != actual[column])
        for label, columns in (("missing", missing), ("extra", extra), ("with another type", retyped)):
            if columns:
                problems.append(f"{name}: {len(columns)} columns {label} ({listed(columns)})")
    return problems


CHANGED_COLUMN = ", changed in the current schema"


def iceberg_columns(catalog: IcebergCatalog, publication: Publication, name: str) -> dict[str, str]:
    """Column name to Iceberg type text (``string``, ``long``, ``double``, ``boolean``, ``timestamptz``, ``date``, ``int``) of one table of the publication:
    every column of the published snapshot.

    Iceberg has one current schema for all snapshots, so a column that a refused publish added stays in it and no snapshot holds it. Such a column is left
    out. A published column that the current schema no longer holds under the same field ID, name and type says so in its type text, so no schema file
    accepts it."""
    table, snapshot_id = load_table(catalog, publication.namespace, name), publication.snapshot_set[name]
    snapshot = table.snapshot_by_id(snapshot_id)
    published = table.schemas().get(snapshot.schema_id) if snapshot is not None else None
    if published is None:
        raise ReadError(f"{publication.namespace}.{name} no longer holds snapshot {snapshot_id} of publication {publication.run_id} or its schema")
    current = {(field_.field_id, field_.name, str(field_.field_type)) for field_ in table.schema().fields}
    held = [(field_.field_id, field_.name, str(field_.field_type)) for field_ in published.fields]
    return {item[1]: item[2] if item in current else f"{item[2]}{CHANGED_COLUMN}" for item in held}


def unresolved_variables(text: str, environ: Mapping[str, str]) -> list[str]:
    """Names of the variables in a Feast settings text that are unset, empty or still literal (Feast leaves an unset ``${NAME}`` as it is, fact F7)."""
    names = {first or second for first, second in VARIABLE.findall(text)}
    return sorted(name for name in names if not environ.get(name) or "${" in environ[name])


def registry_uri(step: str, key: str, bucket: str) -> str:
    """The S3 URI of the registry a step may write: the key must be the step's own closed key, the bucket a plain bucket name."""
    if REGISTRY_KEYS.get(step) != key:
        raise ReadError(f"the registry key is not the one key that step {step} may use")
    if not BUCKET.fullmatch(bucket) or ".." in bucket:
        raise ReadError("data_bucket_name is not a bucket name")
    return f"s3://{bucket}/{key}"


def deployment_bucket(path: Path = DEPLOYMENT_PATH) -> str:
    """The data bucket name from the mounted rendered Terraform variables (field ``data_bucket_name``)."""
    try:
        document = json.loads(path.read_text())
    except (OSError, ValueError):
        raise ReadError("the deployment file is missing or not valid JSON") from None
    bucket = document.get("data_bucket_name") if isinstance(document, dict) else None
    if not isinstance(bucket, str) or not BUCKET.fullmatch(bucket):
        raise ReadError("the deployment file has no valid data_bucket_name")
    return bucket


def environment_bucket(environ: Mapping[str, str]) -> str:
    """The data bucket name of an AWS launch, from ``DATA_BUCKET_NAME`` (every features container has it), with the checks of the deployment file's bucket.

    A release or reload launch has no deployment file: only the steps of a build launch write it."""
    bucket = environ.get(DATA_BUCKET_VARIABLE, "")
    if not bucket:
        raise ReadError(f"{DATA_BUCKET_VARIABLE} is not set")
    if not BUCKET.fullmatch(bucket) or ".." in bucket:
        raise ReadError(f"{DATA_BUCKET_VARIABLE} is not a bucket name")
    return bucket


def polaris_token(endpoint: str, client_id: str, client_secret: str, *, timeout: float = TOKEN_TIMEOUT_SECONDS, attempts: int = TOKEN_ATTEMPTS) -> str:
    """Exchange the reader's client ID and secret for a Polaris token: 10 s per request and at most 2 requests, and only a connection failure is tried again.

    The request goes straight to the endpoint (no proxy): Polaris is on the run's own network. Errors name the principal role and the HTTP status, never the
    credentials.
    """
    parts = urllib.parse.urlsplit(endpoint.rstrip("/") + OAUTH_PATH)
    if parts.scheme != "http" or not parts.hostname:
        raise ReadError("the Polaris endpoint is not an http URL")
    form = urllib.parse.urlencode({"grant_type": "client_credentials", "client_id": client_id, "client_secret": client_secret, "scope": "PRINCIPAL_ROLE:ALL"})
    headers = {"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded", "Polaris-Realm": "POLARIS"}
    for _ in range(attempts):
        connection = http.client.HTTPConnection(parts.hostname, parts.port or 80, timeout=timeout)
        try:
            connection.request("POST", parts.path, body=form, headers=headers)
            response = connection.getresponse()
            status, body = response.status, response.read()
        except (http.client.HTTPException, TimeoutError, OSError):
            continue
        finally:
            connection.close()
        if status >= 400:
            raise ReadError(f"Polaris refused the {READER_ROLE} credentials (HTTP {status})")
        try:
            token = json.loads(body).get("access_token")
        except (ValueError, AttributeError):
            raise ReadError(f"Polaris answered the {READER_ROLE} token request with an unreadable body") from None
        if not isinstance(token, str) or not token:
            raise ReadError(f"Polaris answered the {READER_ROLE} token request without a token")
        return token
    raise ReadError(f"Polaris did not answer the {READER_ROLE} token request within {timeout:g} s ({attempts} attempts)")


def pyiceberg_settings_text(region: str) -> str:
    """The content of the private ``.pyiceberg.yaml`` for catalog ``hai`` (design 3.3). It holds no secret: the token travels in the job environment."""
    if not REGION.fullmatch(region):
        raise ReadError("AWS_REGION is not a region name")
    return (
        f"catalog:\n  {CATALOG_NAME}:\n    s3.region: {region}\n    s3.proxy-uri: {S3_PROXY}\n"
        f"    s3.connect-timeout: {S3_CONNECT_TIMEOUT}\n    s3.request-timeout: {S3_REQUEST_TIMEOUT}\n"
    )


@contextlib.contextmanager
def private_pyiceberg_home(region: str, environ: MutableMapping[str, str]) -> Iterator[Path]:
    """Write ``.pyiceberg.yaml`` (mode 0600) in a private temporary folder (0700), point ``PYICEBERG_HOME`` at it and remove both on exit.

    PyIceberg reads its configuration when ``pyiceberg.catalog`` is first imported, so a file written after that is ignored without a message; this
    refuses instead.
    """
    if "pyiceberg.catalog" in sys.modules:
        raise ReadError("PyIceberg already loaded its configuration; the private settings file would be ignored")
    text = pyiceberg_settings_text(region)
    folder = Path(tempfile.mkdtemp(prefix="pyiceberg_home_"))
    previous = environ.get("PYICEBERG_HOME")
    try:
        folder.chmod(0o700)
        descriptor = os.open(folder / ".pyiceberg.yaml", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w") as handle:
            handle.write(text)
        environ["PYICEBERG_HOME"] = str(folder)
        yield folder
    finally:
        if previous is None:
            environ.pop("PYICEBERG_HOME", None)
        else:
            environ["PYICEBERG_HOME"] = previous
        shutil.rmtree(folder, ignore_errors=True)


@dataclass(frozen=True)
class CatalogSettings:
    """The closed settings of one run's catalog: the mode fixes the namespace and the catalog type."""

    mode: str
    namespace: str
    catalog_type: str
    endpoint: str = ""
    sql_uri: str = ""
    sql_warehouse: str = ""
    token: str = field(default="", repr=False)


def catalog_settings(environ: Mapping[str, str], mode: str, *, bearer: str = "") -> CatalogSettings:
    """Check the catalog settings of the environment against the mode's closed table and return them.

    A fixture run (``publish_fixture``) reads the SQL catalog in its run folder and holds no AWS profile or Polaris credential (failure mode CR6); a real
    run reads the Polaris REST catalog at its one endpoint with a token.
    """
    if mode not in MODES:
        raise ReadError("the run mode is unknown")
    namespace, catalog_type = environ.get("FEAST_NAMESPACE", ""), environ.get("FEAST_CATALOG_TYPE", "")
    if namespace != NAMESPACES[mode] or catalog_type != CATALOG_TYPES[mode]:
        raise ReadError(f"mode {mode} requires namespace {NAMESPACES[mode]} and catalog type {CATALOG_TYPES[mode]}")
    if mode == "real":
        if environ.get("POLARIS_URI") != POLARIS_ENDPOINT:
            raise ReadError("POLARIS_URI is not the run's Polaris endpoint")
        return CatalogSettings(mode, namespace, catalog_type, endpoint=POLARIS_ENDPOINT, token=bearer)
    forbidden = sorted(name for name in ("AWS_PROFILE", "POLARIS_CLIENT_ID", "POLARIS_CLIENT_SECRET", "FEAST_POLARIS_TOKEN") if environ.get(name))
    if forbidden:
        raise ReadError(f"a fixture run must not hold {', '.join(forbidden)}")
    folder = environ.get("FEAST_RUN_FOLDER", "/workspace/out").rstrip("/")
    uri = environ.get("FEAST_SQL_CATALOG_URI", f"sqlite:///{folder}/feast/catalog.db")
    warehouse = environ.get("FEAST_SQL_WAREHOUSE", "file:///workspace/local_catalog/warehouse")
    if not folder.startswith("/") or not uri.startswith(f"sqlite:///{folder}/") or ".." in uri:
        raise ReadError("the SQL catalog file is not inside the run folder")
    return CatalogSettings(mode, namespace, catalog_type, sql_uri=uri, sql_warehouse=warehouse)


def open_catalog(settings: CatalogSettings, loader: Callable[..., Any] | None = None) -> IcebergCatalog:
    """Open catalog ``hai`` with PyIceberg: Polaris REST with the token (real runs) or the SQL catalog file (fixture runs).

    The REST catalog asks for no vended credentials: Polaris cannot vend them and refuses a table load that asks (HTTP 400). PyIceberg adds the
    access delegation header only when no ``header.`` property names it, and requests drops a session header whose value is None, so no request
    carries it.
    """
    load = loader if loader is not None else importlib.import_module("pyiceberg.catalog").load_catalog
    properties: dict[str, str | None]
    if settings.catalog_type == "rest":
        if not settings.token:
            raise ReadError("the REST catalog needs a Polaris token")
        properties = {"type": "rest", "uri": settings.endpoint, "warehouse": WAREHOUSE, "token": settings.token, ACCESS_DELEGATION_PROPERTY: None}
    else:
        properties = {"type": "sql", "uri": settings.sql_uri, "warehouse": settings.sql_warehouse}
    catalog: IcebergCatalog = load(CATALOG_NAME, **properties)
    return catalog


def monotonic_deadline(seconds: float, clock: Callable[[], float] = time.monotonic) -> Callable[[str], None]:
    """A checker that raises when more than ``seconds`` passed since this call; call it with the name of the phase that is about to start."""
    start = clock()

    def check(phase: str) -> None:
        if clock() - start > seconds:
            raise ReadError(f"the job passed its {seconds:g} s deadline before {phase}")

    return check
