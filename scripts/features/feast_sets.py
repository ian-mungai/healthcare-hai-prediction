"""The Feast phase of a model set: apply against the set's own publication, then load online, hold the load or stay offline; and the release of a held load.

A model set run publishes one table, ``feature_matrix_<set>``. Its Feast phase

1. ``set_apply`` registers the repository after it compares the set's table with the schema's model set and the label table of the base run that the set
   read (``base_run`` of ``features_snapshot.json``) with the schema's label table. The publication of the set run and the base publication are both
   verified before and after the apply.
2. ``set_materialize`` decides what happens online (``scripts.features.feature_sets.online_action``): nothing for base, offline only for a set that is not
   online, a held load when the set's schema hash differs from the hash of a Production model of that set (the newest Production record of each infection
   type in the data bucket, ``production_reader``), otherwise the load. While ``EXTENDED_SCHEMA_LOAD`` is ``true`` a run whose table holds every column of
   that other schema with the same type loads too (``schema_extension``): its record and the set's marker name the schema, and a model on it reads its own
   columns from the new rows. A held load writes ``online_hold.json`` in the run's prefix and loads nothing. After a comparison the record of the step gives
   the reason of the hold. The set's table is published and registered offline either way. While a promotion of any model
   is unresolved (an open lease generation, or a newest closed generation without its Production record) the step is refused (``unresolved_promotion``).
3. ``release`` loads a held run online. The training side calls it after the model trained on the new schema is promoted:
   ``python -m scripts.features.feast_materialize --release <SET> <RUN_ID>``. A repeat changes nothing. An unresolved promotion refuses it too.

Each online set (m1, m2 and m4) has its own Redis database (3, 4 and 5) and its own marker (``online_protocol.set_layout``), so the load of one set flushes and
marks nothing of another and a held set keeps serving its last online data. ``online_loader`` is the load step; it is injected so the cases need no Feast.
Records hold names, counts and hashes only.
"""

from __future__ import annotations

import contextlib
import functools
import importlib
import importlib.metadata
import json
import os
import re
import sys
import tempfile
import urllib.parse
from collections.abc import Callable, Collection, Iterator, Mapping, MutableMapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC
from pathlib import Path
from typing import Any, Protocol

from scripts import data_key, s3_listing
from scripts.features import feast_job, feature_schema, feature_sets, historical, retired_publications
from scripts.features import online_protocol as online
from scripts.features import publication_reads as reads
from scripts.features.publication_reads import ReadError
from scripts.training import production_record, promote_lease, promote_receipt

HOLD_NAME = "online_hold.json"
RELEASE_NAME = "online_release.json"
MATERIALIZE_NAME = "feast_materialize.json"
SNAPSHOT_RECORD = "features_snapshot.json"
RUN_PREFIX = "lakehouse/layer_runs/features"
COVERS_NAME = "covers_set_schema_sha256"
EXTENDED_LOAD_VARIABLE = "EXTENDED_SCHEMA_LOAD"
SHA256 = re.compile(r"[0-9a-f]{64}")
PRECONDITION_CODES = ("PreconditionFailed", "ConditionalRequestConflict")


@dataclass(frozen=True)
class LoadRequest:
    """What one online load of a set needs: the set, the run whose table is loaded, the base run it read, the set's schema hash and the other schemas that the
    table is proved to extend (``schema_extension``)."""

    feature_set: str
    run: str
    base_run: str
    set_schema_sha256: str
    covers: tuple[str, ...] = ()


@dataclass(frozen=True)
class Coverage:
    """Which other schemas a run's table extends, and for each schema that is not proved a reason code and the cause in words."""

    covered: tuple[str, ...] = ()
    gaps: Mapping[str | None, tuple[str, str]] = field(default_factory=dict)

    def reasons(self) -> str:
        return ", ".join(sorted({code for code, _ in self.gaps.values()}))


OnlineLoader = Callable[[LoadRequest], str]
Recovery = Callable[[LoadRequest], str | None]
Production = Callable[[], Sequence[str | None]]
Extension = Callable[[LoadRequest, Collection[str | None]], Coverage]
Session = Callable[[], contextlib.AbstractContextManager[reads.IcebergCatalog]]


class SetLoader:
    """The online load of a set and its recovery: ``recover`` names the load that a ready marker already holds for the request, or None when there is none.

    A release that loaded the set but failed to write its receipt finds the finished load again through ``recover`` instead of loading a second time."""

    def __init__(self, load: OnlineLoader, recover: Recovery, entities: dict[str, int] | None = None) -> None:
        self.load, self.recover = load, recover
        self.entities = entities if entities is not None else {}

    def __call__(self, request: LoadRequest) -> str:
        return self.load(request)


class HoldStore(Protocol):
    """Where the hold and release records of a run live: the run's prefix. Writes are create-only."""

    def read(self, name: str, run: str) -> dict[str, Any] | None: ...

    def write_new(self, name: str, run: str, document: Mapping[str, Any]) -> bool: ...


def stored_record(content: str | bytes, name: str, run: str) -> dict[str, Any]:
    """A stored record. Content that is no JSON object is refused, so it never reads as a record that is not there."""
    document = json.loads(content)
    if not isinstance(document, dict):
        raise ReadError(f"the stored {name} of run {run} is no JSON object")
    return document


class FolderHoldStore:
    """The records in a local folder, one subfolder per run (fixture runs and the cases)."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def path(self, name: str, run: str) -> Path:
        return self.root / run / name

    def read(self, name: str, run: str) -> dict[str, Any] | None:
        path = self.path(name, run)
        if not path.is_file():
            return None
        return stored_record(path.read_text(), name, run)

    def write_new(self, name: str, run: str, document: Mapping[str, Any]) -> bool:
        path = self.path(name, run)
        path.parent.mkdir(parents=True, exist_ok=True)
        handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=name + ".", suffix=".tmp")
        try:
            with os.fdopen(handle, "w") as stream:
                stream.write(json.dumps(document, indent=2, sort_keys=True) + "\n")
            try:
                os.link(temporary, path)
            except FileExistsError:
                return False
            return True
        finally:
            with contextlib.suppress(OSError):
                os.unlink(temporary)


class RunFolderStore(FolderHoldStore):
    """The records in the run folder of one run itself (``/workspace/out``): the Feast phase writes the hold there and the layer driver uploads it."""

    def __init__(self, folder: Path, run: str) -> None:
        super().__init__(folder)
        self.run = run

    def path(self, name: str, run: str) -> Path:
        if run != self.run:
            raise ReadError(f"the run folder holds the records of run {self.run}, not of run {run}")
        return self.root / name


class S3HoldStore:
    """The records under ``lakehouse/layer_runs/features/<run>/`` of the data bucket; a write succeeds only when no object has the key."""

    def __init__(self, client: Any, bucket: str) -> None:
        self.client, self.bucket = client, bucket

    def key(self, name: str, run: str) -> str:
        return f"{RUN_PREFIX}/{run}/{name}"

    def read(self, name: str, run: str) -> dict[str, Any] | None:
        """The record, or None when the run has none. The features task role may list only the run records of the features layer, not the whole bucket,
        so S3 answers a read of a missing key with AccessDenied: a listing of the exact key says whether the record is there, and only that is read. The key
        sorts before every longer key it begins, so the first page holds it when it is there; that page is checked first (``s3_listing.following``), so a
        reply that does not say whether it is complete is refused, never read as no record."""
        key = self.key(name, run)
        page = self.client.list_objects_v2(Bucket=self.bucket, Prefix=key, MaxKeys=1)
        s3_listing.following(page, s3_listing.OBJECTS, lambda reason: ReadError(f"the listing of {key} is refused: {reason}"))
        if key not in {item["Key"] for item in page.get("Contents", [])}:
            return None
        return stored_record(self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read(), name, run)

    def write_new(self, name: str, run: str, document: Mapping[str, Any]) -> bool:
        body = json.dumps(document, indent=2, sort_keys=True) + "\n"
        try:
            self.client.put_object(Bucket=self.bucket, Key=self.key(name, run), Body=body, IfNoneMatch="*", **data_key.put_arguments())
        except self.client.exceptions.ClientError as error:
            if error.response["Error"]["Code"] not in PRECONDITION_CODES:
                raise
            return False
        return True


def refusing_loader(request: LoadRequest) -> str:
    """The default online load: refused by name until the online store holds one load per set instead of one load for all."""
    raise ReadError(
        f"the per-set online store is not built, so set {request.feature_set} (run {request.run}) is not loaded online: "
        "the online protocol flushes the whole feature database at the start of a load"
    )


PROJECT = "hai_prediction"
KEY_VERSION = 3


def set_load_plan(catalog: reads.IcebergCatalog, publication: reads.Publication, entry: Mapping[str, Any], set_hash: str, version: str) -> online.LoadPlan:
    """The plan of one set load, read at the run's snapshot of the set's table: entities, predictor columns and the inclusive time window."""
    table = entry["table"]
    rows = (
        reads.load_table(catalog, publication.namespace, table)
        .scan(selected_fields=("spine_key", "event_timestamp"), snapshot_id=publication.snapshot_set[table])
        .to_arrow()
        .to_pylist()
    )
    keys, times = [row["spine_key"] for row in rows], [row["event_timestamp"] for row in rows]
    if not keys or len(set(keys)) != len(keys) or None in keys or None in times:
        raise ReadError(f"{table} is not a clean entity table: {len(keys)} rows, {len(set(keys))} distinct keys")
    columns = sum(1 for column in entry["columns"] if column["role"] == "predictor")
    return online.LoadPlan(
        publication.run_id, publication.snapshot_set_sha256, set_hash, len(keys), columns, min(times).astimezone(UTC), max(times).astimezone(UTC), version
    )


class SetHooks:
    """The Feast side of a set load: head verification of the run, ``materialize`` of the set's view, key parsing and the sample comparison."""

    def __init__(self, catalog: reads.IcebergCatalog, publication: reads.Publication, entry: Mapping[str, Any], store: Any) -> None:
        self.catalog, self.publication, self.entry, self.store = catalog, publication, entry, store

    def verify_heads(self, moment: str) -> None:
        reads.verify_heads(self.catalog, self.publication, moment)

    def materialize(self, start: Any, end: Any) -> None:
        self.store.materialize(start_date=start, end_date=end, feature_views=[self.entry["view"]])

    def parse_key(self, key: bytes) -> bool:
        suffix = PROJECT.encode()
        if not key.endswith(suffix):
            return False
        try:
            parsed = importlib.import_module("feast.infra.key_encoding_utils").deserialize_entity_key(key[: -len(suffix)], KEY_VERSION)
        except Exception:
            return False
        return list(parsed.join_keys) == ["spine_key"]

    def verify_samples(self) -> None:
        """Compare online values with the published table for its first and last spine key: null for null, every value equal."""
        table, view = self.entry["table"], self.entry["view"]
        rows = (
            reads.load_table(self.catalog, self.publication.namespace, table)
            .scan(selected_fields=("*",), snapshot_id=self.publication.snapshot_set[table])
            .to_arrow()
            .to_pylist()
        )
        ordered = sorted(rows, key=lambda row: row["spine_key"])
        sample = {row["spine_key"]: row for row in (ordered[0], ordered[-1])}
        names = [column["name"] for column in self.entry["columns"] if column["role"] == "predictor"]
        online_values = self.store.get_online_features(
            features=[f"{view}:{name}" for name in names], entity_rows=[{"spine_key": key} for key in sample], full_feature_names=True
        ).to_dict()
        mismatches = 0
        for name in names:
            got = dict(zip(online_values["spine_key"], online_values[f"{view}__{name}"], strict=True))
            mismatches += sum(1 for key, row in sample.items() if got.get(key) != row[name])
        if mismatches:
            raise ReadError(f"{mismatches} sampled online values differ from the published table ({len(sample)} sample keys)")


def online_loader(
    settings: feast_job.JobSettings,
    environ: MutableMapping[str, str],
    *,
    schema: tuple[dict[str, Any], str] | None = None,
    session: Callable[[], contextlib.AbstractContextManager[reads.IcebergCatalog]] | None = None,
    control: online.RedisClient | None = None,
    features: online.RedisClient | None = None,
    hooks_for: Callable[[reads.IcebergCatalog, reads.Publication, Mapping[str, Any]], online.LoadHooks] | None = None,
    settings_file: Path = feast_job.SETTINGS_FILE,
) -> SetLoader:
    """The online load of one set: the protocol of ``online_protocol`` with the set's own database and marker, so a load flushes and marks nothing else.

    The result also recovers a finished load (``SetLoader.recover``): the set's marker is ``ready`` for the run, set schema hash and publication digest, names
    every schema that the request covers, and it is still that same ready marker when read again after the publication is read."""

    entities: dict[str, int] = {}

    def load(request: LoadRequest) -> str:
        document, _ = schema if schema is not None else reads.read_schema()
        entry = document["model_sets"][request.feature_set]
        layout = online.set_layout(request.feature_set)
        deadline = reads.monotonic_deadline(feast_job.JOB_SECONDS)
        opened = session() if session is not None else feast_job.catalog_session(settings, environ)
        with opened as catalog:
            deadline("selecting the publication")
            publication = reads.read_publication(catalog, reads.NAMESPACES[settings.mode], request.run)
            version = importlib.metadata.version("feast") if hooks_for is None else "test"
            plan = replace(set_load_plan(catalog, publication, entry, request.set_schema_sha256, version), covers=request.covers)
            hooks = (
                hooks_for(catalog, publication, entry)
                if hooks_for is not None
                else SetHooks(catalog, publication, entry, historical.default_store(environ, settings_file))
            )
            redis_bounds = online.feast_job_redis(environ, database=layout.feature_db) if hooks_for is None else contextlib.nullcontext()
            with redis_bounds:
                result = online.run_load(
                    control if control is not None else online.connect(environ, online.CONTROL_DB),
                    features if features is not None else online.connect(environ, layout.feature_db, decode=False),
                    plan,
                    hooks,
                    deadline=deadline,
                    layout=layout,
                )
        entities[request.feature_set] = result.entity_count
        return result.load_id

    def recover(request: LoadRequest) -> str | None:
        layout = online.set_layout(request.feature_set)
        client = control if control is not None else online.connect(environ, online.CONTROL_DB)

        def ready_marker() -> dict[str, str] | None:
            marker = online.read_marker(client, layout.marker_key)
            load_id = marker.get("load_id", "")
            if (
                marker.get("state") != "ready"
                or not online.SAFE_TEXT.fullmatch(load_id)
                or marker.get("feature_run_id") != request.run
                or marker.get("feature_schema_sha256") != request.set_schema_sha256
                or not online.covered_schemas(marker).issuperset(request.covers)
            ):
                return None
            return marker

        first = ready_marker()
        if first is None:
            return None
        opened = session() if session is not None else feast_job.catalog_session(settings, environ)
        with opened as catalog:
            publication = reads.read_publication(catalog, reads.NAMESPACES[settings.mode], request.run)
        if first.get("snapshot_set_sha256") != publication.snapshot_set_sha256:
            return None
        # The store can restart or be reloaded while the catalog is read: only a marker that is still the same ready load is recovered.
        return first["load_id"] if ready_marker() == first else None

    return SetLoader(load, recover, entities)


def base_run_of(folder: Path) -> str:
    """The base run that the set run read, from the record the publish phase left in the run folder."""
    path = folder / SNAPSHOT_RECORD
    try:
        run = json.loads(path.read_text()).get("base_run")
    except (OSError, ValueError, AttributeError):
        raise ReadError(f"{SNAPSHOT_RECORD} of the run folder is missing or unreadable") from None
    if not isinstance(run, str) or not reads.STORED_RUN.fullmatch(run):
        raise ReadError(f"{SNAPSHOT_RECORD} names no base run: a model set run records the base run it read")
    return run


def set_preflight(
    catalog: reads.IcebergCatalog,
    own: reads.Publication,
    base: reads.Publication,
    feature_set: str,
    schema: dict[str, Any],
    backend: feast_job.FeastBackend,
) -> None:
    """Everything that can be refused before the lease is taken for a model set: the repository's views and the two tables the set reads and writes."""
    entry = schema["model_sets"][feature_set]
    table, label = entry["table"], feature_schema.LABEL_TABLE
    problems = reads.view_problems(schema) + feast_job.view_list_problems(schema, backend)
    if table not in own.snapshot_set:
        problems.append(f"{table}: the publication does not name this table")
    if label not in base.snapshot_set:
        problems.append(f"{label}: the base publication does not name this table")
    if table in own.snapshot_set and label in base.snapshot_set:
        wanted = {table: {"columns": entry["columns"]}, label: schema["tables"][label]}
        found = {
            table: reads.iceberg_columns(catalog, own, table),
            label: reads.iceberg_columns(catalog, base, label),
        }
        problems += reads.column_problems({"tables": wanted}, found)
    if problems:
        raise ReadError(f"the repository is refused before apply ({len(problems)} problems): {reads.listed(problems)}")


def set_apply(
    catalog: reads.IcebergCatalog,
    settings: feast_job.JobSettings,
    feature_set: str,
    *,
    schema: dict[str, Any],
    schema_sha256: str,
    backend: feast_job.FeastBackend,
    lease: feast_job.Lease,
    deadline: Callable[[str], None],
) -> dict[str, Any]:
    """Apply the repository against the run of a model set and the base run it read; returns the record."""
    namespace = reads.NAMESPACES[settings.mode]
    deadline("selecting the publications")
    base_run = base_run_of(settings.folder)
    own = reads.read_publication(catalog, namespace, settings.run)
    base = reads.read_publication(catalog, namespace, base_run)
    for publication in (own, base):
        reads.verify_heads(catalog, publication, "before apply")
    deadline("the pre-apply comparison")
    set_preflight(catalog, own, base, feature_set, schema, backend)
    with lease():
        for publication in (own, base):
            reads.verify_heads(catalog, publication, "under the lease")
        deadline("apply")
        backend.apply()
        deadline("the registry read-back")
        objects = backend.object_list()
        for publication in (own, base):
            reads.verify_heads(catalog, publication, "after apply")

    def summary(publication: reads.Publication) -> dict[str, Any]:
        return {"run_id": publication.run_id, "tables": len(publication.snapshot_set), "snapshot_set_sha256": publication.snapshot_set_sha256}

    return {
        "schema": feast_job.SCHEMA_VERSION,
        "step": settings.step,
        "run_id": settings.run,
        "mode": settings.mode,
        "namespace": namespace,
        "feature_set": feature_set,
        "base_run": base_run,
        "publication": {**summary(own), "committed_at": own.committed_at},
        "base_publication": summary(base),
        "feature_schema_sha256": schema_sha256,
        "set_schema_sha256": feature_schema.set_schema_sha256(feature_set, schema=schema),
        "feast_version": backend.version,
        "objects": {kind: sum(1 for item in objects if item["kind"] == kind) for kind in ("entity", "feature_view", "data_source")},
        "object_list_sha256": feast_job.object_list_sha256(objects),
    }


def no_extension(request: LoadRequest, others: Collection[str | None]) -> Coverage:
    """The comparison while its switch is off: nothing is compared, so every other schema holds the set."""
    return Coverage()


def committed_runs(catalog: reads.IcebergCatalog, namespace: str, feature_set: str, schema: Mapping[str, Any]) -> list[str]:
    """The committed runs that publish the set's table, newest first by the commit time the row records (a tie by the larger run ID, which is no time); a
    run committed before the namespace's cutover is no publication."""
    table = schema["model_sets"][feature_set]["table"]
    rows = reads.load_table(catalog, namespace, reads.RUNS_TABLE).scan(selected_fields=("run_id", "committed_at", "snapshot_set")).to_arrow().to_pylist()
    found = []
    for row in rows:
        run = str(row.get("run_id"))
        if table in reads.parse_snapshot_set(run, row.get("snapshot_set")) and not retired_publications.is_retired(namespace, row["committed_at"]):
            found.append((reads.as_utc(row["committed_at"]), run))
    return [run for _, run in sorted(found, reverse=True)]


def compared_schemas(
    catalog: reads.IcebergCatalog, holds: HoldStore, request: LoadRequest, wanted: Collection[str], mode: str, schema: Mapping[str, Any]
) -> Coverage:
    """Compare the table of the request's run with the table of the newest older run that recorded each ``wanted`` schema hash, both read from Iceberg."""
    namespace, table = reads.NAMESPACES[mode], schema["model_sets"][request.feature_set]["table"]
    recorded: dict[str, str] = {}
    committed = committed_runs(catalog, namespace, request.feature_set, schema)
    for run in committed[committed.index(request.run) + 1 :] if request.run in committed else ():
        if len(recorded) == len(wanted):
            break
        record = holds.read(MATERIALIZE_NAME, run) or {}
        value = record.get("set_schema_sha256")
        expected = {"step": "materialize", "feature_set": request.feature_set, "run_id": run, "mode": mode}
        if isinstance(value, str) and value in wanted and value not in recorded and not record_problems(record, expected, ()):
            recorded[value] = run

    def columns(run: str) -> dict[str, str]:
        return reads.iceberg_columns(catalog, reads.read_publication(catalog, namespace, run), table)

    own, covered = columns(request.run), []
    gaps: dict[str | None, tuple[str, str]] = {}
    for value in sorted(wanted):
        if value not in recorded:
            gaps[value] = ("no_run_of_schema", f"no committed run records schema {value}")
            continue
        older = columns(recorded[value])
        differing = sum(1 for name, kind in older.items() if own.get(name) != kind or kind.endswith(reads.CHANGED_COLUMN))
        if differing:
            gaps[value] = ("columns_differ", f"it lacks or retypes {differing} column{'s' if differing > 1 else ''} of schema {value}")
        else:
            covered.append(value)
    return Coverage(tuple(covered), gaps)


def schema_extension(
    settings: feast_job.JobSettings, environ: Mapping[str, str], schema: Mapping[str, Any], session: Session, holds: HoldStore | None = None
) -> Extension:
    """The comparison of a run's table with the other schemas of the set's Production models, or ``no_extension`` while the switch is off.

    A schema is covered only when an older committed run recorded its hash and every column of that run's table is in this run's table with the same type.
    The table of a set can only gain predictors, so a model on a covered schema reads its own columns from the new rows. Whatever cannot be compared is a
    gap with its reason, never a failure: the set is then held or refused as with the switch off."""
    if environ.get(EXTENDED_LOAD_VARIABLE) != "true":
        return no_extension

    def compare(request: LoadRequest, others: Collection[str | None]) -> Coverage:
        wanted = {value for value in others if value is not None and SHA256.fullmatch(value)}
        unknown = {value: ("production_schema_unknown", "a Production model has no schema hash") for value in others if value not in wanted}
        if not wanted:
            return Coverage((), unknown)
        try:
            with session() as catalog:
                found = compared_schemas(catalog, holds if holds is not None else hold_store(settings, environ), request, wanted, settings.mode, schema)
        except Exception as error:
            cause = str(error) if isinstance(error, ReadError) else type(error).__name__
            unread = ("comparison_unreadable", f"its table could not be compared with schema {', '.join(sorted(wanted))}: {cause}")
            found = Coverage((), dict.fromkeys(wanted, unread))
        return Coverage(found.covered, {**unknown, **found.gaps})

    return compare


def not_held() -> dict[str, Any] | None:
    """The hold of an earlier try while the switch is off: it is not looked for."""
    return None


def earlier_hold(settings: feast_job.JobSettings, environ: Mapping[str, str]) -> Callable[[], dict[str, Any] | None]:
    """The hold that an earlier try of this features run stored, or ``not_held`` while the switch is off. A hold that cannot be read stops the step, as it
    stops the release and the reload: nothing is loaded and the stored record stays."""
    if environ.get(EXTENDED_LOAD_VARIABLE) != "true":
        return not_held

    def look() -> dict[str, Any] | None:
        try:
            return hold_store(settings, environ).read(HOLD_NAME, settings.run)
        except Exception as error:
            cause = str(error) if isinstance(error, ReadError) else type(error).__name__
            raise ReadError(f"the stored hold of run {settings.run} cannot be read ({cause}); nothing was loaded") from error

    return look


@contextlib.contextmanager
def shared_session(session: Session) -> Iterator[Session]:
    """One catalog session for every use in the block, opened at the first and closed at the end. The AWS session takes the reader pair out of the
    environment, so the comparison and the load that follows it cannot each open their own."""
    with contextlib.ExitStack() as stack:
        opened: list[reads.IcebergCatalog] = []

        def shared() -> contextlib.AbstractContextManager[reads.IcebergCatalog]:
            if not opened:
                opened.append(stack.enter_context(session()))
            return contextlib.nullcontext(opened[0])

        yield shared


def set_materialize(
    settings: feast_job.JobSettings,
    feature_set: str,
    *,
    schema: dict[str, Any],
    schema_sha256: str,
    base_run: str,
    production: Production,
    loader: OnlineLoader,
    holds: HoldStore,
    extension: Extension = no_extension,
    earlier: Callable[[], dict[str, Any] | None] = not_held,
) -> dict[str, Any]:
    """Decide and perform what the Feast phase does online for a set; returns the record of ``feast_materialize.json``.

    ``production`` returns the schema hash tag of each Production model of the set; it is called only for a set that is online. ``extension`` compares the
    run's table with each other schema among them (``schema_extension``). A load on a table that extends other schemas names them in its record and its
    request. A hold after a comparison gives its reason in the record. ``earlier`` gives the hold that an earlier try of the run stored. Only its release ends
    a hold, so the run then stays held with that same record, whatever the Production models are by now."""
    set_hash = feature_schema.set_schema_sha256(feature_set, schema=schema) if feature_set in feature_sets.MODEL_SETS else ""
    needs_models = feature_set in feature_sets.MODEL_SETS and bool(schema["model_sets"][feature_set]["online"])
    request = LoadRequest(feature_set, settings.run, base_run, set_hash)
    identity = {"schema": 1, "feature_set": feature_set, "run_id": settings.run, "base_run": base_run, "set_schema_sha256": set_hash}
    stored = earlier() if needs_models else None
    if stored is not None:
        if problems := hold_problems(stored, identity):
            raise ReadError(
                f"the stored hold of run {settings.run} is not the hold of this run (fields that do not fit: {', '.join(problems)}); nothing was loaded"
            )
        hold, action = stored, feature_sets.HOLD
        coverage = Coverage((), {None: ("held_before", "it was held at an earlier try, so only its release loads it")})
    else:
        models = list(production()) if needs_models else []
        others = {value for value in models if not online.serves_schema(value, set_hash)}
        coverage = extension(request, others) if others else Coverage()
        action = feature_sets.online_action(feature_set, schema, set_hash, models, coverage.covered)
        hold = {**identity, "production_set_schema_sha256": sorted(set(models), key=lambda value: value or "")}
    record: dict[str, Any] = {
        "schema": feast_job.SCHEMA_VERSION,
        "step": "materialize",
        "run_id": settings.run,
        "mode": settings.mode,
        "feature_set": feature_set,
        "base_run": base_run,
        "online": action,
        "feature_schema_sha256": schema_sha256,
        "set_schema_sha256": set_hash,
    }
    if action == feature_sets.HOLD:
        if coverage.gaps:
            record["hold_reason"] = coverage.reasons()
            sys.stderr.write(f"set {feature_set} is held: run {settings.run}: {'; '.join(sorted({words for _, words in coverage.gaps.values()}))}\n")
        if not holds.write_new(HOLD_NAME, settings.run, hold) and holds.read(HOLD_NAME, settings.run) != hold:
            raise ReadError(f"run {settings.run} already has an online hold record with other content")
    elif action == feature_sets.LOAD:
        if coverage.covered:
            record[COVERS_NAME] = list(coverage.covered)
        record["load_id"] = loader(replace(request, covers=coverage.covered))
    return record


def check_newest(feature_set: str, run: str, newest_run: Callable[[str], str]) -> None:
    """Refuse a run that is not the newest committed run of its set: its table is no longer the set's data."""
    newest = newest_run(feature_set)
    if newest != run:
        raise ReadError(f"run {run} is not the newest committed run of set {feature_set} ({newest}): its held load is superseded")


def check_production(request: LoadRequest, production: Callable[[], Mapping[str, str | None]], extension: Extension = no_extension) -> tuple[str, ...]:
    """The other schemas of the set's Production models that the run's table extends. Refused while any Production model of the set is on a schema that is
    neither the run's nor one of these, and while a promotion is unresolved (``production`` raises)."""
    set_hash, models = request.set_schema_sha256, production()
    others = {value for value in models.values() if not online.serves_schema(value, set_hash)}
    coverage = extension(request, others) if others else Coverage()
    differing = {hai_type: value for hai_type, value in sorted(models.items()) if not online.serves_schema(value, set_hash, coverage.covered)}
    if differing:
        named = ", ".join(f"{hai_type} ({value or 'no schema hash'})" for hai_type, value in differing.items())
        compared = f" that the run does not extend ({coverage.reasons()})" if coverage.gaps else ""
        raise ReadError(
            f"set {request.feature_set} stays held: the Production models of {named} are on another schema than run {request.run} ({set_hash}){compared}; "
            "release it once every Production model of the set is trained on this schema"
        )
    return coverage.covered


def record_problems(record: Mapping[str, Any], expected: Mapping[str, Any], text_fields: Sequence[str]) -> list[str]:
    """The fields of a stored record that do not equal what is expected, and the text fields that are missing or empty, by name. ``true`` and ``1.0`` are not
    ``1``."""
    problems = [name for name, value in expected.items() if type(record.get(name)) is not type(value) or record.get(name) != value]
    problems += [name for name in text_fields if not isinstance(record.get(name), str) or not record[name]]
    return sorted(set(problems))


def hold_problems(hold: Mapping[str, Any], identity: Mapping[str, Any]) -> list[str]:
    """The fields of a stored hold that do not fit the run, by name. They are the fields that the acceptance check of the run reads: the identity, and the
    schema hashes of the Production models, of which one at least is not the run's."""
    names = hold.get("production_set_schema_sha256")
    known = isinstance(names, list) and all(item is None or (isinstance(item, str) and SHA256.fullmatch(item)) for item in names)
    differs = known and any(item != identity["set_schema_sha256"] for item in names or ())
    return record_problems(hold, identity, ()) + ([] if differs else ["production_set_schema_sha256"])


def direct_load_record(feature_set: str, run: str, mode: str, set_hash: str, holds: HoldStore) -> dict[str, Any]:
    """The ``feast_materialize.json`` of a run that loaded the set online itself, or a refusal that names the fields that do not fit the request.

    The record must be the successful load that ``set_materialize`` writes: its set, run, mode, step and set schema hash equal the request's, its base run is a
    run ID and its load ID is text."""
    record = holds.read(MATERIALIZE_NAME, run)
    if record is None:
        raise ReadError(f"run {run} has no online hold record and no {MATERIALIZE_NAME}, so there is nothing to release")
    expected = {"step": "materialize", "feature_set": feature_set, "run_id": run, "mode": mode, "online": feature_sets.LOAD, "set_schema_sha256": set_hash}
    problems = record_problems(record, expected, ("load_id", "base_run"))
    if not problems and not reads.STORED_RUN.fullmatch(record["base_run"]):
        problems = ["base_run"]
    if problems:
        raise ReadError(
            f"run {run} has no online hold record and its {MATERIALIZE_NAME} is not a successful load of set {feature_set} for this request "
            f"(fields that do not fit: {', '.join(problems)}), so there is nothing to release"
        )
    return record


def release(
    feature_set: str,
    run: str,
    *,
    schema: dict[str, Any],
    schema_sha256: str,
    holds: HoldStore,
    loader: OnlineLoader,
    newest_run: Callable[[str], str],
    production: Callable[[], Mapping[str, str | None]],
    direct_mode: str | None = None,
    extension: Extension = no_extension,
) -> dict[str, Any]:
    """Load the held run of a set online and record the release. A run that was released returns its release record and loads nothing again.

    ``newest_run`` returns the newest committed run of the set: an older held run is refused, because its table is no longer the set's data.
    ``production`` returns the schema hash of each Production model of the set by infection type (``production_reader``). While any of them differs from the
    run's schema hash the release is refused by name and the hold stays, so no model is served online features of another schema: a new schema waits until
    every consumer of the set has promoted a model trained on it. The one exception is a schema that the run's table is proved to extend (``extension``): a
    model on it reads its own columns from the new rows, so it does not refuse and the load names it.

    A cached release record is returned only when it is this hold's: its set, run, base run and set schema hash equal the hold's and it names a load.
    A set loader that can recover (``SetLoader``) is asked for a finished load of the request before it loads: a retry after the load finished and the receipt
    write failed records that load and loads nothing again.

    A run without a hold is accepted when ``direct_mode`` is given and the run's own ``feast_materialize.json`` is a successful load of the set in that mode
    (the run's schema equalled or extended the Production model's, so nothing was held). It is checked like a held run (newest run, Production models) and
    loads nothing; the record returned is that load record. A covered schema must be one that this record names, because its load wrote the marker."""
    if feature_sets.checked(feature_set) not in feature_sets.MODEL_SETS or not schema["model_sets"][feature_set]["online"]:
        raise ReadError(f"set {feature_set} is not an online model set: only m1, m2 and m4 have a held online load")
    hold = holds.read(HOLD_NAME, run)
    if hold is None:
        if direct_mode is None:
            raise ReadError(f"run {run} has no online hold record, so there is nothing to release")
        loaded = direct_load_record(feature_set, run, direct_mode, feature_schema.set_schema_sha256(feature_set, schema=schema), holds)
        check_newest(feature_set, run, newest_run)
        covers = check_production(LoadRequest(feature_set, run, str(loaded["base_run"]), str(loaded["set_schema_sha256"])), production, extension)
        named = loaded.get(COVERS_NAME)
        missing = sorted(set(covers) - set(named if isinstance(named, list) else ()))
        if missing:
            raise ReadError(f"the online load of run {run} does not name schema {', '.join(missing)} of a Production model of set {feature_set}")
        return loaded
    if hold.get("feature_set") != feature_set:
        raise ReadError(f"the hold of run {run} belongs to set {hold.get('feature_set')}, not to set {feature_set}")
    if hold.get("run_id") != run:
        raise ReadError(f"the hold stored for run {run} names run {hold.get('run_id')}")
    released = holds.read(RELEASE_NAME, run)
    if released is not None:
        return bound_release(released, hold, feature_set, run)
    check_newest(feature_set, run, newest_run)
    set_hash = feature_schema.set_schema_sha256(feature_set, schema=schema)
    if hold.get("set_schema_sha256") != set_hash:
        raise ReadError(f"the schema of set {feature_set} changed since run {run} was held")
    request = LoadRequest(feature_set, run, str(hold["base_run"]), set_hash)
    request = replace(request, covers=check_production(request, production, extension))
    recovered = loader.recover(request) if isinstance(loader, SetLoader) else None
    load_id = recovered if recovered else loader(request)
    record = {
        "schema": 1,
        "feature_set": feature_set,
        "run_id": run,
        "base_run": hold["base_run"],
        "set_schema_sha256": set_hash,
        "feature_schema_sha256": schema_sha256,
        "load_id": load_id,
    }
    if holds.write_new(RELEASE_NAME, run, record):
        return record
    stored = holds.read(RELEASE_NAME, run)
    if stored is None:
        raise ReadError(f"the release record of run {run} cannot be read back")
    return bound_release(stored, hold, feature_set, run)


def bound_release(released: Mapping[str, Any], hold: Mapping[str, Any], feature_set: str, run: str) -> dict[str, Any]:
    """The stored release record of a hold, or a refusal when it is not that hold's release: another set, run, base run or schema hash, or no load ID."""
    expected = {
        "feature_set": feature_set,
        "run_id": run,
        "base_run": hold.get("base_run"),
        "set_schema_sha256": hold.get("set_schema_sha256"),
    }
    problems = record_problems(released, expected, ("load_id", "base_run", "set_schema_sha256"))
    if problems:
        raise ReadError(f"the release record of run {run} is not the release of its hold (fields that do not fit: {', '.join(problems)}); nothing was loaded")
    return dict(released)


def newest_set_run(catalog: reads.IcebergCatalog, namespace: str, feature_set: str, schema: Mapping[str, Any]) -> str:
    """The newest committed run that publishes the set's table."""
    runs = committed_runs(catalog, namespace, feature_set, schema)
    if not runs:
        raise ReadError(f"no committed run publishes {schema['model_sets'][feature_set]['table']}")
    return runs[0]


def records_bucket(settings: feast_job.JobSettings) -> str:
    """The data bucket that holds the Production records: the bucket of an S3 registry (the AWS profile), else the deployment file's bucket."""
    location = urllib.parse.urlparse(settings.registry_path)
    return location.netloc if location.scheme == "s3" and location.netloc else reads.deployment_bucket()


def unresolved_promotion(client: Any, bucket: str, models: Mapping[str, str]) -> dict[str, int]:
    """The newest lease generation that closed as a promotion of each model by infection type (0 for a model never promoted), or ReadError while a promotion
    is unresolved. A generation that closed as void moved no alias, so it needs no Production record and is passed over.

    The promote action moves the ``production`` alias before it writes the Production record, so a promotion that failed or was abandoned in between leaves
    the newest record naming the schema production held before. A generation that is open is such a promotion, whatever the set of its version, so any open
    generation of any model refuses (owner decision "Features reader refuses an unresolved promotion", Nov 10 2026). Only the listing is read, never a lease
    record."""
    newest: dict[str, int] = {}
    for hai_type in sorted(models):
        try:
            found = promote_lease.generations(client, bucket, models[hai_type])
        except promote_receipt.ReceiptError as error:
            raise ReadError(f"the promotion leases cannot be read: {error}") from None
        opened = sorted(generation for generation, closed in found.items() if not closed)
        if opened:
            raise ReadError(
                f"the promotion of {models[hai_type]} ({hai_type}) is unresolved: lease generation {opened[-1]} is open, so production may not match its "
                "newest Production record. Retry the promotion run, or resolve it with python -m scripts.training.promote_owner resolve, then run this again"
            )
        newest[hai_type] = promote_lease.newest_promotion(found)
    return newest


def stored_production(client: Any, bucket: str, feature_set: str) -> dict[str, str | None]:
    """The schema hash of each Production model of the set by infection type, from the newest Production record of each type in the data bucket.

    The leases are listed first (``unresolved_promotion``). Then the newest record of every type must be the record of its model's newest promotion:
    a generation that closed without its record (a promotion the owner abandoned after the alias request) or a record newer than every generation the
    listing showed (a promotion that ran in between) is refused, so no older Production state decides the load or the release. With no generation and no
    record for any model, nothing is in production and the set loads (the first release)."""
    names = json.loads(feature_sets.MODEL_CONTRACT.read_text())["registered_models"]
    closed = unresolved_promotion(client, bucket, names)
    try:
        records = production_record.current(client, bucket, names)
    except promote_receipt.ReceiptError as error:
        raise ReadError(f"the Production records cannot be read: {error}") from None
    for hai_type, record in records.items():
        generation = int(record["generation"]) if record is not None else 0
        if generation == closed[hai_type]:
            continue
        if generation < closed[hai_type]:
            raise ReadError(
                f"lease generation {closed[hai_type]} of {names[hai_type]} ({hai_type}) closed with no Production record, so production may not match its "
                "newest record. A completed promotion of the model writes its record and ends this refusal"
            )
        raise ReadError(
            f"the Production record of {hai_type} has generation {generation}, newer than lease generation {closed[hai_type]} of {names[hai_type]}: "
            "a promotion ran while the records were read. Run this again"
        )
    return feature_sets.production_models(records, feature_set)


def production_reader(settings: feast_job.JobSettings, feature_set: str) -> Callable[[], dict[str, str | None]]:
    """Read the Production models of the set from the leases and records in the data bucket when called (the task role lists the lease prefix of each model
    under ``promote/models/`` and reads ``promote/production/`` only)."""
    return lambda: stored_production(promote_receipt.s3_client(), records_bucket(settings), feature_set)


def hold_store(settings: feast_job.JobSettings, environ: Mapping[str, str]) -> HoldStore:
    """The store a release reads and writes: the data bucket's run prefix for a real run, the run folder for a fixture run.

    The AWS profile takes the bucket from ``DATA_BUCKET_NAME`` (a release or reload launch writes no deployment file); the local profile reads the file."""
    if settings.mode == "publish_fixture":
        return RunFolderStore(settings.folder, settings.run)
    from scripts.features import feast_aws

    region = settings.region or environ.get("AWS_REGION")
    bucket = reads.environment_bucket(environ) if feast_aws.selected_profile(environ) == "aws" else reads.deployment_bucket()
    return S3HoldStore(importlib.import_module("boto3").client("s3", region_name=region), bucket)


def run_set_apply(
    settings: feast_job.JobSettings,
    environ: MutableMapping[str, str],
    feature_set: str,
    *,
    backend: feast_job.FeastBackend | None = None,
    lease: feast_job.Lease | None = None,
    schema: tuple[dict[str, Any], str] | None = None,
    session: Callable[[], contextlib.AbstractContextManager[reads.IcebergCatalog]] | None = None,
) -> dict[str, Any]:
    """The apply step of a model set: the record is written to ``feast_apply.json`` after the apply returned."""
    deadline = reads.monotonic_deadline(feast_job.JOB_SECONDS)
    document, schema_sha256 = schema if schema is not None else reads.read_schema()
    writer_lease = lease if lease is not None else feast_job.protocol_lease(environ, deadline, settings.run)
    with session() if session is not None else feast_job.catalog_session(settings, environ) as catalog:
        record = set_apply(
            catalog,
            settings,
            feature_set,
            schema=document,
            schema_sha256=schema_sha256,
            backend=backend if backend is not None else feast_job.FeastRepository(),
            lease=writer_lease,
            deadline=deadline,
        )
    feast_job.write_record(settings.folder / feast_job.RECORD_NAME, record)
    return record


def run_set_materialize(
    settings: feast_job.JobSettings,
    environ: MutableMapping[str, str],
    feature_set: str,
    *,
    schema: tuple[dict[str, Any], str] | None = None,
    production: Production | None = None,
    loader: OnlineLoader | None = None,
    holds: HoldStore | None = None,
    session: Session | None = None,
) -> dict[str, Any]:
    """The materialize step of a set: decide online, offline or hold, and write ``feast_materialize.json``. ``session`` replaces the local profile's catalog
    session, for a ``loader`` that shares it."""
    document, schema_sha256 = schema if schema is not None else reads.read_schema()
    base_run = base_run_of(settings.folder) if feature_set in feature_sets.MODEL_SETS else ""
    with shared_session(session if session is not None else functools.partial(feast_job.catalog_session, settings, environ)) as shared:
        record = set_materialize(
            settings,
            feature_set,
            schema=document,
            schema_sha256=schema_sha256,
            base_run=base_run,
            production=production if production is not None else (lambda: list(production_reader(settings, feature_set)().values())),
            loader=loader if loader is not None else online_loader(settings, environ, schema=(document, schema_sha256), session=shared),
            holds=holds if holds is not None else RunFolderStore(settings.folder, settings.run),
            extension=schema_extension(settings, environ, document, shared),
            earlier=earlier_hold(settings, environ),
        )
    feast_job.write_record(settings.folder / "feast_materialize.json", record)
    return record
