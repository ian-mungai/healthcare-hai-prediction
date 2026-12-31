"""E2E of the owner's layer acceptance command: two real-shaped runs per layer, a good record that passes and each planted defect refused by name.

    .venv/bin/python -m scripts.lakehouse.run_layer_acceptance_e2e --out <NEW_DIRECTORY>

Every run, code digest, launch record and instance ID in this suite is SYNTHETIC and stays in its isolated SYNTHETIC fixture folder.
The records have the shapes the driver writes (``layer_run.bundle``, ``gold_export.export_sealed``, ``gold_publish.publish_candidates``,
``reconcile_candidates``, ``catalog_backup``, ``commit_receipt``, ``silver_publish.record_committed``, ``feast_job.apply`` and
``feast_materialize.run_materialize``) with the tables of the frozen publish contract.
The input listing digest comes from the driver's own ``layer_run.input_listing`` over a fake bucket. The describe output holds the overrides that
``job_overrides`` writes. Every defect case copies a good run, breaks one thing and requires the report to fail the check that names it."""

from __future__ import annotations

import argparse
import contextlib
import functools
import hashlib
import importlib
import io
import json
import os
import re
import shutil
import sys
import tarfile
import tempfile
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from unittest import mock

from orchestration import run_manifest
from orchestration.training_contract import model_features_run_id
from scripts.features import feast_job, feast_sets, feature_schema, feature_sets, features_input
from scripts.features.publication_reads import Publication, read_schema, reference_lists
from scripts.lakehouse import gold_publish, layer_run, manifest_source, pins, silver_carry
from scripts.lakehouse import layer_acceptance as acceptance
from scripts.lakehouse.run_silver_carry_cases import CARRIED_REAL_ONLY, STRAY_PLANTS, plant_file, repeated
from scripts.process import run_command

ROOT = Path(__file__).resolve().parents[2]
GIT_IGNORED = acceptance.ignored  # the real check, before the cases replace it with a rule about the scratch folder
SILVER_RUN, OTHER_SILVER_RUN, GOLD_RUN, OTHER_GOLD_RUN, FEATURES_RUN, OTHER_FEATURES_RUN = (
    "silver_abcdef12",
    "silver_fedcba98",
    "silver_0a1b2c3d",
    "silver_3d2c1b0a",
    "silver_1a2b3c4d",
    "silver_4d3c2b1a",
)
BASE_FEATURES_RUN = "features_1a2b3c4d"
MODEL_SET_TAGS = {"m1": "g", "m2": "h", "m3": "i", "m4": "j", "m5": "k", "m6": "l"}
ACCOUNT = "111111111111"
INPUTS = 1500  # more than one page of 1000, so the page structure of the digest is exercised
MARKER = "9x<bad>-fingerprint"
HOST = "i-0123456789abcdef0"
ReportChange = Callable[[dict[str, Any]], object]


@functools.cache
def job_overrides_for(layer: str, run: str, code_run: str, code_sha256: str, input_run: str, feature_set: str = "") -> dict[str, Any]:
    """The container overrides that ``scripts.orchestration.job_overrides`` writes for a real task of the layer, which runs the code of ``code_run``."""
    arguments = ["-m", "scripts.orchestration.job_overrides", "--job", layer, "--run", run, "--code-run", code_run, "--code-sha256", code_sha256]
    arguments += ["--polaris-uri", "http://10.0.1.20:8181/api/catalog"] + (["--input-run", input_run] if input_run else [])
    if feature_set:
        arguments += ["--feature-set", feature_set]
    result = run_command(sys.executable, arguments, cwd=ROOT, env={**os.environ, "PYTHONPATH": str(ROOT)}, timeout=60)
    if result.returncode != 0:
        raise RuntimeError("the override generator failed")
    return json.loads(result.stdout)


def h(*parts: str) -> str:
    return hashlib.sha256(":".join(parts).encode()).hexdigest()


def revision() -> str:
    return run_command("git", ["rev-parse", "HEAD"], cwd=ROOT, timeout=30).stdout.strip()


REVISION = revision()


def frozen_text(path: str) -> str:
    return run_command("git", ["show", f"{REVISION}:{path}"], cwd=ROOT, timeout=30).stdout


def frozen(path: str) -> Any:
    return json.loads(frozen_text(path))


PINS_FILE = "scripts/lakehouse/pins.py"
FEATURE_SCHEMA_FILE = "data_contracts/features/feature_schema.json"
ARCHIVE_PATHS = manifest_source.FILES
# The pin code of the revision before the stored copies were pinned: it has no pin policy constant and always pins the file metadata table.
LEGACY_UNPINNED = ("column_map", "file_periods", "file_preambles", "stored_copies")  # the loader tables that the legacy pin code did not pin
LEGACY_PINS_CODE = 'def pinned_tables(mapped, declared):\n    return sorted((mapped & declared) | {"file_metadata"})\n'


def drop_key(key: str, document: dict[str, Any]) -> None:
    """Remove ``key`` from a record that ``edit`` loaded."""
    document.pop(key)


def pins_code(legacy: bool) -> str:
    """The pin code a staged archive's manifest is made from: this checkout's (not committed yet) or the legacy code of the earlier revision."""
    return LEGACY_PINS_CODE if legacy else (ROOT / PINS_FILE).read_text()


@functools.cache
def archive_for(
    tag: str,
    commit: str,
    edited: str = "",
    legacy_pins: bool = False,
    broken_pins: bool = False,
    bare: bool = False,
    include_schema: bool = False,
) -> bytes:
    """The staged ``code.tar.gz`` of a run as ``scripts.lakehouse.code_archive`` writes it for the contract files and the run manifest: the commit ID is the
    global pax comment and a member named for the tag makes the digest differ between runs. ``edited`` names a contract file whose text the archive changes (the
    manifest is made from the edited text). ``broken_pins`` writes a manifest whose pin list is not what its own declarations give, ``bare`` writes no manifest
    and ``include_schema`` adds ``data_contracts/features/feature_schema.json``."""
    texts = {path: pins_code(legacy_pins) if path == PINS_FILE else frozen_text(path) for path in ARCHIVE_PATHS}
    if edited:
        document = json.loads(texts[edited])
        document["publish"]["tables"] = dict(list(document["publish"]["tables"].items())[:-1])
        texts[edited] = json.dumps(document)
    manifest = manifest_source.from_texts(commit if run_manifest.REVISION.fullmatch(commit) else "0" * 40, texts).as_dict()
    manifest["git_revision"] = commit
    if broken_pins:
        manifest["pin_tables"] = manifest["pin_tables"][:-1]
    extra = {FEATURE_SCHEMA_FILE: frozen_text(FEATURE_SCHEMA_FILE)} if include_schema else {}
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": commit}) as tar:
        members = {run_manifest.MANIFEST_NAME: json.dumps(manifest, indent=2, sort_keys=True) + "\n", **texts, **extra, f"run_tag/{tag}": tag}
        for path, text in members.items():
            if bare and path == run_manifest.MANIFEST_NAME:
                continue
            body = text.encode()
            info = tarfile.TarInfo(path)
            info.size = len(body)
            tar.addfile(info, io.BytesIO(body))
    return stream.getvalue()


CONTRACT_TABLES = {
    "silver": sorted(frozen("data_contracts/lakehouse/silver_publish.json")["publish"]["tables"]),
    "gold": sorted(frozen("data_contracts/lakehouse/gold_contract.json")["publish"]["tables"]),
    "features": sorted(frozen("data_contracts/lakehouse/features_publish.json")["publish"]["tables"]),
}
BRONZE_TABLES = pins.pinned_tables(
    {entry["table"] for entry in frozen(manifest_source.BRONZE_MAP)["tables"]}, pins.declared_sources(frozen_text(manifest_source.SOURCES))
)
FEATURE_SCHEMA_DOC = frozen(FEATURE_SCHEMA_FILE)
FEATURE_SCHEMA_SHA256 = hashlib.sha256(frozen_text(FEATURE_SCHEMA_FILE).encode()).hexdigest()  # publication_reads.read_schema: the hash of the file's bytes
FEAST_VIEWS = sum(len({reference.split(":", 1)[0] for reference in references}) for references in reference_lists(FEATURE_SCHEMA_DOC)) + len(
    FEATURE_SCHEMA_DOC["model_sets"]
)
FEAST_OBJECTS = {"entity": 1, "feature_view": FEAST_VIEWS, "data_source": FEAST_VIEWS}  # the repository registers every view in every run


@dataclass(frozen=True)
class Spec:
    """One run: its layer, its ID, a tag that makes its digests differ from another run's and the tables it publishes."""

    layer: str
    run: str
    tag: str
    tables: tuple[str, ...]
    code: str = ""
    revision: str = REVISION
    edited: str = ""
    legacy_pins: bool = (
        False  # the run's revision is one before the stored copies were pinned: its archive holds the legacy pin code and its pin lacks that table
    )
    broken_pins: bool = False  # the archive's run manifest lists a pin table fewer than its own declarations give
    bare: bool = False  # the archive holds no run manifest
    code_run: str = ""  # the run whose staged code the job ran: a pipeline run's ingestion run; empty is the run itself (a hand-started run)
    feature_set: str = ""  # features only: empty is the single path, else base or a model set (m1 to m6)
    include_schema: bool = False  # include data_contracts/features/feature_schema.json in the staged archive (features runs)
    online: str = ""  # model set only: hold makes a Production model of another schema, so the online load is held

    @property
    def is_model_set(self) -> bool:
        return self.layer == "features" and self.feature_set in feature_sets.MODEL_SETS

    @property
    def job_name(self) -> str:
        return f"features_{self.feature_set}" if self.is_model_set else self.layer

    @property
    def archive(self) -> bytes:
        return archive_for(self.tag, self.revision, self.edited, self.legacy_pins, self.broken_pins, self.bare, self.include_schema)

    @property
    def pinned(self) -> list[str]:
        return [name for name in BRONZE_TABLES if not (self.legacy_pins and name in LEGACY_UNPINNED)]

    @property
    def code_sha256(self) -> str:
        return self.code or hashlib.sha256(self.archive).hexdigest()

    @property
    def code_run_id(self) -> str:
        return self.code_run or self.run

    @property
    def sealed(self) -> str:
        return h(self.tag, "sealed")


@dataclass
class Env:
    root: Path
    spec: Spec
    producer: Env | None = None

    @property
    def evidence(self) -> Path:
        return self.root / "evidence"

    @property
    def source(self) -> Env:
        """The run of the layer below that this run reads. A silver run has none."""
        if self.producer is None:
            raise RuntimeError("this run has no producer")
        return self.producer


def spec(
    layer: str,
    run: str,
    tag: str,
    tables: tuple[str, ...] | None = None,
    *,
    feature_set: str = "",
    include_schema: bool | None = None,
    online: str = "",
) -> Spec:
    if tables is None:
        if layer == "features" and feature_set in feature_sets.MODEL_SETS:
            tables = (FEATURE_SCHEMA_DOC["model_sets"][feature_set]["table"],)
        else:
            tables = tuple(CONTRACT_TABLES[layer])
    return Spec(
        layer,
        run,
        tag,
        tuple(tables),
        feature_set=feature_set,
        include_schema=(layer == "features") if include_schema is None else include_schema,
        online=online,
    )


def write(path: Path, document: Any) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = (json.dumps(document, indent=2, sort_keys=True) + "\n").encode()
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class FakeBucket:
    """The version listing of a bucket as ``list_object_versions`` pages it: 1000 entries a page in key order."""

    def __init__(self, entries: list[dict[str, Any]]) -> None:
        self.entries = entries

    def list_object_versions(self, Bucket: str, Prefix: str, KeyMarker: str | None = None, VersionIdMarker: str | None = None) -> dict[str, Any]:
        held = [item for item in self.entries if item["Key"].startswith(Prefix)]
        start = 0 if KeyMarker is None else next(i for i, item in enumerate(held) if (item["Key"], item["VersionId"]) == (KeyMarker, VersionIdMarker)) + 1
        page = held[start : start + 1000]
        truncated = start + 1000 < len(held)
        result: dict[str, Any] = {
            "Versions": [entry for entry in page if not entry.get("Marker")],
            "DeleteMarkers": [{"Key": entry["Key"], "VersionId": entry["VersionId"]} for entry in page if entry.get("Marker")],
            "IsTruncated": truncated,
        }
        if truncated:
            result |= {"NextKeyMarker": page[-1]["Key"], "NextVersionIdMarker": page[-1]["VersionId"]}
        return result


def input_entries(item: Spec) -> list[dict[str, Any]]:
    """The input prefix in listing order: INPUTS versions and three historical delete markers of keys that were deleted before the run."""
    prefix = acceptance.INPUT_PREFIX[item.layer]
    versions = [
        {"Key": f"{prefix}f{index:05d}", "VersionId": f"v{h(item.tag, str(index))[:8]}", "ETag": f'"{h(item.tag, str(index))[:32]}"', "Size": 100 + index}
        for index in range(INPUTS)
    ]
    markers = [{"Key": f"{prefix}f{index:05d}x", "VersionId": f"d{h(item.tag, 'marker', str(index))[:8]}", "Marker": True} for index in (10, 1200, 1499)]
    return sorted([*versions, *markers], key=lambda entry: entry["Key"])


def model_set_input_entries(item: Spec, empty: str = "") -> list[dict[str, Any]]:
    """The base table folders of a model set run plus a sibling set table, the ledger and catalog backups."""
    entries = [
        {"Key": f"lakehouse/features/{table}/{name}", "VersionId": h(item.tag, table, name)[:8], "ETag": f'"{h(item.tag, table, name)[:32]}"', "Size": 10}
        for table in [*CONTRACT_TABLES["features"], "feature_matrix_m2", "publish_runs", "catalog_backups"]
        for name in ("data/a.parquet", "metadata/b.json")
        if table != empty
    ]
    entries.append({"Key": f"lakehouse/features/{CONTRACT_TABLES['features'][0]}/data/z.parquet", "VersionId": "old", "Marker": True})
    return sorted(entries, key=lambda entry: entry["Key"])


def cli_listing(entries: list[dict[str, Any]]) -> dict[str, Any]:
    """The ``--query`` shape of ``aws s3api list-object-versions`` that the doc saves: versions and delete markers apart."""
    versions = [{"key": i["Key"], "version": i["VersionId"], "etag": i["ETag"], "bytes": i["Size"]} for i in entries if not i.get("Marker")]
    deleted = [{"key": i["Key"], "version": i["VersionId"]} for i in entries if i.get("Marker")]
    return {"versions": versions, "deleted": deleted or None}


def write_set_materialize(env: Env, base_run: str, load_id: str) -> None:
    """The materialize record of base or a model set, and the hold of a held set, as ``feast_sets.set_materialize`` writes them. No online store is used."""
    item, folder = env.spec, env.evidence
    record = feast_sets.set_materialize(
        feast_job.JobSettings("materialize", item.run, "real", folder, "", ""),
        item.feature_set,
        schema=FEATURE_SCHEMA_DOC,
        schema_sha256=FEATURE_SCHEMA_SHA256,
        base_run=base_run,
        production=lambda: [h(item.tag, "production_schema")] if item.online == feature_sets.HOLD else [],
        loader=lambda request: load_id,
        holds=feast_sets.RunFolderStore(folder, item.run),
    )
    feast_job.write_record(folder / acceptance.FEAST_LOAD, record)


def build_records(env: Env) -> None:
    """The run folder the layer upload leaves: every record has the shape the driver writes and every digest link holds."""
    item, folder = env.spec, env.evidence
    namespace = {"silver": "silver", "gold": "gold", "features": "features"}[item.layer]
    run, sealed = item.run, item.sealed
    if item.is_model_set:
        entries = model_set_input_entries(item)
        listing = layer_run.input_record(layer_run.Job("features", run, "real", env.root, feature_set=item.feature_set), FakeBucket(entries), "bucket")
    else:
        entries = input_entries(item)
        listing = layer_run.input_listing(FakeBucket(entries), "bucket", acceptance.INPUT_PREFIX[item.layer])
    layer_run_record: dict[str, Any] = {  # layer_run.bundle
        "run_id": run,
        "layer": item.layer,
        "mode": "real",
        "code_run": item.code_run_id,
        "code_sha256": item.code_sha256,
        "git_revision": item.revision,
        "source_sha256": h(item.tag, "source"),
        "input_objects": {name: {"version_id": "v1", "etag": '"e"', "bytes": 10} for name in layer_run.STAGED_INPUTS},
        "input_listing": listing,
    }
    if item.feature_set:
        layer_run_record["feature_set"] = item.feature_set
    write(folder / "layer_run.json", layer_run_record)
    tables = {
        name: {"rows": 10 + i, "columns": [["id", "BIGINT"]], "merge_key": ["id"], "file": f"{name}.parquet", "file_sha256": h(item.tag, name), "bytes": 99}
        for i, name in enumerate(item.tables)
    }
    manifest = write(
        folder / "publish/export/manifest.json", {"schema": 1, "run_id": run, "sealed_sha256": sealed, "in_container_sha256": sealed, "tables": tables}
    )
    write(  # gold_export.export_sealed
        folder / "publish/consumer_result.json",
        {"schema": 1, "run_id": run, "expected_sha256": sealed, "in_container_sha256": sealed, "exported": True, "manifest_sha256": manifest},
    )
    snapshots = {name: 4000 + i + ord(item.tag) * 100 for i, name in enumerate(item.tables)}
    candidates = write(
        folder / "publish/candidates.json",
        {  # gold_publish.publish_candidates
            "schema": 1,
            "run_id": run,
            "mode": "real",
            "namespace": namespace,
            "branch": f"run_{run}",
            "sealed_sha256": sealed,
            "export_manifest_sha256": manifest,
            "fingerprint_version": gold_publish.FINGERPRINT_VERSION,
            "bases": {name: 1 for name in item.tables},
            "tables": {
                name: {
                    "candidate_snapshot_id": snapshots[name],
                    "rows": 10 + i,
                    "base_snapshot_id": 1,
                    "export_rows": 10 + i,
                    "export_fingerprint": str(7000 + i),
                    "fingerprinted_snapshot_id": None,
                }
                for i, name in enumerate(item.tables)
            },
            "complete": True,
        },
    )
    reconciled = {
        name: {  # gold_publish.reconcile_candidates
            "candidate_snapshot_id": snapshots[name],
            "rows": 10 + i,
            "export_rows": 10 + i,
            "manifest_rows": 10 + i,
            "fingerprint": str(7000 + i),
            "export_fingerprint": str(7000 + i),
            "main_snapshot_id": 1,
            "main_unchanged": True,
            "equal": True,
        }
        for i, name in enumerate(item.tables)
    }
    reconcile = write(
        folder / "publish/reconcile.json",
        {
            "schema": 1,
            "run_id": run,
            "candidates_sha256": candidates,
            "fingerprint_version": gold_publish.FINGERPRINT_VERSION,
            "tables": reconciled,
            "pass": True,
        },
    )
    backup = write(  # gold_publish.catalog_backup
        folder / "publish/backup.json",
        {
            "schema": 1,
            "run_id": run,
            "reconcile_sha256": reconcile,
            "name": f"catalog_backup_{run}.json",
            "backup_sha256": h(item.tag, "backup"),
            "read_back": True,
        },
    )
    write(
        folder / "publish/commit.json", {"schema": 1, "run_id": run, "backup_sha256": backup, "snapshot_set": snapshots, "state": "committed"}
    )  # commit_receipt
    if item.layer == "silver":
        write(folder / "pins.json", {name: str(900 + i) for i, name in enumerate(item.pinned)})
        write(
            folder / "silver_snapshot.json", {"schema": 1, "run_id": run, "mode": "real", "namespace": "silver", "snapshot_set": snapshots}
        )  # record_committed
    elif item.is_model_set:
        base_commit: dict[str, Any] = (
            json.loads((env.producer.evidence / "publish/commit.json").read_text()) if env.producer else {"run_id": "", "snapshot_set": {}}
        )
        base_apply: dict[str, Any] = (
            json.loads((env.producer.evidence / "feast_apply.json").read_text()) if env.producer else {"publication": {"committed_at": ""}}
        )
        base_snapshots = base_commit["snapshot_set"]
        matrices = {name: base_snapshots[name] for name in features_input.base_tables(FEATURE_SCHEMA_DOC) if name in base_snapshots}
        row_digest = feature_sets.base_row_digest(
            {"run_id": base_commit["run_id"], "committed_at": base_apply["publication"]["committed_at"], "snapshot_set": base_snapshots, "base_run": None}
        )
        write(
            folder / "base_pins.json",
            {
                "schema": 1,
                "run_id": run,
                "mode": "real",
                "namespace": "features",
                "source_run_id": base_commit["run_id"],
                "snapshot_set": matrices,
                "base_row_sha256": row_digest,
            },  # features_input.pin_base
        )
    else:
        source = {"gold": "silver_snapshot.json", "features": "publish/commit.json"}[item.layer]
        producer = json.loads((env.producer.evidence / source).read_text()) if env.producer else {"run_id": "", "snapshot_set": {}}
        write(
            folder / acceptance.PIN_FILE[item.layer],
            {
                "schema": 1,
                "run_id": run,
                "mode": "real",
                "namespace": "silver" if item.layer == "gold" else "gold",
                "source_run_id": producer["run_id"],
                "snapshot_set": producer["snapshot_set"],
            },  # silver_publish.pin and features_input.pin
        )
    if item.layer == "features":
        snapshot_record: dict[str, Any] = {"schema": 1, "run_id": run, "mode": "real", "namespace": "features", "snapshot_set": snapshots}
        if item.feature_set:
            snapshot_record["feature_set"] = item.feature_set
        if item.is_model_set:
            snapshot_record["base_run"] = env.producer.spec.run if env.producer else ""
        write(folder / "features_snapshot.json", snapshot_record)
        publication = Publication("features", run, "2026-11-02T09:00:00+00:00", snapshots)
        load_id = str(uuid.UUID(h(item.tag, "load")[:32], version=4))  # online_protocol.run_load
        if item.is_model_set:
            base_run = env.producer.spec.run if env.producer else ""
            base_commit_doc: dict[str, Any] = json.loads((env.producer.evidence / "publish/commit.json").read_text()) if env.producer else {"snapshot_set": {}}
            base_pub = Publication("features", base_run, "2026-11-02T09:00:00+00:00", base_commit_doc["snapshot_set"])
            set_hash = feature_schema.set_schema_sha256(item.feature_set, schema=FEATURE_SCHEMA_DOC)
            write(
                folder / "feast_apply.json",
                {  # feast_sets.set_apply
                    "schema": 1,
                    "step": "apply",
                    "run_id": run,
                    "mode": "real",
                    "namespace": "features",
                    "feature_set": item.feature_set,
                    "base_run": base_run,
                    "publication": {
                        "run_id": run,
                        "committed_at": publication.committed_at,
                        "tables": len(snapshots),
                        "snapshot_set_sha256": publication.snapshot_set_sha256,
                    },
                    "base_publication": {
                        "run_id": base_run,
                        "tables": len(base_pub.snapshot_set),
                        "snapshot_set_sha256": base_pub.snapshot_set_sha256,
                    },
                    "feature_schema_sha256": FEATURE_SCHEMA_SHA256,
                    "set_schema_sha256": set_hash,
                    "feast_version": "0.67.0",
                    "objects": FEAST_OBJECTS,
                    "object_list_sha256": h(item.tag, "objects"),
                },
            )
            write_set_materialize(env, base_run, load_id)
        else:
            write(
                folder / "feast_apply.json",
                {  # feast_job.apply
                    "schema": 1,
                    "step": "apply",
                    "run_id": run,
                    "mode": "real",
                    "namespace": "features",
                    "publication": {
                        "run_id": run,
                        "committed_at": publication.committed_at,
                        "tables": len(snapshots),
                        "snapshot_set_sha256": publication.snapshot_set_sha256,
                    },
                    "feature_schema_sha256": FEATURE_SCHEMA_SHA256,
                    "feast_version": "0.67.0",
                    "objects": FEAST_OBJECTS,
                    "object_list_sha256": h(item.tag, "objects"),
                },
            )
            if item.feature_set == feature_sets.BASE:
                write_set_materialize(env, "", load_id)
            else:
                write(
                    folder / "feast_materialize.json",
                    {  # feast_materialize.run_materialize
                        "schema": 1,
                        "step": "materialize",
                        "run_id": run,
                        "mode": "real",
                        "publication": {"run_id": run, "snapshot_set_sha256": publication.snapshot_set_sha256},
                        "feature_schema_sha256": FEATURE_SCHEMA_SHA256,
                        "load_id": load_id,
                        "entities": 12,
                    },
                )
    root = env.root
    write(root / "before.json", cli_listing(entries + [{"Key": f"lakehouse/run_stage/{run}/inputs/code.tar.gz", "VersionId": "s1", "ETag": '"s"', "Size": 5}]))
    added = [
        {"Key": f"{acceptance.WRITE_PREFIXES[item.layer][0]}table/data.parquet", "VersionId": "n1", "ETag": '"n"', "Size": 9},
        {"Key": f"lakehouse/layer_runs/{item.layer}/{run}/layer_run.json", "VersionId": "n2", "ETag": '"n"', "Size": 9},
    ]
    after = json.loads((root / "before.json").read_text())
    after["versions"] += cli_listing(added)["versions"]
    write(root / "after.json", after)
    overrides = job_overrides_for(item.layer, run, item.code_run_id, item.code_sha256, env.producer.spec.run if env.producer else "", item.feature_set)
    # describe-tasks lists every container of the task definition: init and the guard have no override and appear by name only
    write_describe(env, {"containerOverrides": [{"name": "init"}, *overrides["containerOverrides"], {"name": "guard"}]})
    write_launch_records(env, task_arn(env))
    (root / "code.sha256").write_text(item.code_sha256 + "\n")
    if hashlib.sha256(item.archive).hexdigest() == item.code_sha256:
        (root / "code.tar.gz").write_bytes(item.archive)
    write(root / "running.json", {"taskArns": []})
    write(root / "host.json", {"desired_capacity": 1, "group_instances": [HOST], "container_instances": [HOST]})  # the host runs while the evidence step does


def task_arn(env: Env) -> str:
    return f"arn:aws:ecs:us-west-2:{ACCOUNT}:task/example_project_cluster_dev/{h(env.spec.tag, 'task')[:32]}"


def write_launch_records(env: Env, arn: str) -> None:
    """The write-once records of the direct ECS launch as ``orchestration.ecs_launch.parse_record`` validates them: the claim of the run and job, then the
    started and end records of its one attempt."""
    run, job, folder = env.spec.run, env.spec.job_name, env.root / "launch"
    common = {"schema_version": 1, "run_id": run, "job": job, "attempt": 1, "at": "2026-10-31T10:00:00Z"}
    bound = {"code_digest": env.spec.code_sha256, "request_hash": "0" * 64, "input_run": env.producer.spec.run if env.producer else "latest"}
    need = {"cpu_units": 3072, "memory_mib": 16384, "scratch_bytes": 1}
    write(folder / "claim.json", {**common, "event": "claim", "bound": bound, "deadline_seconds": 21600, "acceptance": ["publish"], "need": need})
    write(folder / "01/started.json", {**common, "event": "started", "task_arn": arn, "job_started_at": "2026-10-31T10:01:00Z"})
    write(folder / "01/end.json", {**common, "event": "end", "outcome": "succeeded", "exit_code": 0, "reason": "the task finished", "task_arn": arn})


def write_describe(env: Env, overrides: dict[str, Any], definition: str | None = None) -> None:
    layer = env.spec.layer
    containers = [{"name": name, "lastStatus": "STOPPED", "exitCode": 0} for name in acceptance.expected_containers(layer)]
    containers.append(
        {"name": "guard", "lastStatus": "STOPPED", "exitCode": 0}
    )  # the guard container of the task definition, stopped by ECS when the last phase ended
    write(
        env.root / "describe.json",
        {
            "failures": [],
            "tasks": [
                {
                    "taskArn": task_arn(env),
                    "taskDefinitionArn": definition or f"arn:aws:ecs:us-west-2:{ACCOUNT}:task-definition/example_project_job_{env.spec.job_name}_host_dev:7",
                    "createdAt": "2026-10-31T10:00:00.000000-07:00",
                    "lastStatus": "STOPPED",
                    "stopCode": "EssentialContainerExited",
                    "stoppedReason": "Essential container in task exited",
                    "containers": containers,
                    "overrides": overrides,
                }
            ],
        },
    )


def run_cli(arguments: list[str]) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            code = acceptance.main(arguments)
        except SystemExit as stop:
            code = int(stop.code or 0)
        except Exception as crash:  # a crash is not a refusal: it is one failed check with the exit code 70
            code = 70
            err.write(f"crashed: {type(crash).__name__}\n")
    return code, out.getvalue(), err.getvalue()


def report_arguments(env: Env, out: Path) -> list[str]:
    files = {
        "code-digest": "code.sha256",
        "describe": "describe.json",
        "evidence": "evidence",
        "launch-records": "launch",
        "before": "before.json",
        "after": "after.json",
    }
    files |= {"running-tasks": "running.json", "host-status": "host.json"}
    arguments = ["report", "--layer", env.spec.layer, "--run", env.spec.run, "--out", str(out)]
    for flag, name in files.items():
        arguments += [f"--{flag}", str(env.root / name)]
    if env.producer:
        arguments += ["--input-evidence", str(env.producer.evidence), "--input-report", str(env.producer.root / "qualification.json")]
    return arguments


def accept(env: Env) -> tuple[int, list[str], str]:
    """Run the report; returns its exit code, the failed check names and everything the command printed."""
    out = env.root / "qualification.json"
    code, printed, error = run_cli(report_arguments(env, out))
    document = json.loads(out.read_text()) if out.is_file() else {}
    return code, sorted(name for name, ok in document.get("checks", {}).items() if not ok), printed + error + (out.read_text() if out.is_file() else "")


def make(work: Path, name: str, item: Spec, producer: Env | None = None, checked: bool = True) -> Env:
    """Build a run and check it, as the evidence step does for the silver run before gold."""
    env = Env(work / name, item, producer)
    build_records(env)
    if checked:
        code, failed, _ = accept(env)
        if code != 0 or failed:
            raise RuntimeError(f"the good {name} run does not pass: {failed}")
    return env


def edit(path: Path, change: Callable[[Any], object]) -> None:
    document = json.loads(path.read_text())
    change(document)
    path.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n")


def as_decimal(record: dict[str, Any], field: str) -> None:
    """Write a whole number as a decimal of the same value: equal in Python, but no count."""
    record[field] = float(record[field])


def first_snapshot_as_decimal(document: dict[str, Any]) -> None:
    as_decimal(document["snapshot_set"], sorted(document["snapshot_set"])[0])


def rehash(env: Env, relative: str, change: Callable[[Any], object]) -> None:
    """Change a record of the producer and let the producer's report cover the new bytes, so only the check of the changed field can refuse it."""
    edit(env.source.evidence / relative, change)
    edit(env.source.root / "qualification.json", lambda d: d["file_sha256"].update({relative: digest(env.source.evidence / relative)}))


def edit_each(root: Path, names: tuple[str, ...], change: Callable[[Any], object]) -> None:
    for name in names:
        edit(root / name, change)


def empty_sets(env: Env, pin: str) -> None:
    """The gold pin and the silver record it names both hold an empty snapshot set, so the two sets match."""
    edit(env.evidence / pin, lambda d: d.update(snapshot_set={}))
    edit(env.source.evidence / "silver_snapshot.json", lambda d: d.update(snapshot_set={}))


def relink(env: Env) -> None:
    """Rewrite every digest link of the run in order, so a case breaks one rule and not the chain."""
    publish = env.evidence / "publish"
    manifest = digest(publish / "export/manifest.json")
    edit(publish / "consumer_result.json", lambda d: d.update(manifest_sha256=manifest))
    edit(publish / "candidates.json", lambda d: d.update(export_manifest_sha256=manifest))
    edit(publish / "reconcile.json", lambda d: d.update(candidates_sha256=digest(publish / "candidates.json")))
    edit(publish / "backup.json", lambda d: d.update(reconcile_sha256=digest(publish / "reconcile.json")))
    edit(publish / "commit.json", lambda d: d.update(backup_sha256=digest(publish / "backup.json")))


def rewrite(env: Env, name: str, change: Callable[[Any], None]) -> None:
    edit(env.evidence / name, change)
    relink(env)


def copy_from(env: Env, other: Env, name: str) -> None:
    shutil.copyfile(other.evidence / name, env.evidence / name)


def scenario(work: Path, layer: str, label: str, tables: tuple[str, ...] | None = None) -> tuple[Env, Env]:
    """A good unsigned run of the layer and a second real-shaped run of the same layer, for the cases that mix them."""
    slug = re.sub("[^a-z]+", "_", f"{layer}_{label}")
    producer = None
    if layer == "gold":
        producer = make(work, f"{slug}_producer", spec("silver", SILVER_RUN, "a"))
    elif layer == "features":
        source = make(work, f"{slug}_source", spec("silver", SILVER_RUN, "a"))
        producer = make(work, f"{slug}_producer", spec("gold", GOLD_RUN, "c"), source)
    runs = {"silver": (SILVER_RUN, OTHER_SILVER_RUN), "gold": (GOLD_RUN, OTHER_GOLD_RUN), "features": (FEATURES_RUN, OTHER_FEATURES_RUN)}[layer]
    tags = {"silver": "ab", "gold": "cd", "features": "ef"}[layer]
    env = Env(work / slug, spec(layer, runs[0], tags[0], tables), producer)
    build_records(env)
    other = Env(work / f"{slug}_other", spec(layer, runs[1], tags[1], tables), producer)
    build_records(other)
    return env, other


NAMES = {
    "digest": "the staged code digest is the run's: its run records, its launch claim and its task carry it",
    "launch": "the launch records are this run's one launch: the claim binds the input run, the started record names the described task and the end succeeded",
    "task": "the task is this run's: its definition, its overrides and the staged code digest",
    "exits": "every container of the task exited 0 and the task stopped",
    "identity": "the run records belong to this run and layer in real mode, with the staged code",
    "sets": "every table set equals the frozen publish contract",
    "namespace": "the records name the layer's own namespace in real mode",
    "export": "the export is this run's: run, sealed identity, consumer result and manifest hashes agree",
    "reconcile": "the candidates are complete and the reconcile record is a pass for them",
    "rows": "the row count of every table equals its candidate and its export",
    "fingerprints": "the content fingerprint of every table is valid and equals its export",
    "backup": "the backup was read back after the reconcile",
    "commit": "publish_runs was written last: the commit record follows the backup and is committed",
    "snapshots": "the commit names every candidate snapshot ID",
    "record": "the silver record equals the commit",
    "bronze": "H3: the pinned table set is the silver-declared bronze tables of the run's revision",
    "pin": "H3: the gold pin is complete: its run, mode, namespace and the silver contract's tables",
    "producer_set": "H3: the pin names the silver run and its complete snapshot set",
    "passed": "the silver producer passed: its report passed and covers its record",
    "features_record": "the features record equals the commit",
    "features_pin": "H3: the features pin is complete: its run, mode, namespace and the gold contract's tables",
    "features_producer_set": "H3: the pin names the gold run and its complete snapshot set",
    "features_passed": "the gold producer passed: its report passed and covers its record",
    "feast_apply": "Feast applied this run's publication: its run, namespace, table count and snapshot set",
    "feast_materialize": "Feast loaded this run's publication into the online store: its run, snapshot set and a positive entity count",
    "base_pin": "H3: the base pin is complete: its run, mode, namespace, base row digest and domain matrices",
    "base_producer_set": "H3: the pin names the base run and its pinned domain matrix snapshots",
    "base_row_digest": "H3: the base pin row digest equals the base run's committed row",
    "base_passed": "the base producer passed: its report passed and covers its records",
    "feast_base_load": "Feast recorded no online load for the base run (online: none)",
    "feast_set_apply": "Feast applied this model set's publication: its set, base run and both publications",
    "feast_set_load": "Feast recorded the model set's online state (offline, load or held with its record)",
    "same": "H2: the input object versions are the same before and after the task",
    "listing": "H2: the pin recorded the digest and count of the listing taken before the task",
    "scope": "the task added versions only under the layer's prefixes and its own run prefix",
    "removed": "the task removed no version",
    "running": "no task of the job is left running",
    "host": "the host runs alone: its group desired capacity is at most 1 and its one instance is the only active container instance",
}


Case = tuple[str, Callable[[Env, Env], object], tuple[str, ...]]  # the callback's result is ignored: a case may return what its last call returns


def common_cases() -> list[Case]:
    """Defects of either layer: (label, change given the run and another real run, the checks that must fail)."""

    def overrides_with(change: Callable[[dict[str, Any]], object]) -> Callable[[Env, Env], None]:
        def apply(env: Env, other: Env) -> None:
            edit(env.root / "describe.json", lambda d: change(d["tasks"][0]["overrides"]))

        return apply

    def set_env(name: str, value: str) -> Callable[[dict[str, Any]], None]:
        def change(overrides: dict[str, Any]) -> None:
            for container in overrides["containerOverrides"]:
                for item in container.get("environment", []):
                    if item["name"] == name:
                        item["value"] = value

        return change

    def first_override(change: Callable[[list[dict[str, Any]], dict[str, Any]], object]) -> Callable[[Env, Env], None]:
        """Change the overrides given the list and its first container that carries variables."""
        return overrides_with(lambda o: change(o["containerOverrides"], next(c for c in o["containerOverrides"] if "environment" in c)))

    def row_as_decimal(name: str, field: str) -> Callable[[Env, Env], None]:
        """Write one number of the first table of a publish record as a decimal, with every digest link rewritten."""
        return lambda e, o: rewrite(e, name, lambda d: as_decimal(d["tables"][sorted(d["tables"])[0]], field))

    return [
        (
            "a variable named twice, the first with another value",
            first_override(lambda every, one: one["environment"].insert(0, {"name": "RUN_ID", "value": "silver_00000000"})),
            (NAMES["task"],),
        ),
        (
            "a container overridden twice, the first with another command",
            first_override(lambda every, one: every.insert(0, {"name": one["name"], "environment": [], "command": ["other"]})),
            (NAMES["task"],),
        ),
        ("a guard that is overridden twice", first_override(lambda every, one: every.append({"name": "guard"})), (NAMES["task"],)),
        (
            "a container listed twice, the first with a failure",
            lambda e, o: edit_task(e.root / "describe.json", lambda t: t["containers"].insert(0, {**t["containers"][1], "exitCode": 1})),
            (NAMES["exits"],),
        ),
        (
            "a started record whose attempt is a truth value",
            lambda e, o: edit(e.root / "launch/01/started.json", lambda d: d.update(attempt=True)),
            (NAMES["launch"],),
        ),
        (
            "an end record whose attempt is a truth value",
            lambda e, o: edit(e.root / "launch/01/end.json", lambda d: d.update(attempt=True)),
            (NAMES["launch"],),
        ),
        *[
            (f"a decimal {field} in {name}", row_as_decimal(f"publish/{name}.json", field), (NAMES["rows"],))
            for name, field in (
                ("reconcile", "export_rows"),
                ("reconcile", "manifest_rows"),
                ("reconcile", "candidate_snapshot_id"),
                ("export/manifest", "rows"),
                ("candidates", "rows"),
            )
        ],
        (
            "a commit with a decimal snapshot ID",
            lambda e, o: edit(e.evidence / "publish/commit.json", lambda d: as_decimal(d["snapshot_set"], sorted(d["snapshot_set"])[0])),
            (NAMES["snapshots"],),
        ),
        (
            "a pin whose listing count is a decimal",
            lambda e, o: edit(e.evidence / "layer_run.json", lambda d: as_decimal(d["input_listing"], "versions")),
            (NAMES["listing"],),
        ),
        (
            "the dry run task of the same run",
            overrides_with(lambda o: [c["environment"].append({"name": "LAYER_DRY_RUN", "value": "1"}) for c in o["containerOverrides"] if "environment" in c]),
            (NAMES["task"],),
        ),
        ("a task started for another run", overrides_with(set_env("RUN_ID", "silver_00000000")), (NAMES["task"],)),
        ("a task that fetched unapproved code", overrides_with(set_env("CODE_SHA256", "f" * 64)), (NAMES["task"],)),
        (
            "a task of another layer's definition",
            lambda e, o: edit(
                e.root / "describe.json", lambda d: d["tasks"][0].update(taskDefinitionArn=d["tasks"][0]["taskDefinitionArn"].replace("_job_", "_job_x"))
            ),
            (NAMES["task"],),
        ),
        (
            "a staged code digest that is not the code the run unpacked",
            lambda e, o: e.root.joinpath("code.sha256").write_text("e" * 64 + "\n"),
            (NAMES["identity"], NAMES["task"], NAMES["digest"]),
        ),
        (
            "a staged code digest that is not a digest",
            lambda e, o: e.root.joinpath("code.sha256").write_text("not a digest\n"),
            (NAMES["identity"], NAMES["digest"]),
        ),
        (
            "a launch claim bound to other code",
            lambda e, o: edit(e.root / "launch/claim.json", lambda d: d["bound"].update(code_digest="d" * 64)),
            (NAMES["digest"],),
        ),
        (
            "a launch claim bound to another input run",
            lambda e, o: edit(e.root / "launch/claim.json", lambda d: d["bound"].update(input_run="silver_00000000")),
            (NAMES["launch"],),
        ),
        ("a launch claim of another run", lambda e, o: edit(e.root / "launch/claim.json", lambda d: d.update(run_id=o.spec.run)), (NAMES["launch"],)),
        ("a launch claim of another job", lambda e, o: edit(e.root / "launch/claim.json", lambda d: d.update(job="train")), (NAMES["launch"],)),
        (
            "a launch that started another task",
            lambda e, o: edit(e.root / "launch/01/started.json", lambda d: d.update(task_arn=d["task_arn"][:-1] + "0")),
            (NAMES["launch"],),
        ),
        (
            "a launch that did not succeed",
            lambda e, o: edit(e.root / "launch/01/end.json", lambda d: d.update(outcome="failed", exit_code=1)),
            (NAMES["launch"],),
        ),
        ("an end record of another attempt", lambda e, o: edit(e.root / "launch/01/end.json", lambda d: d.update(attempt=2)), (NAMES["launch"],)),
        ("an end record of another run", lambda e, o: edit(e.root / "launch/01/end.json", lambda d: d.update(run_id=o.spec.run)), (NAMES["launch"],)),
        (
            "a container exited nonzero",
            lambda e, o: edit(e.root / "describe.json", lambda d: d["tasks"][0]["containers"][3].update(exitCode=1)),
            (NAMES["exits"],),
        ),
        ("a container has no result", lambda e, o: edit(e.root / "describe.json", lambda d: d["tasks"][0]["containers"].pop(-2)), (NAMES["exits"],)),
        ("the task is still running", lambda e, o: edit(e.root / "describe.json", lambda d: d["tasks"][0].update(lastStatus="RUNNING")), (NAMES["exits"],)),
        ("only one table of the contract", lambda e, o: None, (NAMES["sets"],)),
        (
            "the commit misses a snapshot ID",
            lambda e, o: edit(e.evidence / "publish/commit.json", lambda d: d["snapshot_set"].pop(sorted(d["snapshot_set"])[0])),
            (NAMES["snapshots"], NAMES["sets"]),
        ),
        (
            "another namespace in the candidates",
            lambda e, o: rewrite(e, "publish/candidates.json", lambda d: d.update(namespace="silver_e2e")),
            (NAMES["namespace"],),
        ),
        (
            "a fixture mode in the candidates",
            lambda e, o: rewrite(e, "publish/candidates.json", lambda d: d.update(mode="publish_fixture")),
            (NAMES["namespace"],),
        ),
        ("the manifest of another run", lambda e, o: copy_from(e, o, "publish/export/manifest.json"), (NAMES["export"],)),
        ("the consumer result of another run", lambda e, o: copy_from(e, o, "publish/consumer_result.json"), (NAMES["export"],)),
        (
            "a stale export digest in the candidates",
            lambda e, o: edit(e.evidence / "publish/candidates.json", lambda d: d.update(export_manifest_sha256="0" * 64)),
            (NAMES["export"],),
        ),
        ("a sealed identity that differs", lambda e, o: rewrite(e, "publish/candidates.json", lambda d: d.update(sealed_sha256="0" * 64)), (NAMES["export"],)),
        ("the commit record of another run", lambda e, o: copy_from(e, o, "publish/commit.json"), (NAMES["commit"], NAMES["snapshots"])),
        ("the reconcile record is not a pass", lambda e, o: rewrite(e, "publish/reconcile.json", lambda d: d.update({"pass": False})), (NAMES["reconcile"],)),
        (
            "a row count differs from its export",
            lambda e, o: rewrite(e, "publish/reconcile.json", lambda d: d["tables"][sorted(d["tables"])[1]].update(rows=99)),
            (NAMES["rows"],),
        ),
        (
            "a fingerprint differs from its export",
            lambda e, o: rewrite(e, "publish/reconcile.json", lambda d: d["tables"][sorted(d["tables"])[1]].update(fingerprint="5")),
            (NAMES["fingerprints"],),
        ),
        (
            "an invalid fingerprint",
            lambda e, o: rewrite(
                e, "publish/reconcile.json", lambda d: d["tables"][sorted(d["tables"])[0]].update(fingerprint=MARKER, export_fingerprint=MARKER)
            ),
            (NAMES["fingerprints"],),
        ),
        ("the backup was not read back", lambda e, o: rewrite(e, "publish/backup.json", lambda d: d.update(read_back=False)), (NAMES["backup"],)),
        ("the commit is not committed", lambda e, o: edit(e.evidence / "publish/commit.json", lambda d: d.update(state="pending")), (NAMES["commit"],)),
        (
            "a listing of the same size but other versions",
            lambda e, o: [shutil.copyfile(o.root / name, e.root / name) for name in ("before.json", "after.json")],
            (NAMES["listing"], NAMES["scope"]),
        ),
        (
            "a delete marker added to the input prefix during the task",
            lambda e, o: edit(
                e.root / "after.json",
                lambda d: d.update(deleted=[*(d.get("deleted") or []), {"key": f"{acceptance.INPUT_PREFIX[e.spec.layer]}f00001", "version": "d1"}]),
            ),
            (NAMES["same"], NAMES["scope"]),
        ),
        (
            "a historical delete marker that is another one than the pin saw",
            lambda e, o: edit_each(e.root, ("before.json", "after.json"), lambda d: d["deleted"][0].update(version="other")),
            (NAMES["listing"],),
        ),
        (
            "an init override that carries a variable",
            lambda e, o: edit(
                e.root / "describe.json",
                lambda d: d["tasks"][0]["overrides"]["containerOverrides"][0].update(environment=[{"name": "RUN_ID", "value": e.spec.run}]),
            ),
            (NAMES["task"],),
        ),
        (
            "a guard override that carries a variable",
            lambda e, o: edit(
                e.root / "describe.json",
                lambda d: d["tasks"][0]["overrides"]["containerOverrides"][-1].update(environment=[{"name": "RUN_ID", "value": e.spec.run}]),
            ),
            (NAMES["task"],),
        ),
        (
            "a container that is not part of the job",
            lambda e, o: edit(
                e.root / "describe.json", lambda d: d["tasks"][0]["containers"].append({"name": "extra", "lastStatus": "STOPPED", "exitCode": 0})
            ),
            (NAMES["exits"],),
        ),
        (
            "an input version changed during the task",
            lambda e, o: edit(e.root / "after.json", lambda d: d["versions"][0].update(version="changed")),
            (NAMES["same"], NAMES["scope"], NAMES["removed"]),
        ),
        (
            "the task wrote outside its prefixes",
            lambda e, o: edit(e.root / "after.json", lambda d: d["versions"].append({"key": "lakehouse/other/x", "version": "z", "etag": '"z"', "bytes": 1})),
            (NAMES["scope"],),
        ),
        ("a version disappeared", lambda e, o: edit(e.root / "after.json", lambda d: d["versions"].pop(-3)), (NAMES["removed"],)),
        ("a task of the job is still running", lambda e, o: write(e.root / "running.json", {"taskArns": ["arn:other"]}), (NAMES["running"],)),
        ("a group desired capacity of two", lambda e, o: edit(e.root / "host.json", lambda d: d.update(desired_capacity=2)), (NAMES["host"],)),
        (
            "a second container instance",
            lambda e, o: edit(e.root / "host.json", lambda d: d["container_instances"].append("i-0fedcba9876543210")),
            (NAMES["host"],),
        ),
        (
            "a container instance that is not the host",
            lambda e, o: edit(e.root / "host.json", lambda d: d.update(container_instances=["i-0fedcba9876543210"])),
            (NAMES["host"],),
        ),
        ("no container instance", lambda e, o: edit(e.root / "host.json", lambda d: d.update(container_instances=[])), (NAMES["host"],)),
        ("a second group instance", lambda e, o: edit(e.root / "host.json", lambda d: d["group_instances"].append("i-0fedcba9876543210")), (NAMES["host"],)),
        ("a host status without its instance lists", lambda e, o: edit(e.root / "host.json", lambda d: d.pop("container_instances")), (NAMES["host"],)),
        ("a host status with a text capacity", lambda e, o: edit(e.root / "host.json", lambda d: d.update(desired_capacity="1")), (NAMES["host"],)),
    ]


def features_cases() -> list[Case]:
    """The input check against the signed gold run, the features record and the two Feast records."""
    pin, commit = "gold_pins.json", "publish/commit.json"

    def another_digest(d: dict[str, Any]) -> None:
        d["publication"]["snapshot_set_sha256"] = "0" * 64

    def another_run(d: dict[str, Any]) -> None:
        d["publication"]["run_id"] = OTHER_FEATURES_RUN

    def empty_gold_sets(e: Env, o: Env) -> None:
        edit(e.evidence / pin, lambda d: d.update(snapshot_set={}))
        edit(e.source.evidence / commit, lambda d: d.update(snapshot_set={}))

    return [
        (
            "a features pin of another run",
            lambda e, o: edit(e.evidence / pin, lambda d: d.update(run_id="silver_00000000")),
            (NAMES["features_pin"],),
        ),
        ("a features pin with a fixture namespace", lambda e, o: edit(e.evidence / pin, lambda d: d.update(namespace="gold_e2e")), (NAMES["features_pin"],)),
        (
            "a features pin that misses a gold table",
            lambda e, o: edit(e.evidence / pin, lambda d: d["snapshot_set"].pop(sorted(d["snapshot_set"])[0])),
            (NAMES["features_pin"], NAMES["features_producer_set"]),
        ),
        (
            "a features pin with another snapshot of a gold table",
            lambda e, o: edit(e.evidence / pin, lambda d: d["snapshot_set"].update({sorted(d["snapshot_set"])[0]: 987654})),
            (NAMES["features_producer_set"],),
        ),
        (
            "a features pin that names another gold run",
            lambda e, o: edit(e.evidence / pin, lambda d: d.update(source_run_id=OTHER_GOLD_RUN)),
            (NAMES["features_producer_set"], NAMES["features_passed"], NAMES["task"]),
        ),
        (
            "a features task that names another input run",
            lambda e, o: edit(
                e.root / "describe.json",
                lambda d: [
                    i.update(value=OTHER_GOLD_RUN)
                    for c in d["tasks"][0]["overrides"]["containerOverrides"]
                    for i in c.get("environment", [])
                    if i["name"] == "INPUT_RUN_ID"
                ],
            ),
            (NAMES["task"],),
        ),
        (
            "a release launch's task given as the build's task",
            lambda e, o: edit(
                e.root / "describe.json",
                lambda d: [
                    i.update(value={"LAYER_PHASE": "release", "RELEASE_MODEL": "m1", "FEATURES_RUN": e.spec.run}[i["name"]])
                    for c in d["tasks"][0]["overrides"]["containerOverrides"]
                    for i in c.get("environment", [])
                    if i["name"] in ("LAYER_PHASE", "RELEASE_MODEL", "FEATURES_RUN")
                ],
            ),
            (NAMES["task"],),
        ),
        (
            "a gold producer report that failed",
            lambda e, o: edit(e.source.root / "qualification.json", lambda d: d.update(passed=False)),
            (NAMES["features_passed"],),
        ),
        (
            "a gold commit record changed after the gold report",
            lambda e, o: edit(e.source.evidence / commit, lambda d: d.update(note="x")),
            (NAMES["features_passed"],),
        ),
        (
            "a gold candidates record changed after the gold report",
            lambda e, o: edit(e.source.evidence / "publish/candidates.json", lambda d: d.update(note="x")),
            (NAMES["features_passed"],),
        ),
        (
            "a gold commit that is not committed",
            lambda e, o: edit(e.source.evidence / commit, lambda d: d.update(state="pending")),
            (NAMES["features_producer_set"],),
        ),
        ("matching empty gold snapshot sets", empty_gold_sets, (NAMES["features_pin"], NAMES["features_passed"])),
        ("the features record of another run", lambda e, o: copy_from(e, o, "features_snapshot.json"), (NAMES["features_record"],)),
        (
            "a features record with a decimal snapshot ID",
            lambda e, o: edit(e.evidence / "features_snapshot.json", first_snapshot_as_decimal),
            (NAMES["features_record"],),
        ),
        (
            "a gold commit with a decimal snapshot ID",
            lambda e, o: rehash(e, commit, first_snapshot_as_decimal),
            (NAMES["features_producer_set"],),
        ),
        (
            "an apply record with a decimal table count",
            lambda e, o: edit(e.evidence / "feast_apply.json", lambda d: as_decimal(d["publication"], "tables")),
            (NAMES["feast_apply"],),
        ),
        (
            "the features record names another namespace",
            lambda e, o: edit(e.evidence / "features_snapshot.json", lambda d: d.update(namespace="features_e2e")),
            (NAMES["features_record"],),
        ),
        ("Feast applied another run's publication", lambda e, o: edit(e.evidence / "feast_apply.json", another_run), (NAMES["feast_apply"],)),
        ("Feast applied another snapshot set", lambda e, o: edit(e.evidence / "feast_apply.json", another_digest), (NAMES["feast_apply"],)),
        (
            "Feast applied a fixture namespace",
            lambda e, o: edit(e.evidence / "feast_apply.json", lambda d: d.update(namespace="features_e2e")),
            (NAMES["feast_apply"],),
        ),
        (
            "the apply record has no views",
            lambda e, o: edit(e.evidence / "feast_apply.json", lambda d: d["objects"].update(feature_view=0)),
            (NAMES["feast_apply"],),
        ),
        ("the apply record is missing", lambda e, o: e.evidence.joinpath("feast_apply.json").unlink(), ()),
        ("the materialize record is missing", lambda e, o: e.evidence.joinpath("feast_materialize.json").unlink(), ()),
        ("Feast loaded another snapshot set", lambda e, o: edit(e.evidence / "feast_materialize.json", another_digest), (NAMES["feast_materialize"],)),
        ("Feast loaded another run's publication", lambda e, o: edit(e.evidence / "feast_materialize.json", another_run), (NAMES["feast_materialize"],)),
        ("Feast loaded no entities", lambda e, o: edit(e.evidence / "feast_materialize.json", lambda d: d.update(entities=0)), (NAMES["feast_materialize"],)),
    ]


def layer_cases(layer: str) -> list[Case]:
    if layer == "features":
        return features_cases()
    if layer == "silver":
        return [
            ("the pin misses a bronze table", lambda e, o: edit(e.evidence / "pins.json", lambda d: d.pop(sorted(d)[0])), (NAMES["bronze"],)),
            (
                "the silver record names another namespace",
                lambda e, o: edit(e.evidence / "silver_snapshot.json", lambda d: d.update(namespace="silver_e2e")),
                (NAMES["namespace"], NAMES["record"]),
            ),
            ("the silver record of another run", lambda e, o: copy_from(e, o, "silver_snapshot.json"), (NAMES["record"],)),
            (
                "a silver record with a decimal snapshot ID",
                lambda e, o: edit(e.evidence / "silver_snapshot.json", first_snapshot_as_decimal),
                (NAMES["record"],),
            ),
        ]
    gold_input = "silver_pins.json"
    return [
        ("a gold pin of another run", lambda e, o: edit(e.evidence / gold_input, lambda d: d.update(run_id="silver_00000000")), (NAMES["pin"],)),
        ("a gold pin with a fixture namespace", lambda e, o: edit(e.evidence / gold_input, lambda d: d.update(namespace="silver_e2e")), (NAMES["pin"],)),
        (
            "a gold pin that names another silver run",
            lambda e, o: edit(e.evidence / gold_input, lambda d: d.update(source_run_id=OTHER_SILVER_RUN)),
            (NAMES["producer_set"], NAMES["passed"], NAMES["task"]),
        ),
        (
            "a gold task that names another input run",
            lambda e, o: edit(
                e.root / "describe.json",
                lambda d: [
                    i.update(value=OTHER_SILVER_RUN)
                    for c in d["tasks"][0]["overrides"]["containerOverrides"]
                    for i in c.get("environment", [])
                    if i["name"] == "INPUT_RUN_ID"
                ],
            ),
            (NAMES["task"],),
        ),
        ("a silver producer report that failed", lambda e, o: edit(e.source.root / "qualification.json", lambda d: d.update(passed=False)), (NAMES["passed"],)),
        (
            "a silver record changed after the silver report",
            lambda e, o: edit(e.source.evidence / "silver_snapshot.json", lambda d: d.update(note="x")),
            (NAMES["passed"],),
        ),
        (
            "a silver producer record with a decimal snapshot ID",
            lambda e, o: rehash(e, "silver_snapshot.json", first_snapshot_as_decimal),
            (NAMES["producer_set"],),
        ),
        (
            "matching empty snapshot sets",
            lambda e, o: empty_sets(e, gold_input),
            (NAMES["pin"], NAMES["passed"]),
        ),
    ]


def cases(work: Path, layer: str) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for label, change, expected in [*common_cases(), *layer_cases(layer)]:
        tables = (CONTRACT_TABLES[layer][0],) if label == "only one table of the contract" else None
        env, other = scenario(work, layer, label, tables)
        change(env, other)
        code, failed, printed = accept(env)
        refused = code == 1 and not (env.root / "qualification.json").exists()  # an input that cannot be read ends the command with a fixed error and no report
        checks[f"{layer}: {label}"] = (set(expected) <= set(failed) or refused) and code == 1 and MARKER not in printed
    return checks


def host_twin_cases(work: Path) -> dict[str, bool]:
    """A run of the host twin (``<project>_job_<layer>_host_<environment>``) that the direct ECS launch started from a DAG step: its definition and its launch
    records under ``lakehouse/launch_records/<run>/`` pass, while any other family suffix and any write outside the run's prefixes stay refused."""

    def definition(suffix: str) -> Callable[[Env, Env], None]:
        def apply(env: Env, other: Env) -> None:
            edit(
                env.root / "describe.json",
                lambda d: d["tasks"][0].update(
                    taskDefinitionArn=re.sub(r"_job_([a-z]+)(?:_host)?_dev:[0-9]+$", rf"_job_\1{suffix}:3", d["tasks"][0]["taskDefinitionArn"])
                ),
            )

        return apply

    def written(*keys: str) -> Callable[[Env, Env], None]:
        def apply(env: Env, other: Env) -> None:
            run, layer = env.spec.run, env.spec.layer
            names = [key.format(run=run, other=other.spec.run, layer=layer) for key in keys]
            edit(env.root / "after.json", lambda d: d["versions"].extend({"key": key, "version": "lr", "etag": '"l"', "bytes": 1} for key in names))

        return apply

    def both(*changes: Callable[[Env, Env], None]) -> Callable[[Env, Env], None]:
        def apply(env: Env, other: Env) -> None:
            for change in changes:
                change(env, other)

        return apply

    def lineage(change: Callable[[dict[str, Any], str], object]) -> Callable[[Env, Env], None]:
        def apply(env: Env, other: Env) -> None:
            def edit_containers(document: dict[str, Any]) -> None:
                for container in document["tasks"][0]["overrides"]["containerOverrides"]:
                    change(container, container.get("name", ""))

            edit(env.root / "describe.json", edit_containers)

        return apply

    def fill(container: dict[str, Any], name: str) -> None:
        for item in container.get("environment", []):
            if item["name"] == "LINEAGE_INVOCATION":
                item["value"] = '{"template": "pin"}'

    def deadline(value: str) -> Callable[[dict[str, Any], str], None]:
        def change(container: dict[str, Any], name: str) -> None:
            for item in container.get("environment", []):
                if item["name"] == "HAI_DEADLINE_UTC":
                    item["value"] = value

        return change

    def drop_from_upload(container: dict[str, Any], name: str) -> None:
        if name == "upload":
            container["environment"] = [item for item in container["environment"] if item["name"] != "LINEAGE_INVOCATION"]

    records = ("lakehouse/launch_records/{run}/{layer}/claim.json", "lakehouse/launch_records/{run}/{layer}/01/end.json")
    good = (
        ("a launched task whose lineage identity is filled (a hand-started one leaves it empty)", lineage(fill)),
        ("a launched task whose launch deadline is an epoch time (a hand-started one leaves it empty)", lineage(deadline("1795000000"))),
        ("a host twin definition", definition("_host_dev")),
        ("the launch records of the run", written(*records)),
        ("a host twin run with its launch records", both(definition("_host_dev"), written(*records))),
        ("the family index key of the run and job", written("lakehouse/launch_records/families/{layer}/{run}.json")),
    )
    planted = (
        ("a definition with no host suffix, the retired Fargate family name", definition("_dev"), NAMES["task"]),
        ("an upload container without the lineage variable", lineage(drop_from_upload), NAMES["task"]),
        ("a launch deadline that is no epoch time", lineage(deadline("2026-10-30T12:00:00Z")), NAMES["task"]),
        ("a definition with another suffix", definition("_hosted_dev"), NAMES["task"]),
        ("a definition with text after the environment", definition("_host_dev_x"), NAMES["task"]),
        ("a definition of another family suffix", definition("_fargate_dev"), NAMES["task"]),
        ("the launch records of another run without its claim", written("lakehouse/launch_records/{other}/{layer}/01/end.json"), NAMES["scope"]),
        ("a file at the top of the launch records", written("lakehouse/launch_records/claim.json"), NAMES["scope"]),
        ("the family index key of another run", written("lakehouse/launch_records/families/{layer}/{other}.json"), NAMES["scope"]),
        ("the family index key of another job", written("lakehouse/launch_records/families/ingestion/{run}.json"), NAMES["scope"]),
        ("a file beside the family index key of the run", written("lakehouse/launch_records/families/{layer}/{run}.json.x"), NAMES["scope"]),
        ("a prefix that only starts like the launch records", written("lakehouse/launch_records_x/{run}/{layer}/claim.json"), NAMES["scope"]),
    )
    checks: dict[str, bool] = {}
    for layer in ("silver", "gold"):
        for label, change in good:
            env, other = scenario(work, layer, f"host {label}")
            change(env, other)
            code, failed, _ = accept(env)
            checks[f"{layer}: {label} passes every check ({failed})"] = code == 0 and not failed
        for label, change, name in planted:
            env, other = scenario(work, layer, f"host {label}")
            change(env, other)
            code, failed, _ = accept(env)
            checks[f"{layer}: planted {label} is refused by its check"] = code == 1 and name in failed
    return checks


def lease_key(layer: str, mode: str = "real") -> str:
    """The publish lease object that the layer driver writes for the layer (``layer_run.publish_lease``): its prefix and the contract's namespace."""
    namespace = json.loads((ROOT / acceptance.CONTRACT[layer]).read_text(encoding="utf-8"))["publish"]["namespaces"][mode]
    return f"{layer_run.LEASE_PREFIX}/{namespace}.json"


def lease_cases(work: Path) -> dict[str, bool]:
    """The publish lease of the layer's real namespace is in the run's write scope, as the layer writer role allows it. Another layer's lease, the
    fixture namespace's lease and any other key under the lease folder still fail the scope check and are named out of scope."""
    checks: dict[str, bool] = {}
    for layer in acceptance.LAYERS:
        own = lease_key(layer)
        env, _ = scenario(work, layer, "lease own")
        add_versions(env, [own])
        code, failed, _ = accept(env)
        checks[f"{layer}: a run that wrote its own lease {own} passes every check ({failed})"] = code == 0 and not failed
        planted = [
            *(lease_key(other) for other in acceptance.LAYERS if other != layer),
            lease_key(layer, "publish_fixture"),
            f"{layer_run.LEASE_PREFIX}/other.json",
            f"{own}.x",
            f"{layer_run.LEASE_PREFIX}/{layer}/{layer}.json",
            f"{layer_run.LEASE_PREFIX}x/{own.rsplit('/', 1)[1]}",
        ]
        for key in planted:
            env, _ = scenario(work, layer, f"lease planted {key}")
            add_versions(env, [own, key])
            code, failed, _ = accept(env)
            written = env.root / "qualification.json"
            named = json.loads(written.read_text()).get("out_of_scope", {}) if written.is_file() else {}
            checks[f"{layer}: planted lease key {key} beside its own lease fails the scope check and is the only key out of scope"] = (
                code == 1 and failed == [NAMES["scope"]] and named.get("keys") == [key]
            )
    return checks


OTHER_RUN_JOB = "ingestion"
OTHER_RUN_ID = "silver_c0ffee01"
OTHER_RUN_ATTRIBUTED = 10  # the Nov 11 shape: 4 staged inputs, 5 launch records with the claim and 1 family index key


def other_run_keys(run: str = OTHER_RUN_ID, job: str = OTHER_RUN_JOB, claim: bool = True) -> list[str]:
    """The keys that a queued run of another family wrote while a layer task ran: its staged inputs, its launch records and its family index key."""
    stage = [f"lakehouse/run_stage/{run}/inputs/{name}" for name in ("code.tar.gz", "code.sha256", "bronze_request.json", "approval.json")]
    records = [f"lakehouse/launch_records/{run}/{job}/{name}" for name in ("claim.json", "01/started.json", "01/end.json", "02/started.json", "02/end.json")]
    keys = [*stage, *records, f"lakehouse/launch_records/families/{job}/{run}.json"]
    return keys if claim else [key for key in keys if not key.endswith("/claim.json")]


def add_versions(env: Env, keys: list[str], names: tuple[str, ...] = ("after.json",)) -> None:
    edit_each(env.root, names, lambda d: d["versions"].extend({"key": key, "version": "or", "etag": '"o"', "bytes": 1} for key in keys))


def other_run_cases(work: Path) -> dict[str, bool]:
    """Another run's own writes in the window are listed apart and do not fail the write scope, only when that run's claim record is in the listings. Every
    other key outside the layer's scope still fails, and a run ID that is not the project's grammar never counts."""
    checks: dict[str, bool] = {}

    def run(layer: str, label: str, keys: list[str], before: list[str] | None = None) -> tuple[int, list[str], dict[str, Any]]:
        env, _ = scenario(work, layer, f"other run {label}")
        if before:
            add_versions(env, before, ("before.json", "after.json"))
        add_versions(env, keys)
        code, failed, _ = accept(env)
        written = env.root / "qualification.json"
        return code, failed, json.loads(written.read_text()) if written.is_file() else {}

    def listed(document: dict[str, Any], name: str) -> tuple[int, list[str]]:
        found = document.get(name) or {}
        return found.get("count", -1), found.get("keys", [])

    for layer in ("silver", "gold"):
        keys = other_run_keys()
        code, failed, document = run(layer, "with its claim", keys)
        checks[f"{layer}: the keys of a queued run with its claim pass and are listed as its writes"] = (
            code == 0
            and not failed
            and listed(document, "other_runs_writes") == (OTHER_RUN_ATTRIBUTED, sorted(keys))
            and listed(document, "out_of_scope") == (0, [])
        )
        code, failed, document = run(layer, "claim before", [key for key in keys if "/run_stage/" in key], before=[keys[4]])
        checks[f"{layer}: a claim that the before listing holds attributes the run's staged inputs"] = (
            code == 0 and not failed and listed(document, "other_runs_writes")[0] == 4 and listed(document, "out_of_scope") == (0, [])
        )
        code, failed, document = run(layer, "no claim", other_run_keys(claim=False))
        checks[f"{layer}: the same keys without the run's claim fail and stay out of scope"] = (
            code == 1
            and failed == [NAMES["scope"]]
            and listed(document, "out_of_scope")[0] == OTHER_RUN_ATTRIBUTED - 1
            and listed(document, "other_runs_writes") == (0, [])
        )
        sibling = f"lakehouse/layer_runs/{layer}/{OTHER_RUN_ID}/layer_run.json"
        code, failed, document = run(layer, "outside the run prefixes", [*keys, sibling])
        checks[f"{layer}: a key under another run's name outside run_stage and launch_records fails and is the only out-of-scope key"] = (
            code == 1
            and failed == [NAMES["scope"]]
            and listed(document, "out_of_scope") == (1, [sibling])
            and listed(document, "other_runs_writes")[0] == OTHER_RUN_ATTRIBUTED
        )
        for label, bad in (
            ("an uppercase hex suffix", "20261112T001500Z-C0FFEE01"),
            ("a short suffix", "20261112T001500Z-c0ffee0"),
            ("no suffix", "20261112T001500Z"),
            ("a path name", "x"),
        ):
            code, failed, document = run(layer, f"malformed {label}", other_run_keys(bad))
            checks[f"{layer}: a run ID with {label} fails even with its claim"] = (
                code == 1
                and failed == [NAMES["scope"]]
                and listed(document, "out_of_scope")[0] == OTHER_RUN_ATTRIBUTED
                and listed(document, "other_runs_writes") == (0, [])
            )
        own = "lakehouse/other/x"
        code, failed, document = run(layer, "with an own out-of-scope write", [*keys, own])
        checks[f"{layer}: the layer's own out-of-scope write still fails beside an attributed run"] = (
            code == 1
            and failed == [NAMES["scope"]]
            and listed(document, "out_of_scope") == (1, [own])
            and listed(document, "other_runs_writes")[0] == OTHER_RUN_ATTRIBUTED
        )
        other_claim = other_run_keys("silver_c0ffee02", "ingestion", claim=False)
        code, failed, document = run(layer, "claim of another run", [*keys, *other_claim])
        checks[f"{layer}: a claim attributes only its own run's keys"] = (
            code == 1
            and failed == [NAMES["scope"]]
            and listed(document, "out_of_scope") == (len(other_claim), sorted(other_claim))
            and listed(document, "other_runs_writes")[0] == OTHER_RUN_ATTRIBUTED
        )
        family = f"lakehouse/launch_records/families/{layer}/{OTHER_RUN_ID}.json"
        code, failed, document = run(layer, "family of another job", [*keys, family])
        checks[f"{layer}: a family index key of a job that the run's claim does not name fails"] = (
            code == 1 and failed == [NAMES["scope"]] and listed(document, "out_of_scope") == (1, [family])
        )
        many = [f"lakehouse/run_stage/{OTHER_RUN_ID}/inputs/part_{index:03d}" for index in range(150)] + [keys[4]]
        code, failed, document = run(layer, "many keys", many)
        count, named = listed(document, "other_runs_writes")
        checks[f"{layer}: the list of another run's writes is bounded and its count is whole"] = (
            code == 0 and count == 151 and len(named) == acceptance.OUT_OF_SCOPE_KEYS == 100 and named == sorted(many)[:100]
        )
        scattered = [f"lakehouse/other/part_{index:03d}" for index in range(150)]
        code, failed, document = run(layer, "many own keys", [*keys, *scattered])
        count, named = listed(document, "out_of_scope")
        checks[f"{layer}: the list of out-of-scope keys stays bounded beside an attributed run"] = code == 1 and count == 150 and len(named) == 100
    return checks


def report_check_defects() -> list[tuple[str, ReportChange]]:
    return [
        ("missing checks", lambda d: d.pop("checks")),
        ("empty checks", lambda d: d.update(checks={})),
        ("nonmapping checks", lambda d: d.update(checks=[])),
        ("null checks", lambda d: d.update(checks=None)),
        ("a false check", lambda d: d["checks"].update({"SYNTHETIC additional assertion": False})),
        ("an integer check", lambda d: d["checks"].update({"SYNTHETIC additional assertion": 1})),
        ("a string check", lambda d: d["checks"].update({"SYNTHETIC additional assertion": "true"})),
        ("a null check", lambda d: d["checks"].update({"SYNTHETIC additional assertion": None})),
    ]


def dynamic_report_checks(document: dict[str, Any]) -> None:
    document["checks"] = {f"SYNTHETIC dynamic assertion {index}: {name}": value for index, (name, value) in enumerate(document["checks"].items())}


def passed_dependency_cases(work: Path) -> dict[str, bool]:
    """The report of the layer below must have passed and must cover the records that this layer reads from it. No signature is read."""
    checks: dict[str, bool] = {}
    for layer in ("gold", "features"):
        below = "silver" if layer == "gold" else "gold"
        expected = NAMES["passed" if layer == "gold" else "features_passed"]
        covered = ("silver_snapshot.json",) if layer == "gold" else ("publish/commit.json", "publish/candidates.json")
        variants: list[tuple[str, ReportChange | None]] = [
            ("complete checks", None),
            ("valid dynamic check labels", dynamic_report_checks),
            *report_check_defects(),
            ("a failed summary", lambda d: d.update(passed=False)),
            ("another report layer", lambda d: d.update(layer="features")),
            ("another report run", lambda d: d.update(run_id="silver_00000000")),
            *[(f"a wrong covered hash for {name}", lambda d, key=name: d["file_sha256"].update({key: "0" * 64})) for name in covered],
        ]
        for label, change in variants:
            env, _ = scenario(work, layer, f"{below} dependency {label}")
            report_path = env.source.root / "qualification.json"
            if change is not None:
                edit(report_path, change)
            raw = report_path.read_bytes()
            code, failed, _ = accept(env)
            result_path = env.root / "qualification.json"
            result = json.loads(result_path.read_text()) if result_path.is_file() else {}
            positive = label in ("complete checks", "valid dynamic check labels")
            checks[f"{layer}: {below} dependency with {label}"] = (
                code == (0 if positive else 1) and failed == ([] if positive else [expected]) and result.get("passed") is positive
            )
            checks[f"{layer}: {label} reaches the dependency reader"] = expected in result.get("checks", {}) and result.get("file_sha256", {}).get(
                "input/report"
            ) == digest(report_path)
            checks[f"{layer}: {label} preserves the {below} report bytes"] = raw == report_path.read_bytes()
        env, _ = scenario(work, layer, f"{below} dependency without a report")
        env.source.root.joinpath("qualification.json").unlink()
        code, _, _ = accept(env)
        checks[f"{layer}: a missing {below} report is refused and no report is written"] = code == 1 and not (env.root / "qualification.json").exists()
    return checks


def good_cases(work: Path) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    silver = make(work, "good_silver", spec("silver", SILVER_RUN, "a"))
    gold = make(work, "good_gold", spec("gold", GOLD_RUN, "c"), silver)
    features = make(work, "good_features", spec("features", FEATURES_RUN, "e"), gold)
    for env in (silver, gold, features):
        layer = env.spec.layer
        report = json.loads((env.root / "qualification.json").read_text())
        consumed = set(report["file_sha256"])
        wanted = {f"publish/{name}.json" for name in ("candidates", "reconcile", "backup", "commit", "consumer_result")} | {
            "layer_run.json",
            "publish/export/manifest.json",
            "code_digest",
            "describe",
            "launch/claim.json",
            "launch/01/started.json",
            "launch/01/end.json",
            "before",
            "after",
            "running_tasks",
            "host_status",
        }
        wanted |= {
            "silver": {"pins.json", "silver_snapshot.json"},
            "gold": {"silver_pins.json", "input/silver_snapshot.json", "input/report"},
            "features": {
                "gold_pins.json",
                "features_snapshot.json",
                "feast_apply.json",
                "feast_materialize.json",
                "input/publish/commit.json",
                "input/publish/candidates.json",
                "input/report",
            },
        }[layer]
        checks[f"{layer}: the good run passes every check with no approval and no signature"] = (
            report["passed"] is True and "approval" not in consumed and not env.root.joinpath("qualification.signed.json").exists()
        )
        checks[f"{layer}: the report hashes every consumed record ({sorted(wanted - consumed)})"] = wanted <= consumed
        checks[f"{layer}: each hash is the hash of the file's bytes"] = all(
            report["file_sha256"][name] == digest(env.evidence / name) for name in wanted if (env.evidence / name).is_file()
        )
        checks[f"{layer}: a second report to the same path is refused"] = run_cli(report_arguments(env, env.root / "qualification.json"))[0] == 1
    return checks


def carry_shape(env: Env, source: Env) -> None:
    """Turn a built silver run folder into the one a carried run uploads (``silver_publish carry``): no candidates, reconcile, export or consumer result;
    its carry record names the source's set and the run's own inputs; the backup follows the carry record and the commit the backup."""
    item, folder = env.spec, env.evidence
    for name in ("publish/candidates.json", "publish/reconcile.json", "publish/export/manifest.json", "publish/consumer_result.json"):
        (folder / name).unlink()
    (folder / "publish/export").rmdir()
    carried_set = json.loads((source.evidence / "publish/commit.json").read_text())["snapshot_set"]
    inputs = silver_carry.Inputs(item.revision, h(item.tag, "source"), silver_carry.pins_digest((folder / "pins.json").read_bytes()), "real", "silver")
    decision = silver_carry.Carried(source.spec.run, carried_set)
    carry = write(folder / silver_carry.RECORD, silver_carry.carry_record(item.run, decision, inputs))
    backup = {"schema": 1, "run_id": item.run, "carry_sha256": carry, "name": f"catalog_backup_{item.run}.json", "backup_sha256": h(item.tag, "backup")}
    backed = write(folder / "publish/backup.json", backup | {"read_back": True})
    write(folder / "publish/commit.json", {"schema": 1, "run_id": item.run, "backup_sha256": backed, "snapshot_set": carried_set, "state": "committed"})
    write(folder / "silver_snapshot.json", {"schema": 1, "run_id": item.run, "mode": "real", "namespace": "silver", "snapshot_set": carried_set})


def carried_case(work: Path, name: str, source: Env, change: Callable[[Env], None] | None = None) -> list[str]:
    """A carried silver run on the good run's set, with one change, and the checks its report failed."""
    env = Env(work / name, spec("silver", OTHER_SILVER_RUN, "b"))
    build_records(env)
    carry_shape(env, source)
    if change is not None:
        change(env)
    code, failed, printed = accept(env)
    return failed if failed or code == 0 else [printed[-300:]]


def carried_cases(work: Path) -> dict[str, bool]:
    """The acceptance passes a carried rerun's uploaded records and refuses a mixed folder, a commit of another set or stale inputs."""
    source = make(work, "carried_source", spec("silver", SILVER_RUN, "a"))
    stray = "the carried run folder holds only the paths a carried run writes (silver_carry.CARRIED_PATHS)"

    def refused_stray(entry: str) -> bool:
        """Refused by the one check, and the failure message and the report both name the path (``silver_carry.refused_paths``)."""
        env = Env(work / ("carried_stray_" + re.sub("[^a-z]+", "_", entry)), spec("silver", OTHER_SILVER_RUN, "b"))
        build_records(env)
        carry_shape(env, source)
        plant_file(env.evidence, STRAY_PLANTS.get(entry, entry))
        out = env.root / "qualification.json"
        code, _, error = run_cli(report_arguments(env, out))
        document = json.loads(out.read_text()) if out.is_file() else {}
        failed = sorted(name for name, ok in document.get("checks", {}).items() if not ok)
        named = silver_carry.refused_paths([entry])
        return code == 1 and failed == [stray] and named in error and document.get("refused_paths") == named

    def launched(env: Env) -> None:
        for relative in CARRIED_REAL_ONLY:
            plant_file(env.evidence, relative)

    def other_set(env: Env) -> None:
        edit(env.evidence / "publish/commit.json", lambda d: d["snapshot_set"].update({sorted(d["snapshot_set"])[0]: 1}))

    def decimal_commit(env: Env) -> None:
        edit(env.evidence / "publish/commit.json", first_snapshot_as_decimal)

    def decimal_record(env: Env) -> None:
        edit(env.evidence / "silver_snapshot.json", first_snapshot_as_decimal)

    def other_pins(env: Env) -> None:
        edit(env.evidence / "pins.json", lambda d: d.update({sorted(d)[0]: "1"}))

    def second_source(env: Env) -> None:
        """A carry record that names two sources, with the backup and the commit that follow it."""
        carry, backup = env.evidence / silver_carry.RECORD, env.evidence / "publish/backup.json"
        carry.write_bytes(repeated(carry.read_bytes(), "source_run", env.spec.run))
        edit(backup, lambda d: d.update(carry_sha256=digest(carry)))
        edit(env.evidence / "publish/commit.json", lambda d: d.update(backup_sha256=digest(backup)))

    def without_record(env: Env) -> None:
        (env.evidence / silver_carry.RECORD).unlink()

    return {
        "a carried silver run's uploaded records pass": carried_case(work, "carried_good", source) == [],
        "a carried folder with the paths a launched carried run writes passes": carried_case(work, "carried_launched", source, launched) == [],
        **{
            f"a carried folder that also holds {entry} is refused and the refusal names it": refused_stray(entry)
            for entry in [*STRAY_PLANTS, "publish/reconcile.json.extra.tmp"]
        },
        "a carried commit with a decimal snapshot ID is refused": carried_case(work, "carried_decimal_commit", source, decimal_commit)
        == ["the commit names the carried snapshot set", NAMES["record"]],
        "a carried silver record with a decimal snapshot ID is refused": carried_case(work, "carried_decimal_record", source, decimal_record)
        == [NAMES["record"]],
        "a carried commit of another set than the carried one is refused": "the commit names the carried snapshot set"
        in carried_case(work, "carried_other_set", source, other_set),
        "a carried run whose pins differ from its carry record's inputs is refused": (
            "the carry record is this run's and its inputs are the run's own code, pins, mode and namespace"
        )
        in carried_case(work, "carried_other_pins", source, other_pins),
        "a carried run whose carry record names two sources is refused": "silver_carry.json repeats a key"
        in "".join(carried_case(work, "carried_second_source", source, second_source)),
        "a carried folder without its carry record is held to the built checks and refused": bool(
            carried_case(work, "carried_no_record", source, without_record)
        ),
    }


def edit_task(path: Path, change: Callable[[dict[str, Any]], object]) -> None:
    """Change the one task of a saved describe output."""
    edit(path, lambda document: change(document["tasks"][0]))


def guard_cases(work: Path) -> dict[str, bool]:
    """A good run still passes when its task has a guard container: ECS stops the guard when the last phase ends, so its exit code is 0, 143 (SIGTERM), 137
    (SIGKILL) or none, and a task definition from before the guard has no guard at all."""
    checks: dict[str, bool] = {}
    variants: dict[str, Callable[[dict[str, Any]], object]] = {
        "exit 143": lambda task: task["containers"][-1].update(exitCode=143),
        "exit 137": lambda task: task["containers"][-1].update(exitCode=137),
        "no exit code": lambda task: task["containers"][-1].pop("exitCode"),
        "exit 1": lambda task: task["containers"][-1].update(exitCode=1),
        "absent from the task definition": lambda task: (task["containers"].pop(), task["overrides"]["containerOverrides"].pop()),
    }
    for layer in acceptance.LAYERS:
        for number, (label, change) in enumerate(variants.items()):
            env, _ = scenario(work, layer, f"guard variant {'abcdefgh'[number]}")
            edit_task(env.root / "describe.json", change)
            code, failed, _ = accept(env)
            checks[f"{layer}: a good run whose guard is {label} passes"] = code == 0 and not failed
            checks[f"{layer}: the task check passes with a guard that is {label}"] = (
                run_cli(["task", "--layer", layer, "--describe", str(env.root / "describe.json")])[0] == 0
            )
        env, _ = scenario(work, layer, "guard stops a failed phase")
        edit(env.root / "describe.json", lambda d: d["tasks"][0]["containers"][3].update(exitCode=1))
        edit(env.root / "describe.json", lambda d: d["tasks"][0]["containers"][-1].update(exitCode=1))
        code, failed, _ = accept(env)
        checks[f"{layer}: a failed phase still fails when the guard ended the task"] = code == 1 and NAMES["exits"] in failed
    return checks


def resized(listing: dict[str, Any], size: object) -> dict[str, Any]:
    """The version listing with ``size`` as the object size of its first version."""
    first, *others = listing["versions"]
    return {**listing, "versions": [{**first, "bytes": size}, *others]}


def input_cases(work: Path) -> dict[str, bool]:
    """Inputs that are links, not records or full of text: refused with a fixed error that echoes nothing from them."""
    checks: dict[str, bool] = {}
    env, other = scenario(work, "silver", "inputs")
    link = env.evidence / "publish/commit.json"
    target = other.evidence / "publish/commit.json"
    link.unlink()
    link.symlink_to(target)
    code, failed, printed = accept(env)
    checks["a linked evidence file is refused and no report is written"] = code == 1 and not (env.root / "qualification.json").exists() and "link" in printed
    env, other = scenario(work, "silver", "folder link")
    moved = env.root / "evidence_real"
    env.evidence.rename(moved)
    env.evidence.symlink_to(moved)
    code, failed, printed = accept(env)
    checks["a linked evidence folder is refused"] = code == 1 and not (env.root / "qualification.json").exists()
    env, other = scenario(work, "silver", "array")
    (env.evidence / "publish/commit.json").write_text("[1]")
    code, failed, printed = accept(env)
    checks["a record that is not an object is refused with a fixed error"] = (
        code == 1 and not (env.root / "qualification.json").exists() and "[1]" not in printed
    )
    env, other = scenario(work, "silver", "fingerprint text")
    rewrite(env, "publish/reconcile.json", lambda d: d["tables"][sorted(d["tables"])[0]].update(fingerprint=MARKER, export_fingerprint=MARKER))
    code, failed, printed = accept(env)
    checks["an invalid fingerprint fails the report and is not echoed into it"] = code == 1 and NAMES["fingerprints"] in failed and MARKER not in printed
    env, other = scenario(work, "silver", "reason text")
    edit(env.root / "describe.json", lambda d: d["tasks"][0]["containers"][2].update(exitCode=1, reason="SECRET-REASON-TEXT"))
    path = env.root / "describe.json"
    code, printed, error = run_cli(["task", "--layer", "silver", "--describe", str(path)])
    checks["the task check does not echo a container reason"] = code == 1 and "SECRET-REASON-TEXT" not in printed + error
    for name, size in (("a decimal", 100.9), ("text", "100"), ("a truth value", True), ("a negative number", -1), ("no value", None)):
        env, _ = scenario(work, "silver", f"object size {name}")
        write(env.root / "after.json", resized(json.loads((env.root / "after.json").read_text()), size))
        code, _, printed = accept(env)
        checks[f"a version listing with {name} as the object size is refused"] = (
            code == 1 and "is not a version listing" in printed and not (env.root / "qualification.json").exists()
        )
    return checks


def command_cases(work: Path) -> dict[str, bool]:
    env, _ = scenario(work, "silver", "commands")
    approval, signed = env.root / "new_approval.json", env.root / "qualification.json"
    approve = ["approve", "--layer", "silver", "--run", SILVER_RUN, "--code-sha256", "a" * 64, "--out", str(approval)]
    checks = {"approve: the owner step is gone and writes nothing": run_cli(approve)[0] == 2 and not approval.exists()}
    checks["sign: the owner step is gone"] = run_cli(["sign", "--report", str(signed), "--owner", "SYNTHETIC owner"])[0] == 2
    checks["report: the approval flag is gone"] = run_cli([*report_arguments(env, env.root / "with_approval.json"), "--approval", str(approval)])[0] == 2
    tracked, outside = ROOT / "docs/layer_acceptance_report_must_not_exist.json", Path(tempfile.gettempdir()) / "layer_acceptance_outside_the_repository.json"
    checks["report: a path that Git tracks is refused"] = run_cli(report_arguments(env, tracked))[0] == 1 and not tracked.exists()
    checks["report: a path outside the repository is refused"] = run_cli(report_arguments(env, outside))[0] == 1 and not outside.exists()
    checks["report: Git ignores the data and plans folders"] = GIT_IGNORED(ROOT / "data/e2e/x.json") and GIT_IGNORED(ROOT / "plans/x/signed.json")
    return checks


def archive_cases(work: Path) -> dict[str, bool]:
    """The publish contract is read from the run's staged ``code.tar.gz`` beside ``code.sha256``, never from the checkout."""
    checks: dict[str, bool] = {}
    other = "ab" * 20  # a revision that this checkout does not hold
    env = make(work, "archive_other_revision", replace(spec("silver", SILVER_RUN, "a"), revision=other), checked=False)
    code, failed, printed = accept(env)
    checks["a run whose revision is not this checkout's passes from its staged archive"] = code == 0 and not failed
    written = env.root / "qualification.json"
    checks["the report hashes the staged archive"] = written.is_file() and "code_archive" in json.loads(written.read_text()).get("file_sha256", {})
    env = make(work, "archive_tampered", spec("silver", SILVER_RUN, "a"), checked=False)
    env.root.joinpath("code.tar.gz").write_bytes(archive_for("other", REVISION))
    code, failed, printed = accept(env)
    checks["an archive that does not match code.sha256 is refused and no report is written"] = (
        code == 1 and "does not match its code.sha256" in printed and not env.root.joinpath("qualification.json").exists()
    )
    env = make(work, "archive_missing", spec("silver", SILVER_RUN, "a"), checked=False)
    env.root.joinpath("code.tar.gz").unlink()
    code, failed, printed = accept(env)
    checks["a missing staged archive is refused and nothing falls back to this checkout"] = (
        code == 1 and "staged code archive is missing" in printed and not env.root.joinpath("qualification.json").exists()
    )
    env = make(work, "archive_commit", replace(spec("silver", SILVER_RUN, "a"), revision=other), checked=False)
    edit(env.evidence / "layer_run.json", lambda d: d.update(git_revision=REVISION))
    code, failed, printed = accept(env)
    checks["an archive of another commit than the run's revision is refused"] = code == 1 and "revision of the run" in printed
    env = make(work, "archive_edited", replace(spec("silver", SILVER_RUN, "a"), edited=acceptance.CONTRACT["silver"]), checked=False)
    code, failed, _ = accept(env)
    checks["the tables of the archive's contract are the reference, not the checkout's"] = code == 1 and NAMES["sets"] in failed
    env = make(work, "archive_legacy_pins", replace(spec("silver", SILVER_RUN, "a"), legacy_pins=True), checked=False)
    code, failed, _ = accept(env)
    # Read without the parser under test, which also makes the pin of the fixture.
    declared = {
        table["name"] for source in importlib.import_module("yaml").safe_load(frozen_text(manifest_source.SOURCES))["sources"] for table in source["tables"]
    }
    mapped = {entry["table"] for entry in frozen(manifest_source.BRONZE_MAP)["tables"]}
    expected = ((mapped & declared) | {"file_metadata"}) - set(LEGACY_UNPINNED)
    checks["a run of the revision before the stored copies were pinned passes with its own pin"] = code == 0 and not failed and set(env.spec.pinned) == expected
    env = make(work, "archive_current_short_pin", spec("silver", SILVER_RUN, "a"), checked=False)
    edit(env.evidence / "pins.json", lambda d: d.pop("stored_copies"))
    code, failed, _ = accept(env)
    checks["a run of this revision is refused without the stored copies pin"] = code == 1 and NAMES["bronze"] in failed
    for table in ("column_map", "file_preambles"):
        env = make(work, f"archive_current_short_pin_{table}", spec("silver", SILVER_RUN, "a"), checked=False)
        edit(env.evidence / "pins.json", functools.partial(drop_key, table))
        code, failed, _ = accept(env)
        checks[f"a run of this revision is refused without the {table} pin, which its silver tests read"] = code == 1 and NAMES["bronze"] in failed
    env = make(work, "archive_legacy_full_pin", replace(spec("silver", SILVER_RUN, "a"), legacy_pins=True), checked=False)
    edit(env.evidence / "pins.json", lambda d: d.update(stored_copies="999"))
    code, failed, _ = accept(env)
    checks["a run of the earlier revision is refused with a pin its revision does not take"] = code == 1 and NAMES["bronze"] in failed
    env = make(work, "archive_broken_pins", replace(spec("silver", SILVER_RUN, "a"), broken_pins=True), checked=False)
    code, failed, printed = accept(env)
    checks["a run manifest whose pin list is not what its own declarations give is refused"] = (
        code == 1 and "run manifest" in printed and "pin_tables" in printed and not env.root.joinpath("qualification.json").exists()
    )
    env = make(work, "archive_no_manifest", replace(spec("silver", SILVER_RUN, "a"), bare=True), checked=False)
    code, failed, printed = accept(env)
    checks["a staged archive without a run manifest is refused with the drain instruction and nothing falls back to the contract files"] = (
        code == 1 and "no run manifest" in printed and "drain it" in printed and not env.root.joinpath("qualification.json").exists()
    )
    return checks


def base_chain(work: Path, slug: str, *, checked: bool = True) -> Env:
    """A passed silver -> gold -> base features chain for model set cases."""
    silver = make(work, f"{slug}_silver", spec("silver", SILVER_RUN, "a"))
    gold = make(work, f"{slug}_gold", spec("gold", GOLD_RUN, "c"), silver)
    return make(work, f"{slug}_base", spec("features", BASE_FEATURES_RUN, "e", feature_set=feature_sets.BASE), gold, checked=checked)


def model_set_env(
    work: Path,
    slug: str,
    base: Env,
    feature_set: str = "m1",
    *,
    tables: tuple[str, ...] | None = None,
    online: str = "",
    include_schema: bool = True,
) -> Env:
    """Build one real-shaped model set run folder on top of ``base``."""
    run = model_features_run_id(BASE_FEATURES_RUN, feature_set)
    item = spec("features", run, MODEL_SET_TAGS[feature_set], tables, feature_set=feature_set, include_schema=include_schema, online=online)
    env = Env(work / slug, item, base)
    build_records(env)
    return env


def set_override(env: Env, name: str, value: str) -> None:
    def apply(document: dict[str, Any]) -> None:
        for container in document["tasks"][0]["overrides"]["containerOverrides"]:
            for item in container.get("environment", []):
                if item["name"] == name:
                    item["value"] = value

    edit(env.root / "describe.json", apply)


def model_set_cases(work: Path) -> dict[str, bool]:
    """H2 of a model set run: its input is the folder of each table of its base run, as the pin step of the driver lists them, and never the gold prefix."""
    matrices = {f"lakehouse/features/{table}/" for table in features_input.base_tables()}
    label, spine = "lakehouse/features/label_matrix_hai_outcomes/data/new", "lakehouse/features/int_hospital_spine/data/new"

    def replace_version(document: dict[str, Any]) -> None:
        next(item for item in document["versions"] if item["key"].startswith("lakehouse/features/int_hospital_spine/")).update(version="other")

    def add_marker(document: dict[str, Any]) -> None:
        document["deleted"].append({"key": label, "version": "d1"})

    def recorded(change: Callable[[dict[str, Any]], object]) -> Callable[[Env], object]:
        return lambda env: edit(env.evidence / "layer_run.json", lambda d: change(d["input_listing"]))

    def matrices_only(listing: dict[str, Any]) -> None:
        listing["prefixes"] = {prefix: entry for prefix, entry in listing["prefixes"].items() if prefix in matrices}

    base = base_chain(work, "h2_chain")
    gold_listing = json.loads((base.evidence / "layer_run.json").read_text())["input_listing"]
    planned: list[tuple[str, Callable[[Env], object], set[str]]] = [
        ("a good run passes", lambda e: None, set()),
        (
            "writes to a sibling set's table, the ledger and the catalog backups are no input",
            lambda e: add_versions(e, [f"lakehouse/features/{name}/data/new" for name in ("feature_matrix_m2", "publish_runs", "catalog_backups")]),
            set(),
        ),
        ("an object added to the label table during the task", lambda e: add_versions(e, [label]), {NAMES["same"]}),
        ("an object added to the spine during the task", lambda e: add_versions(e, [spine]), {NAMES["same"]}),
        ("a delete marker added to the label table during the task", lambda e: edit(e.root / "after.json", add_marker), {NAMES["same"]}),
        (
            "an object added to the label table after the pin and before the listing",
            lambda e: add_versions(e, [label], ("before.json", "after.json")),
            {NAMES["listing"]},
        ),
        (
            "another version of the spine than the pin saw",
            lambda e: edit_each(e.root, ("before.json", "after.json"), replace_version),
            {NAMES["listing"]},
        ),
        ("a pin that lists the domain matrices only", recorded(matrices_only), {NAMES["listing"]}),
        ("a pin that lists the gold prefix", lambda e: edit(e.evidence / "layer_run.json", lambda d: d.update(input_listing=gold_listing)), {NAMES["listing"]}),
    ]
    checks: dict[str, bool] = {}
    for label_text, change, expected in planned:
        slug = re.sub("[^a-z0-9]+", "_", f"h2_set_{label_text}")
        env = model_set_env(work, slug, base, "m1")
        change(env)
        code, failed, _ = accept(env)
        checks[f"a model set run: {label_text}"] = set(failed) == expected and code == (1 if expected else 0)
    empty_env = model_set_env(work, "h2_empty_folder", base, "m1")
    empty_entries = model_set_input_entries(empty_env.spec, empty="int_hospital_spine")
    empty_bucket = FakeBucket(empty_entries)
    empty_job = layer_run.Job("features", empty_env.spec.run, "real", empty_env.root, feature_set="m1")
    empty_listing = {"prefixes": {prefix: layer_run.input_listing(empty_bucket, "bucket", prefix) for prefix in layer_run.input_prefixes(empty_job)}}
    edit(empty_env.evidence / "layer_run.json", lambda d: d.update(input_listing=empty_listing))
    before_empty = cli_listing(
        empty_entries + [{"Key": f"lakehouse/run_stage/{empty_env.spec.run}/inputs/code.tar.gz", "VersionId": "s1", "ETag": '"s"', "Size": 5}]
    )
    added_empty = [
        {"Key": f"{acceptance.WRITE_PREFIXES['features'][0]}table/data.parquet", "VersionId": "n1", "ETag": '"n"', "Size": 9},
        {"Key": f"lakehouse/layer_runs/features/{empty_env.spec.run}/layer_run.json", "VersionId": "n2", "ETag": '"n"', "Size": 9},
    ]
    after_empty = {"versions": [*before_empty["versions"], *cli_listing(added_empty)["versions"]], "deleted": before_empty["deleted"]}
    write(empty_env.root / "before.json", before_empty)
    write(empty_env.root / "after.json", after_empty)
    checks["a model set run: a base table folder without objects guards nothing and fails"] = accept(empty_env)[1] == [NAMES["listing"]]
    base_check_env = base_chain(work, "h2_base_check", checked=False)
    code, failed, _ = accept(base_check_env)
    checks["a run of the base set is held to the gold prefix"] = code == 0 and not failed
    return checks


def base_and_model_set_cases(work: Path) -> dict[str, bool]:
    """Acceptance of base and model set runs: shape, binding, tables and pin, base producer, Feast by shape, sibling writes and report feature_set."""
    checks: dict[str, bool] = {}

    # 1 & 2. Good base run and good model set runs (m1 to m6, plus held online load for m1)
    base = base_chain(work, "sets_good", checked=False)
    code, failed, _ = accept(base)
    base_report = json.loads((base.root / "qualification.json").read_text()) if (base.root / "qualification.json").is_file() else {}
    checks["a good base run passes and records feature_set base"] = (
        code == 0
        and not failed
        and base_report.get("passed") is True
        and base_report.get("feature_set") == "base"
        and len(base_report.get("tables", {})) == len(CONTRACT_TABLES["features"])
    )
    if code != 0 or failed:
        # Build a separate checked base only if it passed; otherwise fail fast with clear entries for dependent cases.
        return checks

    for set_id in feature_sets.MODEL_SETS:
        env = model_set_env(work, f"sets_good_{set_id}", base, set_id)
        code, failed, _ = accept(env)
        document = json.loads((env.root / "qualification.json").read_text()) if (env.root / "qualification.json").is_file() else {}
        expected_table = FEATURE_SCHEMA_DOC["model_sets"][set_id]["table"]
        checks[f"a good {set_id} run passes with its one table and feature_set"] = (
            code == 0
            and not failed
            and document.get("passed") is True
            and document.get("feature_set") == set_id
            and list(document.get("tables", {})) == [expected_table]
        )
        if set_id == "m1":
            hashed = set(document.get("file_sha256", {}))
            needed = {
                "base_pins.json",
                "features_snapshot.json",
                "feast_apply.json",
                "feast_materialize.json",
                "input/features_snapshot.json",
                "input/publish/commit.json",
                "input/feast_apply.json",
                "input/report",
                "code_archive",
            }
            checks["m1 report hashes its base pin, Feast records, base producer records and archive"] = needed <= hashed

    held_m1 = model_set_env(work, "sets_good_m1_hold", base, "m1", online=feature_sets.HOLD)
    code, failed, _ = accept(held_m1)
    held_doc = json.loads((held_m1.root / "qualification.json").read_text()) if (held_m1.root / "qualification.json").is_file() else {}
    checks["a good m1 run with online hold and matching online_hold.json passes and hashes the hold"] = (
        code == 0 and not failed and "online_hold.json" in held_doc.get("file_sha256", {})
    )

    own_family_m1 = model_set_env(work, "sets_m1_own_family_key", base, "m1")
    add_versions(own_family_m1, [f"lakehouse/launch_records/families/features_m1/{own_family_m1.spec.run}.json"])
    code, failed, _ = accept(own_family_m1)
    checks["m1 family index key under features_m1 passes"] = code == 0 and not failed

    wrong_family_key = model_set_env(work, "sets_m1_features_family_key", base, "m1")
    add_versions(wrong_family_key, [f"lakehouse/launch_records/families/features/{wrong_family_key.spec.run}.json"])
    code, failed, _ = accept(wrong_family_key)
    checks["m1 family index key under features (not features_m1) fails scope"] = code == 1 and failed == [NAMES["scope"]]

    def update_with(values: dict[str, Any]) -> Callable[[dict[str, Any]], None]:
        return lambda d: d.update(values)

    # 3. Shape and binding defects
    for label, bad_value in (("unknown set m7", "m7"), ("empty string", ""), ("null", None), ("all", "all")):
        env = model_set_env(work, f"sets_bad_shape_{re.sub('[^a-z0-9]+', '_', label)}", base, "m1")
        edit(env.evidence / "layer_run.json", update_with({"feature_set": bad_value}))
        code, _, printed = accept(env)
        checks[f"layer_run.json with unsupported feature_set ({label}) is refused with fixed text"] = (
            code == 1
            and not (env.root / "qualification.json").exists()
            and "unsupported feature set" in printed
            and (bad_value is None or not bad_value or str(bad_value) not in printed)
        )

    no_schema = model_set_env(work, "sets_no_feature_schema", base, "m1", include_schema=False)
    code, _, printed = accept(no_schema)
    checks["a features archive without feature_schema.json is refused and writes no report"] = (
        code == 1 and not (no_schema.root / "qualification.json").exists() and "staged code archive" in printed
    )

    m1_defects: list[tuple[str, Callable[[Env], object], set[str]]] = [
        # Case 3: binding
        (
            "m1 records under the features task definition family fail",
            lambda e: edit_task(
                e.root / "describe.json", lambda t: t.update(taskDefinitionArn=t["taskDefinitionArn"].replace("_job_features_m1_", "_job_features_"))
            ),
            {NAMES["task"]},
        ),
        (
            "m1 launch records under job features fail",
            lambda e: edit_each(e.root / "launch", ("claim.json", "01/started.json", "01/end.json"), lambda d: d.update(job="features")),
            {NAMES["launch"]},
        ),
        ("m1 with FEATURE_SET override of m2 fails", lambda e: set_override(e, "FEATURE_SET", "m2"), {NAMES["task"]}),
        (
            "m1 features_snapshot.json naming m2 fails",
            lambda e: edit(e.evidence / "features_snapshot.json", lambda d: d.update(feature_set="m2")),
            {NAMES["features_record"]},
        ),
        (
            "m1 features_snapshot.json naming another base_run fails",
            lambda e: edit(e.evidence / "features_snapshot.json", lambda d: d.update(base_run="features_00000000")),
            {NAMES["features_record"]},
        ),
        # Case 4: pin
        (
            "m1 base pin missing a domain matrix fails",
            lambda e: edit(e.evidence / "base_pins.json", lambda d: d["snapshot_set"].pop(sorted(d["snapshot_set"])[0])),
            {NAMES["base_pin"], NAMES["base_producer_set"]},
        ),
        (
            "m1 base pin with a snapshot other than the base commit's fails",
            lambda e: edit(e.evidence / "base_pins.json", lambda d: d["snapshot_set"].update({sorted(d["snapshot_set"])[0]: 987654})),
            {NAMES["base_producer_set"]},
        ),
        (
            "m1 base pin with a wrong base_row_sha256 fails",
            lambda e: edit(e.evidence / "base_pins.json", lambda d: d.update(base_row_sha256="0" * 64)),
            {NAMES["base_row_digest"]},
        ),
        (
            "m1 base pin with a malformed base_row_sha256 fails",
            lambda e: edit(e.evidence / "base_pins.json", lambda d: d.update(base_row_sha256="not-a-digest")),
            {NAMES["base_pin"], NAMES["base_row_digest"]},
        ),
        (
            "m1 base pin with gold namespace fails",
            lambda e: edit(e.evidence / "base_pins.json", lambda d: d.update(namespace="gold")),
            {NAMES["base_pin"]},
        ),
        # Further: commit of two tables
        (
            "m1 commit of two tables fails",
            lambda e: edit(e.evidence / "publish/commit.json", lambda d: d["snapshot_set"].update(feature_matrix_m2=99999)),
            {NAMES["sets"], NAMES["snapshots"], NAMES["features_record"], NAMES["feast_set_apply"]},
        ),
        # Further: Feast apply and load rules
        (
            "m1 feast_apply.json with wrong feature_set fails",
            lambda e: edit(e.evidence / "feast_apply.json", lambda d: d.update(feature_set="m2")),
            {NAMES["feast_set_apply"]},
        ),
        (
            "m1 feast_apply.json with wrong base_run fails",
            lambda e: edit(e.evidence / "feast_apply.json", lambda d: d.update(base_run="features_00000000")),
            {NAMES["feast_set_apply"]},
        ),
        (
            "m1 feast_apply.json with wrong base_publication digest fails",
            lambda e: edit(e.evidence / "feast_apply.json", lambda d: d["base_publication"].update(snapshot_set_sha256="0" * 64)),
            {NAMES["feast_set_apply"]},
        ),
        (
            "m1 feast_apply.json with wrong set_schema_sha256 fails",
            lambda e: edit(e.evidence / "feast_apply.json", lambda d: d.update(set_schema_sha256="0" * 64)),
            {NAMES["feast_set_apply"]},
        ),
        (
            "m1 feast_materialize.json with online offline fails",
            lambda e: edit(e.evidence / "feast_materialize.json", lambda d: (d.update(online="offline"), d.pop("load_id", None))),
            {NAMES["feast_set_load"]},
        ),
        (
            "m1 feast_materialize.json with load and no load_id fails",
            lambda e: edit(e.evidence / "feast_materialize.json", lambda d: d.pop("load_id")),
            {NAMES["feast_set_load"]},
        ),
        (
            "m1 feast_materialize.json with hold and no online_hold.json fails",
            lambda e: edit(e.evidence / "feast_materialize.json", lambda d: (d.update(online="hold"), d.pop("load_id", None))),
            {NAMES["feast_set_load"]},
        ),
    ]
    for label, change, expected in m1_defects:
        env = model_set_env(work, re.sub("[^a-z0-9]+", "_", f"sets_m1_{label}"), base, "m1")
        change(env)
        code, failed, _ = accept(env)
        checks[label] = code == 1 and expected <= set(failed)

    # Further: two-table publish across all publish records
    two_tables = model_set_env(work, "sets_m1_two_tables_all", base, "m1", tables=("feature_matrix_m1", "feature_matrix_m2"))
    code, failed, _ = accept(two_tables)
    checks["m1 publish of two tables across all records fails sets"] = code == 1 and NAMES["sets"] in failed

    # Further: online: load and online: hold for offline set m3 fail
    for action, extra in (("load", {"load_id": "abc123"}), ("hold", {})):
        env = model_set_env(work, f"sets_m3_online_{action}", base, "m3")
        edit(env.evidence / "feast_materialize.json", update_with({"online": action, **extra}))
        code, failed, _ = accept(env)
        checks[f"online: {action} for offline set m3 fails"] = code == 1 and failed == [NAMES["feast_set_load"]]

    # Further: hold with mismatched online_hold.json fails
    for label, change in (
        ("wrong feature_set", lambda d: d.update(feature_set="m2")),
        ("wrong set_schema_sha256", lambda d: d.update(set_schema_sha256="0" * 64)),
        ("empty production list", lambda d: d.update(production_set_schema_sha256=[])),
    ):
        env = model_set_env(work, re.sub("[^a-z0-9]+", "_", f"sets_hold_bad_{label}"), base, "m1", online=feature_sets.HOLD)
        edit(env.evidence / "online_hold.json", change)
        code, failed, _ = accept(env)
        checks[f"m1 online_hold.json with {label} fails"] = code == 1 and failed == [NAMES["feast_set_load"]]

    # Base defects
    for label, change, expected in (
        ("base with FEATURE_SET override of m1 fails", lambda e: set_override(e, "FEATURE_SET", "m1"), {NAMES["task"]}),
        (
            "base with feast_materialize online offline fails",
            lambda e: edit(e.evidence / "feast_materialize.json", lambda d: d.update(online="offline")),
            {NAMES["feast_base_load"]},
        ),
        (
            "base with feast_materialize load_id fails",
            lambda e: edit(e.evidence / "feast_materialize.json", lambda d: d.update(load_id="abc")),
            {NAMES["feast_base_load"]},
        ),
        (
            "base features_snapshot.json without feature_set fails",
            lambda e: edit(e.evidence / "features_snapshot.json", lambda d: d.pop("feature_set")),
            {NAMES["features_record"]},
        ),
        (
            "base features_snapshot.json with a base_run fails",
            lambda e: edit(e.evidence / "features_snapshot.json", lambda d: d.update(base_run=BASE_FEATURES_RUN)),
            {NAMES["features_record"]},
        ),
    ):
        env = base_chain(work, re.sub("[^a-z0-9]+", "_", f"sets_base_{label}"), checked=False)
        change(env)
        code, failed, _ = accept(env)
        checks[label] = code == 1 and expected <= set(failed)

    # Case 5: producer report defects (each uses its own copy of the base folder so edits never leak)
    producer_defects: list[tuple[str, Callable[[Env], object], set[str]]] = [
        (
            "producer report of a model set fails",
            lambda e: edit(e.source.root / "qualification.json", lambda d: d.update(feature_set="m2")),
            {NAMES["base_passed"]},
        ),
        (
            "producer report that did not pass fails",
            lambda e: edit(e.source.root / "qualification.json", lambda d: d.update(passed=False)),
            {NAMES["base_passed"]},
        ),
        (
            "producer report that does not cover feast_apply.json fails",
            lambda e: edit(e.source.root / "qualification.json", lambda d: d["file_sha256"].pop("feast_apply.json")),
            {NAMES["base_passed"]},
        ),
        (
            "producer report with wrong feast_apply.json hash fails",
            lambda e: edit(e.source.root / "qualification.json", lambda d: d["file_sha256"].update({"feast_apply.json": "0" * 64})),
            {NAMES["base_passed"]},
        ),
        (
            "producer report that does not cover features_snapshot.json fails",
            lambda e: edit(e.source.root / "qualification.json", lambda d: d["file_sha256"].pop("features_snapshot.json")),
            {NAMES["base_passed"]},
        ),
        (
            "producer report that does not cover publish/commit.json fails",
            lambda e: edit(e.source.root / "qualification.json", lambda d: d["file_sha256"].pop("publish/commit.json")),
            {NAMES["base_passed"]},
        ),
        (
            "producer feast_apply.json commit time change breaks base_row_sha256",
            lambda e: rehash(e, "feast_apply.json", lambda d: d["publication"].update(committed_at="2026-11-02T10:00:00+00:00")),
            {NAMES["base_row_digest"]},
        ),
        (
            "producer features_snapshot.json of a model set fails",
            lambda e: rehash(e, "features_snapshot.json", lambda d: d.update(feature_set="m2")),
            {NAMES["base_producer_set"], NAMES["base_row_digest"]},
        ),
    ]
    for label, change, expected in producer_defects:
        slug = re.sub("[^a-z0-9]+", "_", f"sets_producer_{label}")
        local_base = base_chain(work, f"{slug}_b")
        env = model_set_env(work, slug, local_base, "m1")
        change(env)
        code, failed, _ = accept(env)
        checks[label] = code == 1 and expected <= set(failed)

    # Further: sibling uploads (pass with sibling claim, fail without claim, fail with train/drift claim, fail in silver/gold/base)
    sibling_run = model_features_run_id(BASE_FEATURES_RUN, "m2")
    sibling_upload = f"lakehouse/layer_runs/features/{sibling_run}/layer_run.json"
    sibling_claim = f"lakehouse/launch_records/{sibling_run}/features_m2/claim.json"

    sib_ok = model_set_env(work, "sets_sibling_claimed", base, "m1")
    add_versions(sib_ok, [sibling_claim, sibling_upload])
    code, failed, _ = accept(sib_ok)
    doc = json.loads((sib_ok.root / "qualification.json").read_text()) if (sib_ok.root / "qualification.json").is_file() else {}
    checks["a sibling upload passes with its model set claim and is listed in other_runs_writes"] = (
        code == 0
        and not failed
        and sorted(doc.get("other_runs_writes", {}).get("keys", [])) == sorted([sibling_claim, sibling_upload])
        and doc.get("out_of_scope") == {"count": 0, "keys": []}
    )

    sib_unclaimed = model_set_env(work, "sets_sibling_unclaimed", base, "m1")
    add_versions(sib_unclaimed, [sibling_upload])
    code, failed, _ = accept(sib_unclaimed)
    doc = json.loads((sib_unclaimed.root / "qualification.json").read_text()) if (sib_unclaimed.root / "qualification.json").is_file() else {}
    checks["a sibling upload without a claim fails scope and is listed out_of_scope"] = (
        code == 1 and failed == [NAMES["scope"]] and doc.get("out_of_scope") == {"count": 1, "keys": [sibling_upload]}
    )

    sib_non_sibling_claim = model_set_env(work, "sets_sibling_drift_claim", base, "m1")
    drift_claim = f"lakehouse/launch_records/{sibling_run}/drift/claim.json"
    add_versions(sib_non_sibling_claim, [drift_claim, sibling_upload])
    code, failed, _ = accept(sib_non_sibling_claim)
    doc = json.loads((sib_non_sibling_claim.root / "qualification.json").read_text()) if (sib_non_sibling_claim.root / "qualification.json").is_file() else {}
    checks["a layer_runs/features upload under a drift claim fails scope in a model set report"] = (
        code == 1 and failed == [NAMES["scope"]] and doc.get("out_of_scope") == {"count": 1, "keys": [sibling_upload]}
    )

    train_beside = model_set_env(work, "sets_train_beside", base, "m1")
    train_key = f"lakehouse/training/{sibling_run}/model.bin"
    add_versions(train_beside, [f"lakehouse/launch_records/{sibling_run}/train_m1/claim.json", train_key])
    code, failed, _ = accept(train_beside)
    doc = json.loads((train_beside.root / "qualification.json").read_text()) if (train_beside.root / "qualification.json").is_file() else {}
    checks["a training write beside a model set fails scope and is listed out_of_scope"] = (
        code == 1 and failed == [NAMES["scope"]] and doc.get("out_of_scope") == {"count": 1, "keys": [train_key]}
    )

    for layer_name in ("silver", "gold"):
        other_env, _ = scenario(work, layer_name, "sibling key")
        add_versions(other_env, [sibling_claim, sibling_upload])
        code, failed, _ = accept(other_env)
        doc = json.loads((other_env.root / "qualification.json").read_text()) if (other_env.root / "qualification.json").is_file() else {}
        checks[f"the same sibling key in a {layer_name} report still fails scope"] = (
            code == 1 and failed == [NAMES["scope"]] and doc.get("out_of_scope") == {"count": 1, "keys": [sibling_upload]}
        )

    base_sib = base_chain(work, "sets_base_sibling_key", checked=False)
    add_versions(base_sib, [sibling_claim, sibling_upload])
    code, failed, _ = accept(base_sib)
    doc = json.loads((base_sib.root / "qualification.json").read_text()) if (base_sib.root / "qualification.json").is_file() else {}
    checks["the same sibling key in a base features report still fails scope"] = (
        code == 1 and failed == [NAMES["scope"]] and doc.get("out_of_scope") == {"count": 1, "keys": [sibling_upload]}
    )

    return checks


def record_rule_cases(work: Path) -> dict[str, bool]:
    """One defect for each rule on the records of base and model set runs. The good shapes pass, and each defect fails exactly the check that names it."""
    apply, load, snapshot, hold = "feast_apply.json", "feast_materialize.json", "features_snapshot.json", "online_hold.json"
    other_run, set_hash = "features_00000000", feature_schema.set_schema_sha256("m1", schema=FEATURE_SCHEMA_DOC)
    checks: dict[str, bool] = {}

    def record(name: str, **values: Any) -> Callable[[Env], object]:
        return lambda e: edit(e.evidence / name, lambda d: d.update(values))

    def source(name: str, **values: Any) -> Callable[[Env], object]:
        return lambda e: rehash(e, name, lambda d: d.update(values))

    def report(**values: Any) -> Callable[[Env], object]:
        return lambda e: edit(e.source.root / "qualification.json", lambda d: d.update(values))

    def with_hold(feature_set: str, run: str, base_run: str, schema_hash: str) -> Callable[[Env], object]:
        document = {"schema": 1, "feature_set": feature_set, "run_id": run, "base_run": base_run, "set_schema_sha256": schema_hash}
        return lambda e: write(e.evidence / hold, {**document, "production_set_schema_sha256": ["0" * 64]})

    def released(env: Env) -> None:
        """Release the held load as the release phase does. The hold and the materialize record stay, and the release record lies beside them."""
        feast_sets.release(
            "m1",
            env.spec.run,
            schema=FEATURE_SCHEMA_DOC,
            schema_sha256=FEATURE_SCHEMA_SHA256,
            holds=feast_sets.RunFolderStore(env.evidence, env.spec.run),
            loader=lambda request: str(uuid.UUID(int=1, version=4)),
            newest_run=lambda feature_set: env.spec.run,
            production=lambda: {},
        )
        if not (env.evidence / feast_sets.RELEASE_NAME).is_file():
            raise RuntimeError("the release wrote no record")

    def folder_count_as_decimal(env: Env) -> None:
        edit(env.evidence / "layer_run.json", lambda d: as_decimal(next(iter(d["input_listing"]["prefixes"].values())), "versions"))

    def sibling_of_own_job(env: Env) -> None:
        add_versions(env, [f"lakehouse/launch_records/{OTHER_RUN_ID}/features_m1/claim.json", f"lakehouse/layer_runs/features/{OTHER_RUN_ID}/layer_run.json"])

    def judge(label: str, env: Env, change: Callable[[Env], object], expected: set[str]) -> None:
        change(env)
        code, failed, _ = accept(env)
        checks[label] = set(failed) == expected and code == (1 if expected else 0)

    base = base_chain(work, "rules")
    gold = base.source
    single = make(work, "rules_single", spec("features", BASE_FEATURES_RUN, "e"), gold)
    m1, m3 = (model_features_run_id(BASE_FEATURES_RUN, name) for name in ("m1", "m3"))
    m3_hash = feature_schema.set_schema_sha256("m3", schema=FEATURE_SCHEMA_DOC)
    base_defects: list[tuple[str, Callable[[Env], object], str]] = [
        ("base with a hold record", with_hold("m1", BASE_FEATURES_RUN, other_run, set_hash), "feast_base_load"),
        ("base materialize with a base_run", record(load, base_run=other_run), "feast_base_load"),
        ("base materialize with a set schema hash", record(load, set_schema_sha256=set_hash), "feast_base_load"),
        ("base materialize without base_run", lambda e: edit(e.evidence / load, functools.partial(drop_key, "base_run")), "feast_base_load"),
        ("base materialize without set_schema_sha256", lambda e: edit(e.evidence / load, functools.partial(drop_key, "set_schema_sha256")), "feast_base_load"),
        ("base materialize of another feature schema", record(load, feature_schema_sha256="0" * 64), "feast_base_load"),
        ("base apply with a base_run", record(apply, base_run=other_run), "feast_apply"),
        ("base apply with a base publication", record(apply, base_publication={"run_id": other_run}), "feast_apply"),
        ("base apply with a set schema hash", record(apply, set_schema_sha256=set_hash), "feast_apply"),
        ("base apply of another feature schema", record(apply, feature_schema_sha256="0" * 64), "feast_apply"),
        ("base apply with a decimal table count", lambda e: edit(e.evidence / apply, lambda d: as_decimal(d["publication"], "tables")), "feast_apply"),
    ]
    for number, (label, change, name) in enumerate(base_defects):
        env = Env(work / f"rules_base_{number}", base.spec, gold)
        build_records(env)
        judge(label, env, change, {NAMES[name]})

    planned: list[tuple[str, str, str, Callable[[Env], object], str]] = [
        ("m1 held and later released passes with its hold and release records", "m1", feature_sets.HOLD, released, ""),
        ("m1 loaded with a hold record", "m1", "", with_hold("m1", m1, BASE_FEATURES_RUN, set_hash), "feast_set_load"),
        ("m3 offline with a hold record", "m3", "", with_hold("m3", m3, BASE_FEATURES_RUN, m3_hash), "feast_set_load"),
        ("m1 materialize of another set", "m1", "", record(load, feature_set="m2"), "feast_set_load"),
        ("m1 materialize of another base run", "m1", "", record(load, base_run=other_run), "feast_set_load"),
        ("m1 materialize with another set schema hash", "m1", "", record(load, set_schema_sha256="0" * 64), "feast_set_load"),
        ("m1 materialize of another feature schema", "m1", "", record(load, feature_schema_sha256="0" * 64), "feast_set_load"),
        ("m1 hold of another base run", "m1", feature_sets.HOLD, record(hold, base_run=other_run), "feast_set_load"),
        ("m1 hold whose Production has the same schema", "m1", feature_sets.HOLD, record(hold, production_set_schema_sha256=[set_hash]), "feast_set_load"),
        ("m1 hold whose schema version is a truth value", "m1", feature_sets.HOLD, record(hold, schema=True), "feast_set_load"),
        ("m1 apply of another feature schema", "m1", "", record(apply, feature_schema_sha256="0" * 64), "feast_set_apply"),
        (
            "m1 apply whose table count is a truth value",
            "m1",
            "",
            lambda e: edit(e.evidence / apply, lambda d: d["publication"].update(tables=True)),
            "feast_set_apply",
        ),
        (
            "m1 apply with a decimal base table count",
            "m1",
            "",
            lambda e: edit(e.evidence / apply, lambda d: as_decimal(d["base_publication"], "tables")),
            "feast_set_apply",
        ),
        ("m1 pin whose folder listing count is a decimal", "m1", "", folder_count_as_decimal, "listing"),
        ("an upload of another run of the same model set", "m1", "", sibling_of_own_job, "scope"),
    ]
    for number, (label, feature_set, online, change, name) in enumerate(planned):
        judge(label, model_set_env(work, f"rules_set_{number}", base, feature_set, online=online), change, {NAMES[name]} if name else set())

    producer: list[tuple[str, Env, Callable[[Env], object], set[str]]] = [
        ("a base run of the single path passes", single, lambda e: None, set()),
        ("a single path report over a base snapshot record", base, report(feature_set=None), {"base_passed"}),
        ("a base report over a single path snapshot record", single, report(feature_set="base"), {"base_passed"}),
        ("a producer report of another layer", base, report(layer="gold"), {"base_passed"}),
        ("a producer report of another run", base, report(run_id=other_run), {"base_passed"}),
        ("a producer snapshot record with a null set", single, source(snapshot, feature_set=None), {"base_producer_set", "base_row_digest"}),
        ("a producer apply record with a set", base, source(apply, feature_set="base"), {"base_row_digest"}),
        ("a producer apply record with a base_run", base, source(apply, base_run=other_run), {"base_row_digest"}),
        ("a producer apply record with a set schema hash", base, source(apply, set_schema_sha256=set_hash), {"base_row_digest"}),
        ("a producer apply record with a base publication", base, source(apply, base_publication={"run_id": other_run}), {"base_row_digest"}),
        ("a producer publication of another run", base, lambda e: rehash(e, apply, lambda d: d["publication"].update(run_id=other_run)), {"base_row_digest"}),
        (
            "a producer apply record with a decimal table count",
            base,
            lambda e: rehash(e, apply, lambda d: as_decimal(d["publication"], "tables")),
            {"base_row_digest"},
        ),
        (
            "a producer snapshot record with a decimal snapshot ID",
            base,
            lambda e: rehash(e, snapshot, first_snapshot_as_decimal),
            {"base_producer_set", "base_row_digest"},
        ),
        (
            "a base pin with a decimal snapshot ID",
            base,
            lambda e: edit(e.evidence / "base_pins.json", first_snapshot_as_decimal),
            {"base_pin", "base_producer_set"},
        ),
    ]
    for number, (label, origin, change, names) in enumerate(producer):
        shutil.copytree(origin.root, work / f"rules_producer_{number}")
        local = Env(work / f"rules_producer_{number}", origin.spec, origin.producer)
        judge(label, model_set_env(work, f"rules_reader_{number}", local, "m1"), change, {NAMES[name] for name in names})
    return checks


def static_cases() -> dict[str, bool]:
    """The command's constants equal the files they restate."""
    writer = (ROOT / "infra/iam/job_writer.tf").read_text()
    prefixes = {
        layer: {f"lakehouse/{name}/" for name in re.findall(r'"([a-z_]+)"', body)}
        for layer, body in re.findall(r"(silver|gold|features) = \{\s*prefixes\s*=\s*\[([^\]]*)\]", writer)
    }
    catalog = json.loads(acceptance.JOBS_FILE.read_text())["jobs"]
    return {
        "the write prefixes equal the layer writer roles": all(
            set(acceptance.WRITE_PREFIXES[layer]) - {"metadata/dbt/", "lakehouse/feast/registry.pb"} == prefixes[layer] for layer in acceptance.LAYERS
        ),
        "the lease folder equals the layer driver's": acceptance.LEASE_PREFIX == layer_run.LEASE_PREFIX,
        "the features role may also write the Feast registry": 'job_layer_run_registry_key   = "lakehouse/feast/registry.pb"' in writer,
        "the gold role may also write the fixed dbt keys, and each layer only its own dbt prefix": (
            '"${local.bronze_bucket_arn}/metadata/dbt/${name}" if each.key == "gold"' in writer
            and '"${local.bronze_bucket_arn}/metadata/dbt/${each.key}/*"' in writer
            and '"${local.bronze_bucket_arn}/metadata/dbt/*"' not in writer
        ),
        "the expected containers are init and the job catalog's containers": all(
            acceptance.expected_containers(layer) == ["init", *catalog[layer]["containers"]] for layer in acceptance.LAYERS
        ),
        "the contract tables are read from the frozen revision": all(len(CONTRACT_TABLES[layer]) > 1 for layer in acceptance.LAYERS),
        "the restated domain matrix rule equals feature_sets.domain_tables": (
            hasattr(acceptance, "domain_tables") and sorted(acceptance.domain_tables(FEATURE_SCHEMA_DOC)) == feature_sets.domain_tables(FEATURE_SCHEMA_DOC)
        ),
        "the restated base row digest rule equals feature_sets.base_row_digest": (
            hasattr(acceptance, "base_row_digest")
            and acceptance.base_row_digest(
                {"run_id": BASE_FEATURES_RUN, "committed_at": "2026-11-02T09:00:00+00:00", "snapshot_set": {"a": 1, "b": 2}, "base_run": None}
            )
            == feature_sets.base_row_digest(
                {"run_id": BASE_FEATURES_RUN, "committed_at": "2026-11-02T09:00:00+00:00", "snapshot_set": {"a": 1, "b": 2}, "base_run": None}
            )
        ),
        "the feature schema hash rule equals publication_reads.read_schema": acceptance.feature_schema_sha256("", lambda _, path: (ROOT / path).read_text())
        == read_schema()[1],
        "the restated set schema hash rule equals feature_schema.set_schema_sha256": (
            hasattr(acceptance, "set_schema_sha256")
            and all(
                acceptance.set_schema_sha256(FEATURE_SCHEMA_DOC, set_id) == feature_schema.set_schema_sha256(set_id, schema=FEATURE_SCHEMA_DOC)
                for set_id in feature_sets.MODEL_SETS
            )
        ),
    }


def group(name: str, function: Callable[..., dict[str, bool]], *arguments: Any) -> dict[str, bool]:
    """Run one group of cases. A good run that fails to build is one failed check and not a crash."""
    try:
        return function(*arguments)
    except RuntimeError as error:
        return {f"{name}: {error}": False}


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--out", type=Path, required=True, help="a new directory for the report")
    args = parser.parse_args()
    out = args.out.expanduser().absolute()
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    work = Path(tempfile.mkdtemp(prefix="SYNTHETIC_layer_acceptance_", dir=out))
    results: dict[str, dict[str, bool]] = {"features is accepted": {"the acceptance command covers features": "features" in acceptance.LAYERS}}
    results["static"] = static_cases()
    try:
        with mock.patch.object(acceptance, "ignored", lambda path: str(path).startswith(str(work))):
            results["good"] = group("good", good_cases, work)
            results["passed dependencies"] = group("passed dependencies", passed_dependency_cases, work)
            results["carried silver"] = group("carried silver", carried_cases, work)
            for layer in acceptance.LAYERS:
                results[f"defects {layer}"] = group(f"defects {layer}", cases, work, layer)
            results["inputs"] = group("inputs", input_cases, work)
            results["guard"] = group("guard", guard_cases, work)
            results["host twin"] = group("host twin", host_twin_cases, work)
            results["other runs"] = group("other runs", other_run_cases, work)
            results["model set input"] = group("model set input", model_set_cases, work)
            results["base and model sets"] = group("base and model sets", base_and_model_set_cases, work)
            results["record rules"] = group("record rules", record_rule_cases, work)
            results["publish lease"] = group("publish lease", lease_cases, work)
            results["archive"] = group("archive", archive_cases, work)
            results["commands"] = command_cases(work)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    passed = all(all(checks.values()) for checks in results.values())
    (out / "report.json").write_text(json.dumps({"passed": passed, "results": results}, indent=2, sort_keys=True) + "\n")
    for name, checks in results.items():
        for check, ok in checks.items():
            sys.stdout.write(f"{'PASS' if ok else 'FAIL'} {name}: {check}\n")
    total = sum(len(checks) for checks in results.values())
    sys.stdout.write(f"layer acceptance E2E: {sum(ok for checks in results.values() for ok in checks.values())} of {total} checks passed\n")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
