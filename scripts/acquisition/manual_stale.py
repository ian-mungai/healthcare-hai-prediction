"""The stale record of each manual unit, written by the bootstrap job so bronze knows the unit's bucket-root capture is still its current one.

Capture mode leaves the ``approved_manual`` units that its manual-unit handler does not serve (``capture_mode.served_by_handler``: the HUD workbooks and
the WONDER exports) to a person: it makes no request, no capture and no completion record. The handler writes its own completion or stale record for the
seeded units (the hospital archives and the AHRQ files), so this module takes none of them. With the raw read switch on, bronze loads only what a record
names, so such a unit's capture at the bucket root would stop its table. This module writes the one record bronze reads for it,
``<root>ingestion_stale/<unit_key>/<run_id>.json`` (``stale_record.py``), with the reason ``manual_unit``, the last capture its specification names and the
result of reading that capture back by exact version. A unit that already has a completion record needs none, because that record names its objects.

Capture mode calls ``for_run`` inside the run, with the run's journaled storage, after its own units and before it stores its record. Each write is
therefore in the run's recorded writes and counters and in its record, with its exact version, and ``evidence_problems`` checks them beside capture
mode's own evidence check. A record of this run that already stands, for example after a lost reply, is read back by its exact version and must be the
unit's own, or the run stops. A record just written is read back the same way. The publisher job calls ``start_problems`` before its first publisher
request, so a last capture that is gone stops a bootstrap at its start.

The unit key of a manual unit follows the capture path's rule (SHA-256 of the canonical request identity: source, handler mode, request and reviewed
selection) and takes the file names the unit stores as its selection, because the 44 HUD units share one page URL and differ only by the workbook they
store. The snapshot ID is never part of it. The task storage reads a bucket-root object only by exact version, so the last capture is checked by
reading each object back, never by a head request.
"""

from __future__ import annotations

import base64
import hashlib
import json
import shutil
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from scripts import s3_listing
from scripts.acquisition import capture_mode, completion_record, manual_units, redownload, stale_record
from scripts.acquisition.collection_layout import load_routes
from scripts.acquisition.s3_store import StorageError
from scripts.acquisition.source_registry import load_registry
from scripts.acquisition.transport import canonical_url

REASON = "manual_unit"
TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


class ManualStaleError(ValueError):
    """A unit or specification the writer cannot take. The message names the unit."""


@dataclass(frozen=True)
class Outcome:
    """What the run did for one unit: ``written``, ``exists`` (this run's record stands) or ``completed`` (a completion record names the unit's capture).

    ``key`` and ``version_id`` name the exact stale record, or the completion record that makes one unnecessary.
    """

    snapshot_id: str
    unit_key: str
    source_id: str
    collection: str
    status: str
    key: str
    version_id: str

    def as_record(self) -> dict[str, str]:
        """The outcome as the run record keeps it."""
        return {name: getattr(self, name) for name in ("snapshot_id", "unit_key", "source_id", "collection", "status", "key", "version_id")}


@dataclass(frozen=True)
class Settings:
    """The storage and the run identity of one write. ``collection_of`` gives a unit's ``<publisher>/<collection>``."""

    storage: Any
    root: str
    run_id: str
    code_sha256: str
    bundle_sha256: str
    scratch: Path
    now: Callable[[], datetime]
    collection_of: Callable[[dict[str, Any]], str]


def unit_key(unit: Mapping[str, Any], spec: Mapping[str, Any]) -> str:
    """SHA-256 of the unit's canonical request identity, with the stored file names as its reviewed selection."""
    identity = {
        "source_id": unit["source_id"],
        "mode": unit["mode"],
        "request": {"method": "GET", "url": canonical_url(unit["url"])},
        "selection": {"pages": unit["pages"], "stored_data_files": sorted(spec["stored_data_files"])},
    }
    return completion_record.unit_key(identity)


def read_back(storage: Any, item: Mapping[str, Any], folder: Path) -> bool:
    """True when the exact version reads back with the recorded length, the checksum S3 holds and the recorded SHA-256."""
    path = folder / "object"
    try:
        reply = storage.call("s3api", "get-object", ["--key", item["key"], "--version-id", item["version_id"], "--checksum-mode", "ENABLED", str(path)])
        body = path.read_bytes()
    except (StorageError, OSError):
        return False
    finally:
        path.unlink(missing_ok=True)
    checksum = base64.b64encode(bytes.fromhex(item["sha256"])).decode()
    return (
        reply.get("VersionId") == item["version_id"]
        and reply.get("ChecksumSHA256") == checksum
        and len(body) == item["byte_count"] == reply.get("ContentLength")
        and hashlib.sha256(body).hexdigest() == item["sha256"]
    )


def verified(storage: Any, found: Sequence[Mapping[str, Any]], folder: Path) -> bool:
    """True when every named object reads back as recorded. No pointer means nothing to load, so not verified."""
    folder.mkdir(parents=True, exist_ok=True)
    return bool(found) and all(read_back(storage, item, folder) for item in found)


def versions_of(storage: Any, prefix: str, matches: Callable[[str], bool]) -> list[dict[str, Any]]:
    """The versions stored under a prefix whose key matches, newest listing order last."""
    return [item for item in capture_mode.list_versions(storage, [prefix]) if item["kind"] == "version" and matches(item["key"])]


def versions_at(storage: Any, key: str) -> list[dict[str, Any]]:
    """The stored versions of one exact key."""
    return versions_of(storage, key, lambda name: name == key)


def read_stored(storage: Any, key: str, version: str, root: str, folder: Path) -> dict[str, Any]:
    """The stale record at one exact version, read back and parsed against its own key. A record that does not read as a stale record stops the run."""
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "stored.json"
    try:
        storage.call("s3api", "get-object", ["--key", key, "--version-id", version, "--checksum-mode", "ENABLED", str(path)])
        return stale_record.parse(path.read_bytes(), key=key, root=root)
    except (StorageError, OSError, stale_record.StaleRecordError) as error:
        raise ManualStaleError(f"{key} at version {version} does not read as a stale record of the unit: {type(error).__name__}") from None
    finally:
        path.unlink(missing_ok=True)


def check_identity(record: Mapping[str, Any], expected: Mapping[str, str], key: str) -> None:
    """A stale record names the unit and run its key says. Another unit's or run's body under this key is refused."""
    if any(record[name] != value for name, value in expected.items()):
        raise ManualStaleError(f"{key} does not read as a stale record of the unit and run its key names")


def completions_of(storage: Any, root: str, key: str) -> list[dict[str, Any]]:
    """The stored completion records of a unit. One of them names the unit's capture, so the unit needs no last capture."""
    return versions_of(storage, completion_record.unit_prefix(root, key), lambda name: completion_record.key_payload(name, root, key) is not None)


def write_one(unit: dict[str, Any], spec: Mapping[str, Any], settings: Settings) -> Outcome:
    """Write the unit's record for this run unless a completion record names its capture or this run's record already stands.

    A record that stands is read back by its exact version and must be the unit's own for this run. A record just written is read back the same way.
    """
    key, storage = unit_key(unit, spec), settings.storage
    collection = settings.collection_of(unit)

    def outcome(status: str, stored_key: str, version: str) -> Outcome:
        return Outcome(unit["snapshot_id"], key, unit["source_id"], collection, status, stored_key, version)

    if completions := completions_of(storage, settings.root, key):
        return outcome("completed", completions[-1]["key"], completions[-1]["version_id"])
    stored_key = stale_record.stale_key(settings.root, key, settings.run_id)
    folder = settings.scratch / "manual_stale" / key[:16]
    expected = {"unit_key": key, "run_id": settings.run_id, "snapshot_id": unit["snapshot_id"], "source_id": unit["source_id"], "collection": collection}
    try:
        if standing := versions_of(storage, stale_record.stale_prefix(settings.root, key), lambda name: name == stored_key):
            check_identity(read_stored(storage, stored_key, standing[-1]["version_id"], settings.root, folder / "stored"), expected, stored_key)
            return outcome("exists", stored_key, standing[-1]["version_id"])
        found = manual_units.pointers(spec)
        record = stale_record.build(
            **{name: value for name, value in expected.items() if name != "run_id"},
            run_id=settings.run_id,
            attempted_at_utc=settings.now().astimezone(UTC).strftime(TIME_FORMAT),
            reason=REASON,
            http_status=None,
            code_sha256=settings.code_sha256,
            bundle_sha256=settings.bundle_sha256,
            last_capture_verified=verified(storage, found, folder / "read_back"),
            last_capture=found,
        )
        (folder / "record").mkdir(parents=True, exist_ok=True)
        local = folder / "record" / "record.json"
        local.write_bytes(stale_record.encode(record))
        stored = redownload.create_once(storage, stored_key, local)
        check_identity(read_stored(storage, stored_key, stored["version_id"], settings.root, folder / "stored"), expected, stored_key)
        return outcome("written", stored_key, stored["version_id"])
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def write(units: Sequence[dict[str, Any]], specs: Mapping[str, Mapping[str, Any]], settings: Settings) -> list[Outcome]:
    """One stale record for each manual unit. A unit that is not ``approved_manual``, or that the manual-unit handler serves, stops the run before any write."""
    for unit in units:
        if unit.get("disposition") != "approved_manual" or capture_mode.served_by_handler(unit):
            raise ManualStaleError(
                f"{unit['snapshot_id']}: the manual stale writer takes approved_manual units that the manual-unit handler does not serve only"
            )
        if unit["snapshot_id"] not in specs:
            raise ManualStaleError(f"{unit['snapshot_id']}: the unit has no specification")
    return [write_one(unit, specs[unit["snapshot_id"]], settings) for unit in units]


def left_to_a_person(run: capture_mode.CaptureRun, units: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """The manual units among the queue units a run captures that the manual-unit handler does not serve."""
    return [unit for unit in capture_mode.units_of(run, units) if unit["disposition"] == "approved_manual" and not capture_mode.served_by_handler(unit)]


def start_problems(run: capture_mode.CaptureRun, scratch: Path) -> list[str]:
    """The manual units of a run whose last capture does not read back as recorded and that no completion record covers, as problems of the evidence step's
    sort. A run that starts with one would capture every other unit and then fail its evidence check. A bootstrap that stops here stores no run record: after
    the capture is repaired, a new bootstrap run follows."""
    units, specs, _ = capture_mode.load_inputs(run)
    problems = []
    try:
        for unit in left_to_a_person(run, units):
            spec = specs[unit["snapshot_id"]]
            key = unit_key(unit, spec)
            if not completions_of(run.storage, run.root, key) and not verified(run.storage, manual_units.pointers(spec), scratch):
                problems.append(f"the manual unit {unit['snapshot_id']} has no verified earlier capture")
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return capture_mode.of_sort("manual_unproven", problems)


def for_run(run: capture_mode.CaptureRun, units: Sequence[dict[str, Any]], specs: Mapping[str, Mapping[str, Any]]) -> list[dict[str, str]]:
    """The records of a capture run (or of one of its lanes) for every manual unit among the queue units it captures, under the run's root and identity, as
    the run record keeps them.

    Capture mode calls this inside the run, with the run's journaled storage, so each write is noted in the run's recorded writes and counted, and the run's
    evidence check covers it (``evidence_problems``).
    """
    routes = load_routes(load_registry())

    def collection_of(unit: dict[str, Any]) -> str:
        route = routes.get(unit["source_id"])
        if route is None:
            raise ManualStaleError(f"{unit['snapshot_id']}: the unit's source has no collection route")
        return f"{route['publisher']}/{route['collection']}"

    settings = Settings(run.storage, run.root, run.run_id, run.code_sha256, run.bundle_sha256, run.scratch, lambda: datetime.now(UTC), collection_of)
    return [outcome.as_record() for outcome in write(left_to_a_person(run, units), specs, settings)]


def current_manifests(storage: Any, prefix: str) -> list[dict[str, str]]:
    """The manifests under the prefix as bronze lists them: each key that ends in ``/manifest.json``, at the version the listing marks current.

    A version that a newer version or a delete marker replaced is not current, so bronze never reads it, and neither does this check.
    """
    found: list[dict[str, str]] = []
    options: dict[str, str] | None = {}
    seen: list[dict[str, str]] = []
    while options is not None:
        page = capture_mode.listing_page(storage.client.list_object_versions, "list-object-versions", storage, Prefix=prefix, **options)
        options = s3_listing.following(page, s3_listing.VERSIONS, capture_mode.incomplete("list-object-versions"), seen)
        found += [
            {"key": item["Key"], "version_id": item["VersionId"]}
            for item in page.get("Versions", [])
            if item.get("IsLatest") and item["Key"].endswith("/manifest.json")
        ]
    return sorted(found, key=lambda item: (item["key"], item["version_id"]))


def manifest_objects(storage: Any, prefix: str, folder: Path) -> set[tuple[str, str, str]]:
    """The key, version and SHA-256 of every object that a current storage manifest under the prefix lists, read by exact version."""
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "manifest.json"
    found: set[tuple[str, str, str]] = set()
    for item in current_manifests(storage, f"{prefix}manifests/"):
        try:
            storage.call("s3api", "get-object", ["--key", item["key"], "--version-id", item["version_id"], str(path)])
            body = json.loads(path.read_bytes())
        except (StorageError, OSError, ValueError):
            continue
        finally:
            path.unlink(missing_ok=True)
        for entry in body.get("objects", []) if isinstance(body, dict) else []:
            target = entry.get("object", {}) if isinstance(entry, dict) else {}
            found.add((str(target.get("key")), str(target.get("version_id")), str(target.get("sha256"))))
    return found


def evidence_problems(storage: Any, run_record: Mapping[str, Any], scratch: Path) -> list[str]:
    """The evidence check of the manual stale records of one run, beside the capture mode check of its writes and counters.

    Every stale record the run wrote is listed in its record with its exact version, appears once in its recorded writes and reads back as the unit's own record
    of this run, with a verified last capture that a storage manifest lists. A listed record that stands or a completion record is found in storage by its
    exact version. The record of an unverified or unlisted capture stays stored for diagnosis, but the run fails, so no bootstrap record opens the gate for a
    table bronze would refuse.
    """
    root, run_id, writes = run_record["root"], run_record["run_id"], Counter(run_record["writes"])
    outcomes = run_record["units"].get("manual_stale", [])
    listed = {item["key"] for item in outcomes if item["status"] == "written"}
    problems = []
    listed_by: dict[str, set[tuple[str, str, str]]] = {}
    # Other stale records of the run (a failed unit's, the handler's) are capture mode's own writes. Only one that reads as a manual unit's must be listed.
    for key in sorted(name for name in writes if name.startswith(f"{root}{stale_record.STALE_FOLDER}") and name not in listed):
        found = versions_at(storage, key)
        try:
            body = read_stored(storage, key, found[-1]["version_id"], root, scratch / "unlisted") if found else None
        except ManualStaleError:
            continue
        if body is not None and body["reason"] == REASON:
            problems.append(f"{key} was written by the run but its outcome is not in the run record")
    for item in outcomes:
        key, version = item["key"], item["version_id"]
        if item["status"] == "written" and writes[key] != 1:
            problems.append(f"{key} is not in the run's recorded writes exactly once")
        if version not in {found["version_id"] for found in versions_at(storage, key)}:
            problems.append(f"{key}: the outcome's version {version} is not stored")
            continue
        if item["status"] != "completed":
            expected = {name: item[name] for name in ("unit_key", "source_id", "collection", "snapshot_id")} | {"run_id": run_id}
            try:
                body = read_stored(storage, key, version, root, scratch / item["unit_key"][:16])
                check_identity(body, expected, key)
            except ManualStaleError as error:
                problems.append(str(error))
            else:
                if not body["last_capture_verified"]:
                    problems.append(f"{key}: the manual unit {item['snapshot_id']} has no verified last capture, so bronze could not load it")
                for pointer in body["last_capture"] if body["last_capture_verified"] else []:
                    prefix = f"{pointer['read_root']}{body['collection']}/"
                    if prefix not in listed_by:
                        listed_by[prefix] = manifest_objects(storage, prefix, scratch / "manifests")
                    if (pointer["key"], pointer["version_id"], pointer["sha256"]) not in listed_by[prefix]:
                        problems.append(f"{key}: no manifest lists the last capture object {pointer['key']}, so bronze could not load it")
    shutil.rmtree(scratch, ignore_errors=True)
    return problems
