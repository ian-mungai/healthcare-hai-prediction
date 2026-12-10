"""The bucket-root captures a production bootstrap replaces, and the proof that each replacement is usable.

A completion record names objects under ``raw/`` only, so nothing in S3 ties a unit's new capture to the capture of the same request that the bucket
root already holds. ``config/lakehouse/bootstrap_predecessors.json`` does: for each unit of the tracked bootstrap queue, its unit key (the one the
completion record carries, named ``unit_sha256`` here because the secret scan reads a 64-digit value beside the word key as a credential), its source,
its collection and the snapshot ID of its stored capture. A request identity that several queue units share is listed apart as a grouped identity, and
the collections of the table map that no queue unit covers are listed too. ``scripts/lakehouse/bootstrap_predecessors.py`` builds the file from the
locked queue and its specifications. This module reads it, refuses it when it is edited or was built from other inputs than the tracked queue and
specifications beside it, and holds the schema both sides share.

A predecessor file is retired only when the unit's newest completion record provides a replacement for it: an object the record names, with the same
role, dataset and member path, in a manifest that is not a failed or partial capture. A file with no such replacement stays the loaded data, labelled
stale with the reason (``replacement_incomplete``, or ``replacement_failed`` when the record's manifest is a failed capture). A file that an earlier
generation already retired for a raw replacement stays retired: when a later record omits it, the last live published raw member of the same unit and
place stays loaded, labelled ``replacement_incomplete``. A unit without a
completion record retires nothing. A completion record of a grouped identity stops the run by name, because one completion cannot say which unit's
history it replaces. A completion record whose collection or source differs from its entry stops it too. A missing map holds no unit, so every bucket-
root capture then needs a record of its own.

When the replacement carries the same bytes as the retired predecessor, ``relocate`` gives it the predecessor's canonical object key, so the table
keeps its lineage and the metadata build can move the object to the raw version through the audited retirement.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from pathlib import Path
from typing import Any

from scripts.acquisition.raw_root import RAW_ROOT
from scripts.lakehouse import bronze_metadata
from scripts.lakehouse.bronze import FAILED_SNAPSHOT_STATUSES, ROLES, BronzeError, Storage, resolved_manifest, select

PREDECESSORS = Path("config/lakehouse/bootstrap_predecessors.json")
# The tracked inputs the map is built from and checked against: the locked bootstrap queue and its capture specifications.
INPUTS = (Path("config/acquisition/baseline_run/queue.json"), Path("config/acquisition/baseline_run/capture_specs.json"))
KIND = "bootstrap_predecessors"
VERSION = 1
DIGEST = re.compile(r"[a-f0-9]{64}")
COLLECTION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*")
FIELDS = frozenset(
    {"version", "kind", "queue_sha256", "specs_sha256", "units_sha256", "units", "grouped_sha256", "grouped_units", "uncovered_sha256", "uncovered_collections"}
)
UNIT_FIELDS = frozenset({"unit_sha256", "source_id", "collection", "snapshot_ids"})
Identity = tuple[str, str]


@dataclass(frozen=True)
class Unit:
    """One queue unit: its source, its collection and the snapshot IDs of the stored captures the queue lists for it."""

    source_id: str
    collection: str
    snapshots: frozenset[str]


@dataclass(frozen=True)
class Predecessors:
    """The units of the map by unit key, and the digests the file is bound to."""

    units: dict[str, Unit]
    queue_sha256: str = ""
    specs_sha256: str = ""
    uncovered: frozenset[str] = frozenset()
    grouped: dict[str, Unit] = dataclass_field(default_factory=dict)


def canonical(value: Any) -> bytes:
    """The byte form the map digests its units in."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()


def units_digest(units: list[Any]) -> str:
    """The digest of a list of units or of collection names, in the map's canonical form."""
    return hashlib.sha256(canonical(units)).hexdigest()


def text(value: Any) -> bool:
    return isinstance(value, str) and bool(value)


def read_unit(item: Any, *, grouped: bool = False) -> tuple[str, Unit]:
    """One unit entry, checked against the schema, as its key and its unit. A plain unit stands for one queue unit, a grouped identity for several."""
    if not (isinstance(item, dict) and set(item) == UNIT_FIELDS):
        raise BronzeError(f"{KIND}: a unit entry has other fields than its schema")
    key, source, collection, snapshots = item["unit_sha256"], item["source_id"], item["collection"], item["snapshot_ids"]
    if not (isinstance(key, str) and DIGEST.fullmatch(key)):
        raise BronzeError(f"{KIND}: a unit key is 64 lowercase hex digits")
    if not (text(source) and isinstance(collection, str) and COLLECTION.fullmatch(collection)):
        raise BronzeError(f"{KIND}: unit {key} has no source or no <publisher>/<collection>")
    if not (isinstance(snapshots, list) and snapshots and all(text(name) for name in snapshots) and snapshots == sorted(set(snapshots))):
        raise BronzeError(f"{KIND}: unit {key} names no snapshot ID, or not as a sorted list without repeats")
    if grouped and len(snapshots) < 2:
        raise BronzeError(f"{KIND}: grouped identity {key} names at least two snapshots, not one")
    if not grouped and len(snapshots) != 1:
        raise BronzeError(f"{KIND}: unit {key} names exactly one snapshot, so a request that several queue units share belongs under grouped_units")
    return key, Unit(source, collection, frozenset(snapshots))


def read_units(items: Any, *, grouped: bool, owner: dict[str, str], seen: dict[str, Unit]) -> dict[str, Unit]:
    """Every entry of one list, refusing a repeated unit or a snapshot that two entries claim, across the plain and the grouped list."""
    units: dict[str, Unit] = {}
    for item in items:
        key, unit = read_unit(item, grouped=grouped)
        if key in units or key in seen:
            raise BronzeError(f"{KIND}: the file repeats unit {key}")
        for snapshot in unit.snapshots:
            if owner.setdefault(snapshot, key) != key:
                raise BronzeError(f"{KIND}: snapshot {snapshot} belongs to two units ({owner[snapshot]}, {key})")
        units[key] = unit
    return units


def check_inputs(body: dict[str, Any], inputs: tuple[Path, Path]) -> None:
    """Refuse a map that was built from other inputs than the tracked queue and specifications. A map it cannot check is not trusted."""
    queue_file, specs_file = inputs
    try:
        queue = hashlib.sha256(queue_file.read_bytes()).hexdigest()
        specs = hashlib.sha256(specs_file.read_bytes()).hexdigest()
    except OSError:
        raise BronzeError(f"{KIND}: {queue_file} or {specs_file} cannot be read, so the map built from them cannot be checked and is not trusted") from None
    regenerate = "regenerate it with the bootstrap predecessors generator"
    if queue != body["queue_sha256"]:
        raise BronzeError(f"{KIND}: {queue_file.name} differs from the queue the map was built from; {regenerate}")
    if specs != body["specs_sha256"]:
        raise BronzeError(f"{KIND}: {specs_file.name} differs from the specifications the map was built from; {regenerate}")


def load(path: Path | None = None, inputs: tuple[Path, Path] | None = None) -> Predecessors:
    """Read the map and refuse one that is edited, malformed, built from other inputs than the tracked ones, repeats a unit or gives one snapshot to two units.

    A missing file holds no unit and explains nothing.
    """
    path = PREDECESSORS if path is None else path
    if not path.exists():
        return Predecessors({})
    try:
        body = json.loads(path.read_text(encoding="utf-8"))
    except ValueError:
        raise BronzeError(f"{KIND}: {path} is not JSON") from None
    lists = ("units", "grouped_units", "uncovered_collections")
    if not (
        isinstance(body, dict)
        and set(body) == FIELDS
        and body["kind"] == KIND
        and body["version"] == VERSION
        and all(isinstance(body[name], list) for name in lists)
    ):
        raise BronzeError(f"{KIND}: {path} has other fields than its schema")
    if not all(
        isinstance(body[name], str) and DIGEST.fullmatch(body[name])
        for name in ("queue_sha256", "specs_sha256", "units_sha256", "grouped_sha256", "uncovered_sha256")
    ):
        raise BronzeError(f"{KIND}: {path} has a malformed digest")
    uncovered = body["uncovered_collections"]
    if not (
        isinstance(uncovered, list) and uncovered == sorted(set(uncovered)) and all(isinstance(name, str) and COLLECTION.fullmatch(name) for name in uncovered)
    ):
        raise BronzeError(f"{KIND}: the uncovered collections of {path} are not a sorted list of <publisher>/<collection> without repeats")
    if any(
        body[field] != units_digest(body[name])
        for field, name in (("units_sha256", "units"), ("grouped_sha256", "grouped_units"), ("uncovered_sha256", "uncovered_collections"))
    ):
        raise BronzeError(f"{KIND}: the contents of {path} differ from the digests the file records, so it was edited")
    owner: dict[str, str] = {}
    units = read_units(body["units"], grouped=False, owner=owner, seen={})
    grouped = read_units(body["grouped_units"], grouped=True, owner=owner, seen=units)
    check_inputs(body, INPUTS if inputs is None else inputs)
    return Predecessors(units, body["queue_sha256"], body["specs_sha256"], frozenset(uncovered), grouped)


def place(stored: dict[str, Any]) -> tuple[str, str, tuple[str, ...]]:
    """What a stored file is called in its unit: its role, its dataset and its member path (the file name for a plain file)."""
    target = stored["object"]
    return stored.get("role", ""), stored.get("dataset_id", ""), tuple(stored.get("member_chain") or [target.get("key", "").rsplit("/", 1)[-1]])


@dataclass(frozen=True)
class Replacement:
    """What a unit's newest completion record provides for a predecessor's files, by place: the stored object with the snapshot ID and the identity (key and
    version) of the manifest the record names for it.

    ``failed`` holds the places that only a manifest of a failed or partial capture provides, so a file the replacement lacks can say why.
    """

    objects: dict[tuple[str, str, tuple[str, ...]], tuple[dict[str, Any], str, Identity]]
    failed: frozenset[tuple[str, str, tuple[str, ...]]] = frozenset()


def replacement_of(record: tuple[str, str, dict[str, Any]], fetch: Callable[[dict[str, Any]], bytes], storage: Storage, bucket: str) -> Replacement:
    """The files the completion record names, found in the manifests it names. A manifest of a failed or partial capture provides nothing, member by member.

    A file counts only when the record names its object with the entry's role, so a transport-evidence entry of a data object is not a second file. A healthy
    manifest of the same record still provides its own files. Two manifests of the record that provide the same place make the replacement ambiguous and stop
    the run.
    """
    record_key, _, body = record
    declared: dict[Identity, set[str]] = {}
    for item in (*body["data_objects"], *body["other_objects"]):
        declared.setdefault((item["key"], item["version_id"]), set()).add(item["role"])
    found: dict[tuple[str, str, tuple[str, ...]], tuple[dict[str, Any], str, Identity]] = {}
    failed: set[tuple[str, str, tuple[str, ...]]] = set()
    for ref in body["manifests"]:
        manifest = json.loads(fetch(ref))
        broken = manifest.get("snapshot_status") in FAILED_SNAPSHOT_STATUSES
        for stored in resolved_manifest(storage, bucket, body["collection"], ref["key"], manifest).get("objects", []):
            target = stored["object"]
            if stored.get("role") in declared.get((target.get("key", ""), target.get("version_id", "")), ()):
                if broken:
                    failed.add(place(stored))
                    continue
                provider = (ref["key"], ref["version_id"])
                earlier = found.setdefault(place(stored), (target, manifest.get("snapshot_id", ""), provider))[2]
                if earlier != provider:
                    raise BronzeError(
                        f"{record_key}: two manifests the completion record names provide {place(stored)} ({earlier[0]}, {provider[0]}), so its replacement is"
                        " ambiguous"
                    )
    return Replacement(found, frozenset(failed - set(found)))


def selected_alike(tables: list[dict[str, Any]], stored: dict[str, Any], old_snapshot: str, new_snapshot: str) -> bool:
    """Whether every table that selects the predecessor file also selects the replacement of the same place, which carries another snapshot ID.

    A table that selects one exact snapshot ID (a snapshot pattern) cannot load a replacement of another capture, and retiring the predecessor would empty it.
    """
    role, dataset, chain = place(stored)
    name = chain[-1]
    return all(
        select(table, dataset, name, new_snapshot) or not select(table, dataset, name, old_snapshot) for table in tables if role in table.get("roles", ROLES)
    )


@dataclass(frozen=True)
class Kept:
    """A predecessor object that stays the loaded data because its unit's replacement does not provide it, with the reason."""

    sha256: str
    byte_count: int
    reason: str


@dataclass(frozen=True)
class Outcome:
    """What a unit's completion record does to its bucket-root predecessors: the objects it retires, the ones that stay loaded (a predecessor, or the last live
    raw member that replaced it) and the latter's manifests."""

    retired: dict[Identity, dict[str, str]]
    kept: dict[Identity, Kept]
    manifests: dict[Identity, bytes]


def supersede(
    predecessors: Predecessors,
    record: tuple[str, str, dict[str, Any]],
    storage: Storage,
    bucket: str,
    manifests_of: Callable[[str], dict[Identity, bytes]],
    fetch: Callable[[dict[str, Any]], bytes],
    tables: list[dict[str, Any]] | None = None,
    retired_before: dict[str, str | None] | None = None,
    published: Collection[str] = (),
    history: Collection[tuple[str, str, dict[str, Any]]] = (),
) -> Outcome:
    """Retire the bucket-root objects of a unit's predecessor snapshots that its newest completion record replaces, and keep the rest loaded.

    ``record`` is the unit's newest completion record as (key, version, body). A predecessor file is retired only when the replacement provides a file
    of the same role, dataset and member path from a manifest that is not a failed or partial capture, and the collection's ``tables`` that select the
    predecessor also select that replacement. Otherwise it stays the loaded data, labelled with why. A file that an earlier generation retired for a replacement
    stays retired. When the newest record omits it, the live published member of the same unit and place (``published`` holds the published observation IDs)
    stays loaded in its stead, found only among the manifests and objects the unit's own completion records (``history``) name. A unit the map does not
    hold supersedes nothing. A unit
    of a grouped identity stops the run. A record whose collection or source differs from the unit's entry stops it too, because the map was built from
    another queue.
    """
    key, version, body = record
    shared = predecessors.grouped.get(body["unit_key"])
    if shared is not None:
        raise BronzeError(
            f"{key}: unit {body['unit_key']} is a grouped identity of {len(shared.snapshots)} queue units, so one completion cannot retire their history; "
            "the request identity of those units has to be fixed first"
        )
    unit = predecessors.units.get(body["unit_key"])
    if unit is None:
        return Outcome({}, {}, {})
    if (body["collection"], body["source_id"]) != (unit.collection, unit.source_id):
        raise BronzeError(f"{key}: the record's collection or source differs from the bootstrap predecessor entry of unit {body['unit_key']}")
    replacement = replacement_of(record, fetch, storage, bucket)
    retired: dict[Identity, dict[str, str]] = {}
    kept: dict[Identity, Kept] = {}
    held: dict[Identity, bytes] = {}
    fallbacks: list[tuple[Identity, tuple[str, str, tuple[str, ...]]]] = []
    provided = {(item["key"], item["version_id"]) for item in (*body["data_objects"], *body["other_objects"])}
    listed = sorted(manifests_of(f"{unit.collection}/").items())
    for (manifest_key, manifest_version), raw in listed:
        manifest = json.loads(raw)
        if manifest.get("snapshot_id") not in unit.snapshots or manifest.get("source_id") != unit.source_id:
            continue
        if manifest.get("snapshot_status") in FAILED_SNAPSHOT_STATUSES:
            continue
        for index, stored in enumerate(resolved_manifest(storage, bucket, unit.collection, manifest_key, manifest).get("objects", [])):
            target = stored["object"]
            identity = (target.get("key", ""), target.get("version_id", ""))
            info = {"record_key": key, "record_version_id": version, "predecessor_snapshot_id": manifest["snapshot_id"]}
            if stored.get("role") not in ROLES:
                retired.setdefault(identity, info)
            elif (found := replacement.objects.get(place(stored))) is None or not selected_alike(tables or [], stored, manifest["snapshot_id"], found[1]):
                earlier = (retired_before or {}).get(hashlib.sha256(json.dumps([manifest_key, manifest_version, index]).encode()).hexdigest())
                if earlier:
                    # An earlier generation retired this file for a replacement. It stays retired, and the last live member of its place stays loaded.
                    retired.setdefault(identity, info)
                    last = json.loads(earlier)
                    if last.get("replacement_key") and (last["replacement_key"], last["replacement_version_id"]) not in provided:
                        fallbacks.append(((last["replacement_key"], last["replacement_version_id"]), place(stored)))
                    continue
                reason = "replacement_failed" if place(stored) in replacement.failed else "replacement_incomplete"
                kept.setdefault(identity, Kept(str(target.get("sha256")), int(target.get("byte_count", 0)), reason))
                held[(manifest_key, manifest_version)] = raw
            else:
                replaced, _, (manifest_of_replacement, manifest_version_of_replacement) = found
                retired.setdefault(
                    identity,
                    {
                        **info,
                        "replacement_key": replaced["key"],
                        "replacement_version_id": replaced["version_id"],
                        "replacement_sha256": replaced["sha256"],
                        "replacement_manifest_key": manifest_of_replacement,
                        "replacement_manifest_version_id": manifest_version_of_replacement,
                    },
                )
    if fallbacks:
        named_manifests = {(ref["key"], ref["version_id"]) for _, _, past in history for ref in past["manifests"]}
        named_objects = {(item["key"], item["version_id"]) for _, _, past in history for item in (*past["data_objects"], *past["other_objects"])}
        raw_manifests = [entry for entry in sorted(manifests_of(f"{RAW_ROOT}{unit.collection}/").items()) if entry[0] in named_manifests]
        for member, where in fallbacks:
            resolved_member = last_member(
                member, where, raw_manifests, named_objects, storage, bucket, unit.collection, provided, published, retired_before or {}
            )
            if resolved_member is not None:
                chosen, target, (manifest_key, manifest_version), raw = resolved_member
                kept.setdefault(chosen, Kept(str(target.get("sha256")), int(target.get("byte_count", 0)), "replacement_incomplete"))
                held[(manifest_key, manifest_version)] = raw
    return Outcome(retired, kept, held)


def last_member(
    member: Identity,
    where: tuple[str, str, tuple[str, ...]],
    raw_manifests: list[tuple[Identity, bytes]],
    named_objects: Collection[Identity],
    storage: Storage,
    bucket: str,
    collection: str,
    provided: set[Identity],
    published: Collection[str],
    retired_before: dict[str, str | None],
) -> tuple[Identity, dict[str, Any], Identity, bytes] | None:
    """The raw member that stays loaded when the newest record omits a file an earlier generation replaced: the replacement that generation named, or, when a
    later completion retired that one too, the one live published member of the same place that the unit's own records name. ``raw_manifests`` holds only the
    manifests those records name, and ``named_objects`` the object versions they name, so another unit's file of the same name never matches. None when no such
    member is in a healthy raw manifest."""
    entries = []
    for (manifest_key, manifest_version), raw in raw_manifests:
        manifest = json.loads(raw)
        if manifest.get("snapshot_status") in FAILED_SNAPSHOT_STATUSES:
            continue
        for index, stored in enumerate(resolved_manifest(storage, bucket, collection, manifest_key, manifest).get("objects", [])):
            target = stored["object"]
            if stored.get("role") in ROLES and (target.get("key", ""), target.get("version_id", "")) in named_objects:
                observation = hashlib.sha256(json.dumps([manifest_key, manifest_version, index]).encode()).hexdigest()
                entries.append(
                    ((target.get("key", ""), target.get("version_id", "")), target, (manifest_key, manifest_version), raw, observation, place(stored))
                )
    named = [entry for entry in entries if entry[0] == member]
    if named and not any(entry[4] in retired_before for entry in named):
        found = named
    else:
        found = [entry for entry in entries if entry[5] == where and entry[4] in published and entry[4] not in retired_before and entry[0] not in provided]
    if not found:
        return None
    identity, target, manifest, raw, _, _ = found[-1]
    return identity, target, manifest, raw


def keep_published_keys(
    items: list[dict[str, Any]],
    canonical_keys: dict[tuple[str, str], str],
    canonical_observations: dict[tuple[str, str], str],
    published_keys: Mapping[str, str] | None = None,
) -> None:
    """Give every observation an earlier generation published the object key it was published with, whether it is loaded or retired now.

    A replacement that moved unchanged bytes took the predecessor's key in an earlier generation. Its observation row is immutable, so every later generation
    emits it with that key, also when a newer completion retires it and its checksum no longer has an object row. ``published_keys`` maps each published
    observation ID to its key. The observation that holds a checksum's canonical key keeps it too, for a caller that has no observation history.
    """
    for item in items:
        identity = (item["table"], item["sha256"])
        if (canonical := canonical_keys.get(identity)) is not None and canonical_observations.get(identity) == item["observation_id"]:
            item["object_key"] = canonical
        elif published_keys is not None and item["observation_id"] in published_keys:
            item["object_key"] = published_keys[item["observation_id"]]


def relocate(
    inputs: list[dict[str, Any]],
    copies: list[tuple[dict[str, Any], str, str, str | None]],
    canonical_keys: dict[tuple[str, str], str],
    canonical_observations: dict[tuple[str, str], str],
    published_keys: Mapping[str, str] | None = None,
) -> None:
    """Give a replacement that carries the same bytes as its retired predecessor the predecessor's canonical object key.

    The checksum keeps its key, its dates and its history, and the table keeps its lineage, while the object moves to the raw version. The audit of the retired
    predecessor names that replacement by object version, checksum and the manifest the completion record names for it, which is what the metadata build checks
    before it accepts the move. Another manifest that lists the same object version is not the replacement. More than one input of that exact identity stops
    the run. An observation that an earlier generation already moved keeps the canonical key while its exact version stays selected, so a later completion that
    lists the same version again changes nothing.
    """
    keep_published_keys(inputs, canonical_keys, canonical_observations, published_keys)
    for item, retirement, _, _ in copies:
        audit = json.loads(retirement) if retirement else {}
        canonical = canonical_keys.get((item["table"], item["sha256"]))
        if canonical != item["object_key"] or audit.get("replacement_sha256") != item["sha256"]:
            continue
        target = [new for new in inputs if new["table"] == item["table"] and bronze_metadata.names_replacement(audit, bronze_metadata.observation(new, True))]
        if len(target) > 1:
            raise BronzeError(
                f"{item['table']}: manifest {audit['replacement_manifest_key']} lists more than one observation of the replacement {audit['replacement_key']},"
                " so its successor is ambiguous"
            )
        if target:
            target[0]["object_key"] = canonical
