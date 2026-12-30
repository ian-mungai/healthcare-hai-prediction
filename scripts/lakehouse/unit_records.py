"""Choose bronze's inputs from the ingestion records of each unit instead of listing every manifest under a root.

Used only while the raw read capability is on (``HAI_READ_RAW_ROOT=true``), for the collections that ``bronze.raw_read`` names. For each unit, the newest
completion record names the manifests and the stored objects bronze loads. A unit whose newest stale record is not older than its newest completion record loads
the last capture that stale record points to, labelled stale. That pointer must name objects of the unit's newest completion record, or the run stops. Only the
unit's newest stale record admits or resolves manifests; an older stale record admits none. A pointer to an object any completion record of the collection names
reads only the manifests those records name, by exact version; only a pointer to an object no completion record names is matched against the listed manifests,
and exactly one must list it (``admitted_manifests``). A manifest is read as bronze reads it (``bronze.resolved_manifest``). Records are read from
``raw/ingestion_units/`` and ``raw/ingestion_stale/`` alone, never from ``ingestion_test/``. A record that cannot be read, disagrees with its own key,
or names an object its manifest does not list stops the run and is named. A malformed record stops only the tables of its own collection. The record
schemas are ``scripts/acquisition/completion_record.py`` and ``scripts/acquisition/stale_record.py``, the modules their writers use.

One more thing explains a bucket-root capture, from ``scripts/lakehouse/bootstrap_supersession.py``: the completion record of its unit replaces it,
and only where the replacement provides the same file. Where it does not, the file stays the loaded data, labelled stale with the reason: the bucket-root file,
or, once an earlier generation retired that file for a raw replacement, the last live raw member of the same unit and place.
A collection that no bootstrap unit covers and that holds no record stops its table, naming the collection (``refuse_uncovered``: the owner decides
how such captures are admitted). Any other bucket-root capture that no record names stops its table.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import partial
from typing import Any

from scripts.acquisition import completion_record, stale_record
from scripts.acquisition.raw_root import RAW_ROOT
from scripts.lakehouse import bootstrap_supersession
from scripts.lakehouse.bronze import BronzeError, Storage, resolved_manifest

TEST_FOLDER = "ingestion_test/"
MISSING_CODES = frozenset({"NoSuchKey", "NoSuchVersion", "404"})
MOMENT = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})")
Identity = tuple[str, str]
ManifestLister = Callable[[str], dict[Identity, bytes]]


@dataclass
class Selection:
    """The manifests to read and the objects to take from them, for each collection, and the raw manifests the records admit (``admitted``, see
    ``admitted_manifests``)."""

    manifests: dict[str, dict[Identity, bytes]] = field(default_factory=lambda: defaultdict(dict))
    named: dict[str, dict[Identity, dict[str, Any]]] = field(default_factory=lambda: defaultdict(dict))
    superseded: dict[str, dict[Identity, dict[str, str]]] = field(default_factory=lambda: defaultdict(dict))
    aliases: dict[str, dict[Identity, set[str | None]]] = field(default_factory=lambda: defaultdict(dict))
    confirmed: dict[str, set[tuple[Identity, str | None]]] = field(default_factory=lambda: defaultdict(set))
    admitted: dict[str, set[Identity]] = field(default_factory=lambda: defaultdict(set))

    def declare(self, collection: str, identity: Identity, declaration: dict[str, Any]) -> None:
        """Add one record declaration of an object. Every declaration of one object must agree on digest and length, so no role overwrites another's."""
        found = self.named[collection].get(identity)
        if found is None:
            self.named[collection][identity] = {**declaration, "roles": {declaration["role"]}}
        elif (found["sha256"], found["byte_count"]) != (declaration["sha256"], declaration["byte_count"]):
            raise BronzeError(f"{declaration['record']}: the record names {identity[0]} with a SHA-256 or length that differs from another declaration of it")
        else:
            found["roles"].add(declaration["role"])

    def agree(self, collection: str, identity: Identity, stored: dict[str, Any], manifest_key: str) -> None:
        """Stop the run, naming the record, when a manifest entry for a named object gives another digest or length than the record declares."""
        expected = self.named[collection][identity]
        found = stored["object"]
        if (expected["sha256"], expected["byte_count"]) != (found.get("sha256"), found.get("byte_count")):
            raise BronzeError(f"{expected['record']}: the record's SHA-256, length or role for {identity[0]} differs from its manifest {manifest_key}")

    def confirm(self, collection: str, identity: Identity, stored: dict[str, Any], manifest_key: str) -> bool:
        """Whether this manifest entry is a named object with a role the record declares for it.

        Every entry for a named object must agree with the record on digest and length, or the run stops. An entry for the same object under another role is a
        legitimate alias (the storage writer lists a data object again as transport evidence): it confirms nothing, and ``unconfirmed`` names the object when no
        entry carries a declared role.
        """
        expected = self.named[collection].get(identity)
        if expected is None:
            return False
        self.agree(collection, identity, stored, manifest_key)
        role = stored.get("role")
        if None in expected["roles"] or role in expected["roles"]:
            self.confirmed[collection].add((identity, None if None in expected["roles"] else role))
            return True
        self.aliases[collection].setdefault(identity, set()).add(role)
        return False

    def admits(self, collection: str, identity: Identity) -> bool:
        """Whether discovery may read this manifest at all. The one admission decision: a raw manifest is admitted only when a record admits it; a bucket-root
        manifest predates the records and follows the bootstrap predecessor map and the named objects instead."""
        return not identity[0].startswith(RAW_ROOT) or identity in self.admitted[collection]

    def unconfirmed(self, collection: str) -> list[Identity]:
        """The named objects some declared role of which no manifest entry carries."""
        missing = []
        for identity, info in self.named[collection].items():
            wanted = {None} if None in info["roles"] else info["roles"]
            if any((identity, role) not in self.confirmed[collection] for role in wanted):
                missing.append(identity)
        return sorted(missing)


def moment(value: Any, key: str) -> datetime:
    """A record time in UTC. The capture writer stamps ``datetime.isoformat()``, so a ``Z`` or an offset and fractional seconds are read."""
    parsed = None
    if isinstance(value, str) and MOMENT.fullmatch(value) is not None:
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            parsed = None
    if parsed is None:
        raise BronzeError(f"{key}: a record time is not a valid ISO 8601 time with a Z or an offset")
    return parsed.astimezone(UTC)


def parse_completion(body: bytes, *, key: str, root: str) -> dict[str, Any]:
    """Read one completion record with the writer's own parser. The message names the record."""
    try:
        record = completion_record.parse(body, key=key, root=root)
    except completion_record.RecordError as error:
        raise BronzeError(f"{key}: {error}") from None
    moment(record["retrieved_at_utc"], key)
    return record


def parse_stale(body: bytes, *, key: str, root: str) -> dict[str, Any]:
    """Read one stale record with the writer's own parser, then apply the rules only bronze adds: the roots the pointers may name and valid times."""
    try:
        record = stale_record.parse(body, key=key, root=root)
    except stale_record.StaleRecordError as error:
        raise BronzeError(f"{key}: {error}") from None
    for pointer in record["last_capture"]:
        if not key_in_root(pointer["key"], pointer["read_root"]):
            raise BronzeError(f"{key}: the stale record names a last capture object outside its read root or in the test folder")
        moment(pointer["retrieved_at_utc"], key)
    moment(record["attempted_at_utc"], key)
    return record


def key_in_root(key: str, read_root: str) -> bool:
    """Whether the key sits in the read root it is listed under, and outside the test folder."""
    return key.startswith(RAW_ROOT) == (read_root == RAW_ROOT) and not key.removeprefix(RAW_ROOT).startswith(TEST_FOLDER)


def collection_of(body: bytes) -> str | None:
    """The collection a record claims, read without checking the rest, or None when the body names none."""
    try:
        record = json.loads(body)
    except ValueError:
        return None
    return record["collection"] if isinstance(record, dict) and isinstance(record.get("collection"), str) else None


def read_records(
    storage: Storage, bucket: str, tables: dict[str, list[str]]
) -> tuple[dict[str, list[tuple[str, str, dict]]], dict[str, list[tuple[str, str, dict]]]]:
    """Read the records of the selected tables' collections. A malformed one stops the run naming its tables and itself. A record of another collection is left
    alone, and one that names no collection cannot be told apart, so it stops the run."""
    completions: dict[str, list[tuple[str, str, dict]]] = defaultdict(list)
    stales: dict[str, list[tuple[str, str, dict]]] = defaultdict(list)
    folders = ((completion_record.UNITS_FOLDER, completions, parse_completion), (stale_record.STALE_FOLDER, stales, parse_stale))
    for folder, found, parse in folders:
        for key, version in storage.list_current(bucket, f"{RAW_ROOT}{folder}"):
            body = storage.get(bucket, key, version)
            collection = collection_of(body)
            if collection is not None and collection not in tables:
                continue
            try:
                record = parse(body, key=key, root=RAW_ROOT)
            except BronzeError as error:
                raise BronzeError(f"{', '.join(tables[collection]) if collection is not None else 'the selected tables'}: {error}") from None
            found[record["unit_key"]].append((key, version, record))
    return completions, stales


def newest(entries: list[tuple[str, str, dict]], name: str, label: str, unit: str, tables: str) -> tuple[str, str, dict]:
    """The record with the latest time. Two records with the latest time stop the run, so no pick is silent."""
    ordered = sorted(entries, key=lambda entry: moment(entry[2][name], entry[0]))
    if len(ordered) > 1 and moment(ordered[-1][2][name], ordered[-1][0]) == moment(ordered[-2][2][name], ordered[-2][0]):
        raise BronzeError(f"{tables}: unit {unit} has two {label} records with the same retrieval time ({ordered[-2][0]}, {ordered[-1][0]})")
    return ordered[-1]


def guard_key(key: str, record_key: str) -> None:
    """A record never makes bronze read the test folder."""
    if key.removeprefix(RAW_ROOT).startswith(TEST_FOLDER):
        raise BronzeError(f"{record_key}: the record names an object in the test folder, which bronze never reads")


def fetch_manifest(storage: Storage, bucket: str, collection: str, ref: dict[str, Any], record_key: str) -> bytes:
    """Read a named manifest by its exact version and check it against the record's digest and length."""
    if not str(ref["key"]).startswith(f"{RAW_ROOT}{collection}/manifests/"):
        raise BronzeError(f"{record_key}: a named manifest is not under the record's collection")
    try:
        raw = storage.get(bucket, ref["key"], ref["version_id"])
    except Exception as error:
        if isinstance(error, KeyError) or getattr(error, "response", {}).get("Error", {}).get("Code") in MISSING_CODES:
            raise BronzeError(f"{record_key}: the manifest {ref['key']} is not stored at the version the record names") from None
        raise
    if hashlib.sha256(raw).hexdigest() != ref["sha256"] or len(raw) != ref["byte_count"]:
        raise BronzeError(f"{record_key}: the manifest {ref['key']} differs from the digest or length the record names")
    return raw


def exact_holder(storage: Storage, bucket: str, collection: str, manifest_key: str, raw: bytes, pointer: dict[str, Any]) -> bool:
    """Whether the manifest, read as bronze reads it, lists the pointed object by key, exact version and SHA-256. A manifest bronze refuses holds nothing."""
    try:
        manifest = resolved_manifest(storage, bucket, collection, manifest_key, json.loads(raw))
    except BronzeError:
        return False
    return any(
        entry.get("object", {}).get("key") == pointer["key"]
        and entry["object"].get("version_id") == pointer["version_id"]
        and entry["object"].get("sha256") == pointer["sha256"]
        for entry in manifest.get("objects", [])
    )


def label(freshness: str, reason: str | None, stale_record: dict[str, str] | None, retrieved: str | None) -> dict[str, Any]:
    return {"freshness": freshness, "stale_reason": reason, "stale_record": stale_record, "last_retrieved_at_utc": retrieved}


def named_objects(record: dict[str, Any]) -> list[Identity]:
    """The exact objects a completion or stale record names for loading."""
    if record["kind"] == completion_record.KIND:
        return [(item["key"], item["version_id"]) for item in (*record["data_objects"], *record["other_objects"])]
    return [(pointer["key"], pointer["version_id"]) for pointer in record["last_capture"]]


def select(
    storage: Storage,
    bucket: str,
    tables: dict[str, list[str]],
    manifests_of: ManifestLister,
    table_defs: dict[str, list[dict[str, Any]]] | None = None,
    retired_before: dict[str, str | None] | None = None,
    published: Collection[str] = (),
    raw_alone: Collection[str] = (),
) -> Selection:
    """Pick, for the chosen tables' collections, the manifests and objects the newest record of each unit names. ``tables`` maps collection to table names.

    ``manifests_of`` lists the manifests under one collection prefix. Every object an older record of a unit names and the unit's newest record does not is
    superseded: the loader keeps it as a retired observation and never loads it. A collection of ``raw_alone`` has no root capture, so it needs no entry in
    the bootstrap map.
    """
    completions, stales = read_records(storage, bucket, tables)
    predecessors = bootstrap_supersession.load()
    selection = Selection()
    older: dict[str, dict[Identity, dict[str, str]]] = defaultdict(dict)
    recorded: set[str] = set()
    completed: dict[str, list[tuple[str, str, dict]]] = defaultdict(list)
    for entry in (entry for entries in completions.values() for entry in entries):
        completed[entry[2]["collection"]].append(entry)
    for unit in sorted(set(completions) | set(stales)):
        found = [*completions.get(unit, []), *stales.get(unit, [])]
        collection = found[0][2]["collection"]
        if any(entry[2]["collection"] != collection for entry in found):
            raise BronzeError(f"unit {unit}: its records name different collections ({found[0][0]})")
        names = ", ".join(tables[collection])
        recorded.add(collection)
        done = newest(completions[unit], "retrieved_at_utc", "completion", unit, names) if unit in completions else None
        late = newest(stales[unit], "attempted_at_utc", "stale", unit, names) if unit in stales else None
        current = done is not None and (late is None or moment(done[2]["retrieved_at_utc"], done[0]) > moment(late[2]["attempted_at_utc"], late[0]))
        if not current and done is not None and late is not None:
            refuse_older_pointer(done, late, unit, names)
        admitted, pointed = admitted_manifests(storage, bucket, completed[collection], late, (collection, unit, names), manifests_of)
        selection.admitted[collection].update(admitted)
        if current and done is not None:
            chosen = done
            take_completion(storage, bucket, selection, collection, done)
        elif late is not None:
            chosen = late
            parts = completion_record.key_payload(done[0], RAW_ROOT, unit) if done is not None else None
            take_stale(selection, collection, late, names, pointed, parts[1] if parts else None)
        for entry in found:
            if entry is not chosen:
                for identity in named_objects(entry[2]):
                    older[collection].setdefault(identity, {"record_key": entry[0], "record_version_id": entry[1]})
        if done is not None:
            outcome = bootstrap_supersession.supersede(
                predecessors,
                done,
                storage,
                bucket,
                manifests_of,
                partial(fetch_manifest, storage, bucket, collection, record_key=done[0]),
                (table_defs or {}).get(collection, []),
                retired_before or {},
                published,
                completions[unit],
            )
            for identity, info in outcome.retired.items():
                # The audit of this completion names its replacement exactly. An older record that names the same object (a stale pointer to a bucket-root
                # capture) carries no replacement, so it must not hide the audit.
                if "replacement_key" in info or identity not in older[collection]:
                    older[collection][identity] = info
            selection.manifests[collection].update(outcome.manifests)
            for identity, kept in outcome.kept.items():
                keep_predecessor(selection, collection, identity, kept, done[0])
    for collection in sorted(set(tables) & predecessors.uncovered - recorded - set(raw_alone)):
        refuse_uncovered(collection, ", ".join(tables[collection]))
    for collection, identities in older.items():
        selection.superseded[collection] = {identity: info for identity, info in identities.items() if identity not in selection.named[collection]}
    return selection


def admitted_manifests(
    storage: Storage,
    bucket: str,
    completions: list[tuple[str, str, dict]],
    selected: tuple[str, str, dict] | None,
    where: tuple[str, str, str],
    manifests_of: ManifestLister,
) -> tuple[set[Identity], dict[Identity, dict[Identity, bytes]]]:
    """The one place that maps record pointers to manifests. ``completions`` are every completion record of the collection, of any unit; ``selected`` is the
    unit's newest stale record, the one bronze loads unless a newer completion exists, or None; ``where`` is the collection, the unit and its table names.

    Returns the admitted manifests and, for each pointer of the selected stale record, the manifests that pointer resolves to. Every manifest a completion
    record names is admitted. An older stale record admits and resolves nothing, so its named objects stay superseded history. A pointer to an object some
    completion record names resolves only to the manifests those completion records name that list it, read by their exact version, so a manifest the listing
    omits still loads and another manifest that lists the same object version is never admitted. Only a pointer to an object no completion record names
    searches the listing, and exactly one listed manifest must list it, or the run stops. An unverified selected record admits nothing.
    """
    collection, unit, names = where
    admitted = {(ref["key"], ref["version_id"]) for _, _, record in completions for ref in record["manifests"]}
    naming: dict[Identity, list[tuple[str, dict]]] = defaultdict(list)
    for key, _, record in completions:
        for identity in named_objects(record):
            naming[identity].append((key, record))
    pointed: dict[Identity, dict[Identity, bytes]] = {}
    if selected is None or not selected[2]["last_capture_verified"]:
        return admitted, pointed
    key, _, record = selected
    for pointer in record["last_capture"]:
        identity = (pointer["key"], pointer["version_id"])
        if identity in naming:
            fetched = {
                (ref["key"], ref["version_id"]): fetch_manifest(storage, bucket, collection, ref, done)
                for done, body in naming[identity]
                for ref in body["manifests"]
            }
            found = {manifest: raw for manifest, raw in fetched.items() if exact_holder(storage, bucket, collection, manifest[0], raw, pointer)}
        else:
            pool = manifests_of(f"{pointer['read_root']}{collection}/")
            found = {manifest: raw for manifest, raw in pool.items() if exact_holder(storage, bucket, collection, manifest[0], raw, pointer)}
            if len(found) != 1:
                raise BronzeError(
                    f"{names}: the last capture of unit {unit} ({key}) names {identity[0]}, which no completion record names and"
                    f" {len(found)} listed manifests list; exactly one must"
                )
        pointed[identity] = found
        admitted.update(found)
    return admitted, pointed


def keep_predecessor(selection: Selection, collection: str, identity: Identity, kept: bootstrap_supersession.Kept, record_key: str) -> None:
    """Name the object that stays the loaded data because the unit's newest record does not provide its file: the bucket-root predecessor, or the last live raw
    member of the same unit and place when an earlier generation already replaced the predecessor. It is stale and says why."""
    selection.declare(
        collection,
        identity,
        {
            "sha256": kept.sha256,
            "byte_count": kept.byte_count,
            "role": None,
            "record": record_key,
            "reversion_run": None,
            "label": label("stale", kept.reason, None, None),
        },
    )


def refuse_uncovered(collection: str, names: str) -> None:
    """The one place that decides what bronze does with a collection no bootstrap queue unit covers and that holds no record. Today it stops, naming both.

    No completion or stale record can ever name such a collection's stored captures, because the bootstrap has no unit for it. Whether they are admitted, and
    how (an acquisition or manual unit for each source, or a reviewed inventory of exact versions), is the owner's decision. This function is where it lands.
    """
    raise BronzeError(
        f"{names}: collection {collection} has no bootstrap queue unit, so no completion or stale record can name its stored captures; "
        "the owner decides whether they are admitted and by what evidence"
    )


def refuse_older_pointer(done: tuple[str, str, dict], late: tuple[str, str, dict], unit: str, names: str) -> None:
    """A stale record may only point at the objects of the unit's newest completion record. Any other pointer names a capture that record superseded."""
    live = set(named_objects(done[2]))
    behind = sorted(identity[0] for identity in named_objects(late[2]) if identity not in live)
    if behind:
        raise BronzeError(
            f"{names}: stale pointer older than the newest completion: unit {unit}, record {late[0]} names {', '.join(behind)}, "
            f"which the newest completion {done[0]} does not name"
        )


def take_completion(storage: Storage, bucket: str, selection: Selection, collection: str, done: tuple[str, str, dict]) -> None:
    key, _, record = done
    for ref in record["manifests"]:
        selection.manifests[collection][(ref["key"], ref["version_id"])] = fetch_manifest(storage, bucket, collection, ref, key)
    parts = completion_record.key_payload(key, RAW_ROOT, record["unit_key"])
    for item in (*record["data_objects"], *record["other_objects"]):
        guard_key(item["key"], key)
        selection.declare(
            collection,
            (item["key"], item["version_id"]),
            {
                "sha256": item["sha256"],
                "byte_count": item["byte_count"],
                "role": item["role"],
                "record": key,
                "reversion_run": parts[1] if parts else None,
                "label": label("current", None, None, record["retrieved_at_utc"]),
            },
        )


def take_stale(
    selection: Selection,
    collection: str,
    late: tuple[str, str, dict],
    names: str,
    pointed: dict[Identity, dict[Identity, bytes]],
    reversion_run: str | None = None,
) -> None:
    """Take a stale record's last capture through the manifests ``admitted_manifests`` resolved its pointers to. A pointer to the objects of the unit's newest
    completion carries that completion's reversion run, if it is one."""
    key, version, record = late
    missing = f"{names}: the last capture of unit {record['unit_key']} is missing or unverified ({key}), so nothing can be loaded"
    if not record["last_capture_verified"] or not record["last_capture"]:
        raise BronzeError(missing)
    for pointer in record["last_capture"]:
        guard_key(pointer["key"], key)
        identity = (pointer["key"], pointer["version_id"])
        if not pointed.get(identity):
            raise BronzeError(missing)
        selection.manifests[collection].update(pointed[identity])
        if identity not in selection.named[collection]:
            selection.declare(
                collection,
                identity,
                {
                    "sha256": pointer["sha256"],
                    "byte_count": pointer["byte_count"],
                    "role": None,
                    "record": key,
                    "reversion_run": reversion_run,
                    "label": label("stale", record["reason"], {"key": key, "version_id": version}, pointer["retrieved_at_utc"]),
                },
            )
        elif (selection.named[collection][identity]["sha256"], selection.named[collection][identity]["byte_count"]) != (
            pointer["sha256"],
            pointer["byte_count"],
        ):
            raise BronzeError(f"{key}: the stale record names {identity[0]} with a SHA-256 or length that differs from another declaration of it")
