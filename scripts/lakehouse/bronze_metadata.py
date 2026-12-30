"""Publish complete file observations and immutable physical references in one Iceberg snapshot."""

from __future__ import annotations

import hashlib
import importlib
import json
import os
import re
import tempfile
from collections import defaultdict
from collections.abc import Callable, Iterable
from contextlib import AbstractContextManager, nullcontext, suppress
from datetime import date
from pathlib import Path
from typing import Any

from scripts.acquisition.single_copy import reference_scope
from scripts.acquisition.transport import CaptureError

TABLE = "file_metadata"
BOOTSTRAP_OWNERSHIP = Path("config/lakehouse/bootstrap_ownership.json")
BOOTSTRAP_REFERENCE_FIELDS = ("table_name", "observation_id", "_object_key", "s3_key", "s3_version_id", "byte_count", "manifest_key", "manifest_version_id")
REFS_SQL = "SELECT snapshot_id FROM {namespace}.file_metadata.refs WHERE name = 'main'"
# ``generation`` is the digest of the metadata's content; ``load_generation``, on the rows of each table, is the ID of the bronze load attempt that last
# wrote and verified that table, the one that attempt also stamps on the table's stored copies (bronze.py), so silver reads each table's data, copies and
# metadata of one attempt. It is not content: a repair that leaves the content unchanged is a new attempt with a new ID.
FIELDS = (
    "generation_row_count",
    "generation_object_count",
    "kind",
    "generation",
    "load_generation",
    "table_name",
    "observation_id",
    "_object_key",
    "canonical_object_key",
    "sha256",
    "bucket",
    "s3_key",
    "s3_version_id",
    "source_id",
    "snapshot_id",
    "dataset_id",
    "release_id",
    "release_partition",
    "manifest_key",
    "manifest_version_id",
    "manifest_sha256",
    "member_path",
    "file_name",
    "byte_count",
    "loaded",
    "retired",
    "failed_attempt",
    "manifest_entry_json",
    "manifest_evidence_json",
    "retirement_record_json",
    "superseded_by_manifest_key",
    "superseded_by_manifest_version_id",
    "canonical_previous_observation_id",
    "canonical_superseding_manifest_key",
    "canonical_superseding_manifest_version_id",
    "publication_release",
    "publication_date",
    "download_run_id",
    "release_type",
    "release_source",
)
BIGINT_FIELDS = {"byte_count", "generation_row_count", "generation_object_count"}
SCHEMA = ", ".join(
    f"{name} {'BIGINT' if name in BIGINT_FIELDS else 'BOOLEAN' if name in {'loaded', 'retired', 'failed_attempt'} else 'STRING'}" for name in FIELDS
)
CAPTURE_ID = re.compile(r".+__[0-9]{8}T[0-9]{6}Z__[a-f0-9]{32}")


class MetadataError(ValueError):
    """A generation is incomplete, inconsistent or changes an immutable reference."""


def _bootstrap_ownership() -> dict[str, dict[str, Any]]:
    document = json.loads(BOOTSTRAP_OWNERSHIP.read_text())
    if not isinstance(document, dict) or document.get("schema_version") != 1 or not isinstance(document.get("groups"), list):
        raise MetadataError("reviewed bootstrap ownership requires schema version 1 and a groups list")
    result: dict[str, dict[str, Any]] = {}
    for group in document["groups"]:
        if not isinstance(group, dict) or set(group) != {"sha256", "owner_table", "canonical_observation_id", "observations"}:
            raise MetadataError("reviewed bootstrap ownership requires an owner, checksum, canonical observation and exact observations")
        digest, owner = group["sha256"], group["owner_table"]
        if not isinstance(digest, str) or re.fullmatch(r"[a-f0-9]{64}", digest) is None or digest in result:
            raise MetadataError("reviewed bootstrap ownership repeats or lacks a valid checksum")
        if (
            not isinstance(owner, str)
            or re.fullmatch(r"[a-z][a-z0-9_]*", owner) is None
            or not isinstance(group["canonical_observation_id"], str)
            or not isinstance(group["observations"], list)
        ):
            raise MetadataError("reviewed bootstrap ownership requires a table identifier and exact observations")
        observed: dict[str, dict[str, Any]] = {}
        config_fields = {"logical_id" if field == "_object_key" else field for field in BOOTSTRAP_REFERENCE_FIELDS}
        for reference in group["observations"]:
            if not isinstance(reference, dict) or set(reference) != config_fields:
                raise MetadataError("reviewed bootstrap observation fields are incomplete")
            row = {field: reference["logical_id" if field == "_object_key" else field] for field in BOOTSTRAP_REFERENCE_FIELDS}
            if any(not isinstance(row[field], str) or not row[field] for field in BOOTSTRAP_REFERENCE_FIELDS if field != "byte_count"):
                raise MetadataError("reviewed bootstrap observation references require nonempty strings")
            if type(row["byte_count"]) is not int or row["byte_count"] < 0 or row["s3_version_id"] == "null":
                raise MetadataError("reviewed bootstrap observations require an immutable version and byte count")
            if row["observation_id"] in observed or re.fullmatch(r"[a-f0-9]{64}", row["observation_id"]) is None:
                raise MetadataError("reviewed bootstrap ownership repeats or lacks a valid observation identity")
            observed[row["observation_id"]] = row
        canonical = observed.get(group["canonical_observation_id"])
        if canonical is None or canonical["table_name"] != owner or len({row["table_name"] for row in observed.values()}) < 2:
            raise MetadataError("reviewed bootstrap canonical observation must belong to its owner in a spanning group")
        if {row["byte_count"] for row in observed.values()} != {canonical["byte_count"]}:
            raise MetadataError("reviewed bootstrap observations disagree about byte count")
        result[digest] = {**group, "by_observation": observed, "canonical": canonical}
    return result


def _audited_successor(row: dict[str, Any], rule: dict[str, Any], *, keeps_key: bool) -> bool:
    """Whether an observation outside the reviewed list belongs to the reviewed owner's checksum as a later capture of the same bytes.

    A replacement that carries the same bytes takes the canonical key through an audited retirement (``canonical_transfer``). The object row and its
    observation must keep that key (``keeps_key``). Any other observation of the bytes, such as the identical copy a later completion lists, must be the owner
    table's and have the same length, and the caller also requires an audited retirement chain from the reviewed canonical observation to it
    (``_linked_to_anchor``) or that it is an unloaded copy of the moved holder's exact version (``_copy_of_moved_holder``). The reviewed observations themselves
    stay exactly as listed, no other table joins the group, and any other unaudited observation of the owner table needs a reviewed map update.
    """
    canonical = rule["canonical"]
    same = (row["table_name"], row["byte_count"]) == (canonical["table_name"], canonical["byte_count"])
    return same and (not keeps_key or row["_object_key"] == canonical["_object_key"])


PHYSICAL = ("table_name", "_object_key", "bucket", "s3_key", "s3_version_id", "byte_count")


def _anchor(row: dict[str, Any], rule: dict[str, Any]) -> bool:
    """Whether the observation is the reviewed canonical observation, exactly as the review listed it."""
    canonical = rule["canonical"]
    return row["observation_id"] == canonical["observation_id"] and all(
        row[field] == canonical[field] for field in ("table_name", "_object_key", "s3_key", "s3_version_id", "byte_count")
    )


def _linked_to_anchor(row: dict[str, Any], observations: dict[str, dict[str, Any]], rule: dict[str, Any], depth: int = 0) -> bool:
    """Whether audited retirements lead from the reviewed canonical observation to this one, each retired observation naming the next by exact version."""
    if _anchor(row, rule):
        return True
    if depth > len(observations):
        return False
    return any(
        earlier is not row and audited_move(earlier, row, observations) and _linked_to_anchor(earlier, observations, rule, depth + 1)
        for earlier in observations.values()
    )


def _copy_of_moved_holder(row: dict[str, Any], obj: dict[str, Any], rule: dict[str, Any]) -> bool:
    """Whether the observation is an unloaded copy of the exact physical version that an audited move gave the canonical key, such as the same object version
    a later completion lists again. Discovery admits such a copy only from a manifest that a completion record names."""
    return (
        obj["observation_id"] != rule["canonical"]["observation_id"]
        and not row["loaded"]
        and all(row[field] == obj[field] for field in ("table_name", "bucket", "s3_key", "s3_version_id", "byte_count"))
    )


def _frozen_alias(row: dict[str, Any], rule: dict[str, Any] | None) -> bool:
    """Whether the row is another table's observation of the owner's checksum that stays exactly as reviewed and is not loaded."""
    expected = None if rule is None else rule["by_observation"].get(row["observation_id"])
    return (
        expected is not None
        and rule is not None
        and row["table_name"] != rule["owner_table"]
        and not row["loaded"]
        and all(row[field] == expected[field] for field in BOOTSTRAP_REFERENCE_FIELDS)
    )


def _resolving(matches: list[dict[str, Any]], rule: dict[str, Any] | None) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The live observations that resolve a checksum to its physical object, and the frozen aliases that only keep their historical reference to it.

    While the owner table has a live observation of the checksum, every live observation resolves it. Once the owner retired its last one, because its
    capture's bytes changed, the object row goes with it. A reviewed alias that stays as it was reviewed then keeps the canonical key it was published with
    and resolves nothing. Only a generation published before the build kept to the tables of the current table map holds one: every reviewed alias table left
    the bronze scope, and a build drops the rows of those tables, so this reading serves the head that the first such load reads and validates.
    """
    live_rows = [row for row in matches if live(row)]
    if rule is None or any(row["table_name"] == rule["owner_table"] for row in live_rows):
        return live_rows, []
    frozen = [row for row in live_rows if _frozen_alias(row, rule)]
    return [row for row in live_rows if row not in frozen], frozen


def _reviewed_group(matches: list[dict[str, Any]], obj: dict[str, Any] | None, rule: dict[str, Any] | None) -> bool:
    if obj is None or rule is None:
        return False
    by_id = {row["observation_id"]: row for row in matches}
    if obj["observation_id"] == rule["canonical"]["observation_id"]:
        if not _anchor(obj, rule):
            return False
    else:
        # A later capture of the same bytes holds the canonical key. The object row is that observation's exact physical identity, and its predecessor is an
        # observation of the checksum whose audit names it and which the reviewed canonical observation leads to.
        holder, earlier = by_id.get(obj["observation_id"]), by_id.get(obj["canonical_previous_observation_id"] or "")
        if (
            holder is None
            or earlier is None
            or not live(holder)
            or any(holder[field] != obj[field] for field in PHYSICAL)
            or not _audited_successor(obj, rule, keeps_key=True)
            or not audited_move(earlier, holder, by_id)
            or not _linked_to_anchor(earlier, by_id, rule)
        ):
            return False
    for row in matches:
        expected = rule["by_observation"].get(row["observation_id"])
        if expected is None:
            if not _audited_successor(row, rule, keeps_key=False) or not (_linked_to_anchor(row, by_id, rule) or _copy_of_moved_holder(row, obj, rule)):
                return False
        elif any(row[field] != expected[field] for field in BOOTSTRAP_REFERENCE_FIELDS):
            return False
        if live(row) and row["bucket"] != obj["bucket"]:
            return False
    return True


def _apply_bootstrap_ownership(rows: list[dict[str, Any]], previous: list[dict[str, Any]], chosen: set[str], departed: set[str]) -> None:
    rules = _bootstrap_ownership()
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if row["sha256"] in rules:
            groups[row["sha256"]].append(row)
    for digest, matches in groups.items():
        rule = rules[digest]
        # A first publication needs each reviewed observation of a table in scope; a table that left the scope is not discovered.
        in_scope = {identity for identity, reference in rule["by_observation"].items() if reference["table_name"] not in departed}
        if not previous and in_scope - {row["observation_id"] for row in matches}:
            raise MetadataError(f"{digest}: reviewed bootstrap observations are missing from discovery")
        if rule["owner_table"] in chosen and any(live(row) for row in matches):
            canonical = [
                row for row in matches if row["table_name"] == rule["owner_table"] and row["loaded"] and live(row) and not row["superseded_by_manifest_key"]
            ]
            if len(canonical) != 1 or (not previous and canonical[0]["observation_id"] != rule["canonical_observation_id"]):
                raise MetadataError(f"{digest}: reviewed bootstrap owner is not the selected canonical observation")
        for row in matches:
            if row["table_name"] != rule["owner_table"]:
                row["loaded"] = False


def release_label(member_path: str, release_id: str) -> dict[str, str | None]:
    """Classify a stored release label without treating a capture ID as a publication date."""
    nested = re.findall(r"(\d{4}-\d{2}-\d{2})\.zip!", member_path)
    source = "nested_archive" if nested else "container" if "!" in member_path else "release_partition"
    label = nested[-1] if nested else release_id
    publication = None
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", label):
        with suppress(ValueError):
            publication = date.fromisoformat(label).isoformat()
    download = label if CAPTURE_ID.fullmatch(label) else None
    return {
        "publication_release": label,
        "publication_date": publication,
        "download_run_id": download,
        "release_type": "publication_date" if publication else "download_run_id" if download else "unresolved",
        "release_source": source,
    }


def observation(item: dict[str, Any], loaded: bool) -> dict[str, Any]:
    """Return file metadata for one exact manifest entry, retaining its original physical identity."""
    row = dict.fromkeys(FIELDS)
    path = "!".join(item["member_chain"])
    row.update(
        kind="observation",
        table_name=item["table"],
        observation_id=item["observation_id"],
        _object_key=item["object_key"],
        sha256=item["sha256"],
        bucket=item["bucket"],
        s3_key=item["key"],
        s3_version_id=item["version_id"],
        source_id=item["source_id"],
        snapshot_id=item["snapshot_id"],
        dataset_id=item["dataset_id"],
        release_id=item["release_id"],
        release_partition=item["release_partition"],
        manifest_key=item["manifest_key"],
        manifest_version_id=item["manifest_version_id"],
        manifest_sha256=item["manifest_sha256"],
        member_path=path,
        file_name=item["file_name"],
        byte_count=int(item["byte_count"]),
        loaded=loaded,
        retired=bool(item.get("retired")),
        failed_attempt=bool(item.get("failed_attempt")),
        **{
            field: item.get(field)
            for field in (
                "manifest_entry_json",
                "manifest_evidence_json",
                "retirement_record_json",
                "superseded_by_manifest_key",
                "superseded_by_manifest_version_id",
            )
        },
        **release_label(path, item["release_id"]),
    )
    return row


ENVELOPE_IDS = frozenset({"generation", "load_generation"})  # the identities of a generation, which its content digest leaves out


def generation_digest(rows: list[dict[str, Any]]) -> str:
    """Hash the complete sorted generation content independently of input listing order."""
    records = sorted(json.dumps({key: value for key, value in row.items() if key not in ENVELOPE_IDS}, sort_keys=True) for row in rows)
    return hashlib.sha256(json.dumps(records).encode()).hexdigest()


def live(row: dict[str, Any]) -> bool:
    """A retired or failed attempt never establishes a live physical version."""
    return not row["retired"] and not row["failed_attempt"]


def validate(rows: list[dict[str, Any]]) -> None:
    """Reconcile each checksum once, accepting observation-only history only for retired or failed attempts."""
    if not rows or not any(row["kind"] == "observation" for row in rows) or any(row["kind"] not in {"observation", "object"} for row in rows):
        raise MetadataError("metadata generation requires observation rows and only known metadata kinds")
    if {row["generation"] for row in rows} != {generation_digest(rows)}:
        raise MetadataError("metadata generation is partial or its complete-content digest differs")
    objects = [row for row in rows if row["kind"] == "object"]
    if any(row["generation_row_count"] != len(rows) or row["generation_object_count"] != len(objects) for row in rows):
        raise MetadataError("metadata generation row counts are incomplete")
    if any(_predates_manifest_identity(row) for row in rows):
        raise MetadataError(
            "a retirement audit names its replacement object but not the manifest that lists it, as audits written before that field did;"
            " such a generation is not read and needs a fresh bootstrap"
        )
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    identities = set()
    for row in rows:
        if row["kind"] == "observation":
            groups[row["sha256"]].append(row)
            identities.add(row["observation_id"])
    index = {row["sha256"]: row for row in objects}
    if len(index) != len(objects) or len(identities) != sum(map(len, groups.values())):
        raise MetadataError("metadata generation repeats an object or observation identity")
    if set(index) - set(groups):
        raise MetadataError("physical object has no manifest observation")
    ownership = _bootstrap_ownership()
    for digest, matches in groups.items():
        if not re.fullmatch(r"[a-f0-9]{64}", digest):
            raise MetadataError("observation requires a SHA-256")
        active, frozen = _resolving(matches, ownership.get(digest))
        obj = index.get(digest)
        if not active:
            kept_key = ownership[digest]["canonical"]["_object_key"] if frozen else None
            if (
                obj is not None
                or any(row["loaded"] for row in matches)
                or any(row["canonical_object_key"] != kept_key for row in frozen)
                or any(row["canonical_object_key"] is not None for row in matches if row not in frozen)
            ):
                raise MetadataError("retired or failed-only observations cannot carry a live object or canonical reference")
            continue
        if obj is None:
            raise MetadataError("live observations require both object and observation kinds and one live physical object")
        if any(not isinstance(obj[field], str) or not obj[field] for field in ("bucket", "s3_key", "s3_version_id")) or obj["s3_version_id"] == "null":
            raise MetadataError("physical object requires an exact immutable version")
        reviewed = _reviewed_group(matches, obj, ownership.get(digest))
        if digest in ownership and not reviewed:
            raise MetadataError(f"{digest}: reviewed bootstrap mapping differs from the immutable observations or owning object")
        identity = (obj["bucket"], obj["s3_key"], obj["s3_version_id"], obj["byte_count"])
        physical = {identity} if reviewed else {(row["bucket"], row["s3_key"], row["s3_version_id"], row["byte_count"]) for row in active}
        canonical = [row for row in active if row["loaded"] and not row["superseded_by_manifest_key"]]
        if (
            physical != {identity}
            or len(canonical) != 1
            or (canonical[0]["_object_key"], canonical[0]["observation_id"]) != (obj["_object_key"], obj["observation_id"])
        ):
            raise MetadataError("every live checksum must resolve to exactly one live physical version and one canonical observation")
        if not reviewed and {row["table_name"] for row in matches} != {obj["table_name"]}:
            raise MetadataError("a checksum spans tables and requires a reviewed bootstrap mapping")
        if any(row["canonical_object_key"] != obj["_object_key"] for row in matches):
            raise MetadataError("observation canonical reference differs from the immutable object index")


LOGICAL_IDENTITY = ("table_name", "_object_key", "sha256", "byte_count", "publication_date")
REPLACEMENT = {
    "replacement_key": "s3_key",
    "replacement_version_id": "s3_version_id",
    "replacement_sha256": "sha256",
    "replacement_manifest_key": "manifest_key",
    "replacement_manifest_version_id": "manifest_version_id",
}


def _predates_manifest_identity(row: dict[str, Any]) -> bool:
    """Whether an observation's retirement audit names a replacement object without every replacement field, such as the manifest that lists it."""
    if row["kind"] != "observation" or not row["retirement_record_json"]:
        return False
    try:
        audit = json.loads(row["retirement_record_json"])
    except ValueError:
        return False
    return isinstance(audit, dict) and "replacement_key" in audit and not REPLACEMENT.keys() <= audit.keys()


def names_replacement(audit: dict[str, Any], row: dict[str, Any]) -> bool:
    """Whether a retirement audit names this observation row as the replacement: its exact object version and checksum, listed by the manifest that the
    completion record names for it. Another manifest that lists the same object version is not the replacement."""
    return audit.get("reason") == "superseded_by_newer_record" and all(audit.get(field) == row[column] for field, column in REPLACEMENT.items())


def audited_move(old: dict[str, Any], new: dict[str, Any], observations: dict[str, dict[str, Any]]) -> bool:
    """Whether the retired predecessor observation of a canonical object names this observation, by exact version and manifest, as its replacement.

    The audit comes from a completion record that replaced the predecessor with a capture of the same bytes, so the physical object may move from the bucket
    root to the raw root while its checksum, key, dates and every observation stay.
    """
    prior = observations.get(old["observation_id"])
    if prior is None or not prior["retired"] or not prior["retirement_record_json"]:
        return False
    try:
        audit = json.loads(prior["retirement_record_json"])
    except ValueError:
        return False
    return names_replacement(audit, new)


def canonical_transfer(old: dict[str, Any], new: dict[str, Any], observations: dict[str, dict[str, Any]]) -> bool:
    """Permit only the reviewed transfers: a corrected manifest over one physical version, or an audited move of the same bytes to the replacing capture."""
    prior = observations.get(old["observation_id"])
    if prior is None:
        return False
    if prior["superseded_by_manifest_key"]:
        same = ("table_name", "_object_key", "sha256", "bucket", "s3_key", "s3_version_id", "byte_count", "publication_date")
        return (
            all(old[field] == new[field] for field in same)
            and (prior["superseded_by_manifest_key"], prior["superseded_by_manifest_version_id"]) == (new["manifest_key"], new["manifest_version_id"])
            and live(new)
            and not new["superseded_by_manifest_key"]
        )
    return (
        audited_move(old, new, observations)
        and all(old[field] == new[field] for field in LOGICAL_IDENTITY)
        and live(new)
        and not new["superseded_by_manifest_key"]
    )


def transferred_object(old: dict[str, Any], new: dict[str, Any]) -> dict[str, Any]:
    """The object row after a transfer: the same canonical key and dates, the physical version of the observation that now carries it, and the link back."""
    return {
        **old,
        "bucket": new["bucket"],
        "s3_key": new["s3_key"],
        "s3_version_id": new["s3_version_id"],
        "observation_id": new["observation_id"],
        "canonical_previous_observation_id": old["observation_id"],
        "canonical_superseding_manifest_key": new["manifest_key"],
        "canonical_superseding_manifest_version_id": new["manifest_version_id"],
    }


def build(
    names: Iterable[str],
    inputs: list[dict[str, Any]],
    excluded: list[dict[str, Any]],
    previous: list[dict[str, Any]],
    all_tables: Iterable[str],
    unsourced: Iterable[str] = (),
    leaving: Iterable[str] = (),
) -> list[dict[str, Any]]:
    """Retain every observation and untouched table, transferring canonical lineage only through a validated correction.

    ``unsourced`` names declared tables that the run left out because they have no source object yet. Such a table has no observation row in the
    generation, so the generation holds exactly the other declared tables. A table that is requested, undeclared, already published or holds failed or
    retired observations of stored objects cannot be left out.

    ``leaving`` names the tables that left the bronze scope (``config/lakehouse/bronze_leaving_scope.json``). They are not declared and no run loads them.
    The generation holds the tables of the current table map only, so their published rows leave it: their stored copies, the earlier metadata snapshots
    and their object indexes stay as the record of what bronze held. A declared table cannot also leave, and a table that is neither declared nor leaving
    is refused.
    """
    rows = _build_rows(names, inputs, excluded, previous, all_tables, unsourced, leaving)
    validate(rows)
    return sorted(rows, key=lambda row: (row["kind"], row["sha256"], row["observation_id"] or ""))


def _build_rows(
    names: Iterable[str],
    inputs: list[dict[str, Any]],
    excluded: list[dict[str, Any]],
    previous: list[dict[str, Any]],
    all_tables: Iterable[str],
    unsourced: Iterable[str] = (),
    leaving: Iterable[str] = (),
) -> list[dict[str, Any]]:
    if previous:
        validate(previous)
    chosen, declared, departed = set(names), set(all_tables), set(leaving)
    if departed & declared:
        raise MetadataError("a table that left the bronze scope is also a committed bronze table")
    left_out = _left_out(list(unsourced), chosen, declared, previous)
    if any("copy" in entry and entry["copy"]["table"] in left_out for entry in excluded):
        raise MetadataError("a table with failed or retired observations cannot be left out of the load: the generation keeps those observations")
    complete_tables = declared - left_out
    if not previous and chosen != complete_tables:
        raise MetadataError("first metadata publication requires the full committed bronze table map")
    rows = [observation(item, True) for item in inputs] + [observation(entry["copy"], False) for entry in excluded if "copy" in entry]
    rows = [row for row in rows if row["table_name"] in chosen]
    _apply_bootstrap_ownership(rows, previous, chosen, departed)
    current = {row["observation_id"]: row for row in rows}
    mutable = {
        "generation",
        "load_generation",
        "generation_row_count",
        "generation_object_count",
        "canonical_object_key",
        "loaded",
        "retired",
        "superseded_by_manifest_key",
        "superseded_by_manifest_version_id",
        "retirement_record_json",
    }
    for old in previous:
        if old["kind"] == "observation" and old["table_name"] in chosen:
            found = current.get(old["observation_id"])
            if found is None or any(found[field] != old[field] for field in FIELDS if field not in mutable):
                raise MetadataError("an immutable manifest observation changed or disappeared from discovery")
    old_objects = {row["sha256"]: row for row in previous if row["kind"] == "object" and row["table_name"] not in departed}
    selected = {row["sha256"]: row for row in rows if row["loaded"]}
    for digest, old in old_objects.items():
        if old["table_name"] not in chosen:
            continue
        new = selected.get(digest)
        if new is None:
            if any(live(row) for row in rows if row["sha256"] == digest):
                raise MetadataError(f"{old['table_name']}: canonical key {old['_object_key']} has no eligible replacement; reviewed mapping required")
            continue
        if new["observation_id"] != old["observation_id"]:
            if not canonical_transfer(old, new, current):
                raise MetadataError(f"{old['table_name']}: canonical key {old['_object_key']} lacks an exact superseding entry; reviewed mapping required")
            obj = transferred_object(old, new)
        else:
            frozen = ("table_name", "_object_key", "sha256", "bucket", "s3_key", "s3_version_id", "byte_count", "publication_date")
            if any(old[field] != new[field] for field in frozen):
                raise MetadataError("bootstrap object identity or canonical lineage changed")
            obj = dict(old)
        rows.append(obj)
    rows += [{**row, "kind": "object"} for digest, row in selected.items() if digest not in old_objects]
    # The published rows of a declared table this load did not select are carried; the rows of a table that left the scope leave the generation.
    carried = [dict(row) for row in previous if row["table_name"] not in chosen and row["table_name"] not in departed]
    rows += carried
    if {row["table_name"] for row in rows if row["kind"] == "observation"} != complete_tables:
        raise MetadataError("metadata generation is missing a committed bronze table or contains an undeclared table")
    objects = {row["sha256"]: row for row in rows if row["kind"] == "object"}
    for row in rows:
        if row["sha256"] in objects:
            row["canonical_object_key"] = objects[row["sha256"]]["_object_key"]
        else:
            row["canonical_object_key"] = None
        row["generation_row_count"], row["generation_object_count"] = len(rows), len(objects)
    digest = generation_digest(rows)
    for row in rows:
        row["generation"] = digest
        row["load_generation"] = None  # the load attempt that publishes the generation names it (bronze.py)
    return rows


def _left_out(unsourced: list[str], chosen: set[str], declared: set[str], previous: list[dict[str, Any]]) -> set[str]:
    """The declared tables a run leaves out for lack of a source object. Only a declared, unrequested table with no published observation qualifies."""
    left_out = set(unsourced)
    if len(left_out) != len(unsourced):
        raise MetadataError("a table is left out of the load twice")
    if left_out - declared:
        raise MetadataError("a table left out of the load is not a committed bronze table")
    if left_out & chosen:
        raise MetadataError("a table left out of the load is also requested")
    if any(row["kind"] == "observation" and row["table_name"] in left_out for row in previous):
        raise MetadataError("a table with published observations cannot be left out of the load")
    return left_out


def _checksum_reasons(matches: list[dict[str, Any]], obj: dict[str, Any] | None, ownership: dict[str, dict[str, Any]] | None = None) -> list[str]:
    ownership = _bootstrap_ownership() if ownership is None else ownership
    rule = ownership.get(matches[0]["sha256"])
    active, frozen = _resolving(matches, rule)
    if not active:
        return (
            ["inactive_observations_reference_object"]
            if obj is not None
            or any(row["loaded"] for row in matches)
            or any(row["canonical_object_key"] is not None for row in matches if row not in frozen)
            or any(rule is None or row["canonical_object_key"] != rule["canonical"]["_object_key"] for row in frozen)
            else []
        )
    reviewed = _reviewed_group(matches, obj, rule)
    reasons = ["bootstrap_mapping_mismatch"] if rule is not None and not reviewed else []
    resolved = [obj] if reviewed and obj is not None else active
    locations: dict[tuple[str, str], set[str]] = defaultdict(set)
    for row in resolved:
        locations[(row["bucket"], row["s3_key"])].add(row["s3_version_id"])
    if len(locations) > 1:
        reasons.append("multiple_physical_locations")
    if any(len(versions) > 1 for versions in locations.values()):
        reasons.append("multiple_versions_at_one_location")
    if len({row["byte_count"] for row in resolved}) > 1:
        reasons.append("inconsistent_byte_counts")
    canonical = [row for row in active if row["loaded"] and not row["superseded_by_manifest_key"]]
    if not canonical:
        reasons.append("no_canonical_observation")
    elif len(canonical) > 1:
        reasons.append("multiple_canonical_observations")
    if obj is None:
        return sorted([*reasons, "missing_object"])
    physical = {(row["bucket"], row["s3_key"], row["s3_version_id"], row["byte_count"]) for row in resolved}
    identity = (obj["bucket"], obj["s3_key"], obj["s3_version_id"], obj["byte_count"])
    if len(physical) == 1 and physical != {identity}:
        reasons.append("object_physical_mismatch")
    if any(not isinstance(obj[field], str) or not obj[field] for field in ("bucket", "s3_key", "s3_version_id")) or obj["s3_version_id"] == "null":
        reasons.append("invalid_object_version")
    if len(canonical) == 1 and (canonical[0]["_object_key"], canonical[0]["observation_id"]) != (obj["_object_key"], obj["observation_id"]):
        reasons.append("canonical_identity_mismatch")
    if not reviewed and {row["table_name"] for row in matches} != {obj["table_name"]}:
        reasons.append("checksum_spans_tables")
    if any(row["canonical_object_key"] != obj["_object_key"] for row in matches):
        reasons.append("canonical_reference_mismatch")
    return sorted(reasons)


def diagnose_rows(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Summarize a candidate generation with complete counts and at most 20 checksum examples, excluding file contents."""
    error = None
    try:
        validate(rows)
    except MetadataError as caught:
        error = str(caught)
    objects = {row["sha256"]: row for row in rows if row["kind"] == "object"}
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if row["kind"] == "observation":
            groups[row["sha256"]].append(row)
    reason_counts: dict[str, int] = defaultdict(int)
    tables: dict[str, Any] = {}
    examples: list[dict[str, Any]] = []
    failing = 0
    fields = (
        "table_name",
        "observation_id",
        "_object_key",
        "bucket",
        "s3_key",
        "s3_version_id",
        "byte_count",
        "loaded",
        "retired",
        "failed_attempt",
        "manifest_key",
        "manifest_version_id",
        "superseded_by_manifest_key",
        "superseded_by_manifest_version_id",
    )
    ownership = _bootstrap_ownership()
    for digest, matches in sorted(groups.items()):
        obj = objects.get(digest)
        reasons = _checksum_reasons(matches, obj, ownership)
        for reason in reasons:
            reason_counts[reason] += 1
        for name in sorted({row["table_name"] for row in matches}):
            counts = tables.setdefault(name, {"checksum_count": 0, "failing_checksum_count": 0, "reason_counts": {}})
            counts["checksum_count"] += 1
            counts["failing_checksum_count"] += bool(reasons)
            for reason in reasons:
                counts["reason_counts"][reason] = counts["reason_counts"].get(reason, 0) + 1
        if not reasons:
            continue
        failing += 1
        if len(examples) == 20:
            continue
        active = [row for row in matches if live(row)]
        physical = sorted({(row["bucket"], row["s3_key"], row["s3_version_id"], row["byte_count"]) for row in active}, key=json.dumps)
        observations = sorted(matches, key=lambda row: (not live(row), not row["loaded"], row["observation_id"]))
        examples.append(
            {
                "sha256": digest,
                "tables": sorted({row["table_name"] for row in matches}),
                "reasons": reasons,
                "observation_count": len(matches),
                "live_observation_count": len(active),
                "canonical_observation_count": sum(row["loaded"] and not row["superseded_by_manifest_key"] for row in active),
                "physical_reference_count": len(physical),
                "physical_references": [dict(zip(("bucket", "s3_key", "s3_version_id", "byte_count"), identity, strict=True)) for identity in physical[:20]],
                "omitted_physical_references": max(0, len(physical) - 20),
                "observations": [{field: row[field] for field in fields} for row in observations[:20]],
                "omitted_observations": max(0, len(observations) - 20),
                "object": {field: obj[field] for field in fields} if obj is not None else None,
            }
        )
    return {
        "schema_version": 1,
        "mode": "bootstrap_diagnostic",
        "passed": error is None,
        "phase": "validation" if error else "complete",
        "error": error,
        "checksum_analysis_performed": True,
        "generation": rows[0]["generation"] if rows else None,
        "row_count": len(rows),
        "observation_count": sum(len(matches) for matches in groups.values()),
        "object_count": sum(row["kind"] == "object" for row in rows),
        "checksum_count": len(groups),
        "live_checksum_count": sum(any(live(row) for row in matches) for matches in groups.values()),
        "failing_checksum_count": failing,
        "reason_counts": dict(reason_counts),
        "tables": tables,
        "example_limit": 20,
        "examples": examples,
        "omitted_checksum_examples": max(0, failing - 20),
    }


def diagnose(
    names: Iterable[str],
    inputs: list[dict[str, Any]],
    excluded: list[dict[str, Any]],
    previous: list[dict[str, Any]],
    all_tables: Iterable[str],
    unsourced: Iterable[str] = (),
    leaving: Iterable[str] = (),
) -> dict[str, Any]:
    """Build the ordinary candidate without publishing and report preparation, checksum or successor failures."""
    counts = {"inputs": len(inputs), "excluded_copies": sum("copy" in entry for entry in excluded), "previous_rows": len(previous)}
    try:
        rows = _build_rows(names, inputs, excluded, previous, all_tables, unsourced, leaving)
    except MetadataError as error:
        return {
            "schema_version": 1,
            "mode": "bootstrap_diagnostic",
            "passed": False,
            "phase": "preparation",
            "error": str(error),
            "checksum_analysis_performed": False,
            "failing_checksum_count": None,
            "reason_counts": {},
            "tables": {},
            "examples": [],
            "input_counts": counts,
        }
    report = diagnose_rows(rows)
    report["input_counts"] = counts
    if report["passed"]:
        try:
            validate_successor(previous, rows, leaving)
        except MetadataError as error:
            report.update(passed=False, phase="successor", error=str(error))
    return report


def snapshot(spark: Any, namespace: str) -> int | None:
    """Return the current metadata snapshot, rejecting an existing table with no published generation."""
    if not re.fullmatch(r"[a-z][a-z0-9_]*", namespace):
        raise MetadataError("metadata namespace must be a plain identifier")
    if not spark.catalog.tableExists(f"{namespace}.{TABLE}"):
        return None
    refs = spark.sql(REFS_SQL.format(namespace=namespace)).collect()
    if len(refs) != 1 or refs[0]["snapshot_id"] is None:
        raise MetadataError("metadata backing table has no complete published snapshot")
    return int(refs[0]["snapshot_id"])


def read(spark: Any, namespace: str, snapshot_id: int | None = None) -> list[dict[str, Any]]:
    """Read one exact metadata generation, or return an empty initial bootstrap when its table is absent."""
    head = snapshot(spark, namespace) if snapshot_id is None else snapshot_id
    if head is None:
        return []
    # A snapshot published before load generations has no such column: it names none.
    rows = [{"load_generation": None, **row.asDict()} for row in spark.read.option("versionAsOf", str(head)).table(f"{namespace}.{TABLE}").collect()]
    validate(rows)
    return rows


def validate_successor(previous: list[dict[str, Any]], rows: list[dict[str, Any]], leaving: Iterable[str] = ()) -> None:
    """Reject observation loss, resurrection and physical remapping; allow audited supersession and full retirement. The rows of a table that left the bronze
    scope (``leaving``) leave the generation, and only those: a successor that still holds one is refused too."""
    departed = set(leaving)
    if any(row["table_name"] in departed for row in rows):
        raise MetadataError("publication keeps the metadata of a table that left the bronze scope")
    previous = [row for row in previous if row["table_name"] not in departed]
    current = {(row["kind"], row["observation_id"]): row for row in rows}
    observations = {row["observation_id"]: row for row in rows if row["kind"] == "observation"}
    objects = {row["sha256"]: row for row in rows if row["kind"] == "object"}
    mutable = {"generation", "load_generation", "generation_row_count", "generation_object_count", "retired", "retirement_record_json", "canonical_object_key"}
    for old in previous:
        found = current.get((old["kind"], old["observation_id"]))
        if old["kind"] == "object" and found is None:
            successor = objects.get(old["sha256"])
            siblings = [row for row in observations.values() if row["sha256"] == old["sha256"]]
            if successor is None and not _resolving(siblings, _bootstrap_ownership().get(old["sha256"]))[0]:
                continue
            candidate = observations.get(successor["observation_id"]) if successor else None
            if candidate is not None and canonical_transfer(old, candidate, observations) and successor is not None:
                expected = transferred_object(old, candidate)
                if all(expected[field] == successor[field] for field in FIELDS if field not in mutable):
                    continue
        observation_mutable = (
            mutable | {"loaded", "superseded_by_manifest_key", "superseded_by_manifest_version_id"} if old["kind"] == "observation" else mutable
        )
        if found is None or any(found[field] != old[field] for field in FIELDS if field not in observation_mutable):
            raise MetadataError("publication loses or changes an immutable metadata identity")
        if old["retired"] and not found["retired"]:
            raise MetadataError("publication resurrects a retired physical version")
        if old["kind"] == "observation":
            prior = (old["superseded_by_manifest_key"], old["superseded_by_manifest_version_id"])
            after = (found["superseded_by_manifest_key"], found["superseded_by_manifest_version_id"])
            if prior != after and (
                any(prior) or not all(after) or not any((row["manifest_key"], row["manifest_version_id"]) == after for row in observations.values())
            ):
                raise MetadataError("publication changes supersession without an exact replacing manifest")


def table_loads(rows: list[dict[str, Any]]) -> dict[str, str | None]:
    """The load generation that the rows of each table name: None for a table whose rows name none or more than one."""
    found: dict[str, set[str | None]] = defaultdict(set)
    for row in rows:
        found[row["table_name"]].add(row["load_generation"])
    return {table: next(iter(loads)) if len(loads) == 1 else None for table, loads in found.items()}


def unnamed_tables(tables: Iterable[str], written: Iterable[str], loads: dict[str, str | None]) -> list[str]:
    """The ``tables`` of a generation that a load writing the copies of ``written`` would publish without a load generation: each it does not write whose
    published rows name none (``loads``, from ``table_loads``), as metadata published before load generations has."""
    return sorted(set(tables) - set(written) - {table for table, load in loads.items() if load is not None})


def refuse_unnamed(rows: list[dict[str, Any]]) -> None:
    """Refuse a generation with a row that names no load generation, naming its tables (never a value). The loader refuses such a load before it writes
    anything, naming each table and why; this second guard names no command."""
    if unnamed := sorted({row["table_name"] for row in rows if row["load_generation"] is None}):
        raise MetadataError(
            f"the metadata of {', '.join(unnamed)} would name no load generation, which silver refuses: "
            "the bronze loader refuses such a load before it writes anything, naming each table and why"
        )


def stamps(rows: list[dict[str, Any]]) -> set[tuple[str, str, str | None]]:
    """The identity of each row of a generation with the load generation it names."""
    return {(row["kind"], row["observation_id"], row["load_generation"]) for row in rows}


def publish(
    spark: Any,
    namespace: str,
    rows: list[dict[str, Any]],
    leaving: Iterable[str] = (),
    schema_stage: Callable[[], AbstractContextManager[None]] = nullcontext,
) -> str:
    """Publish one complete generation with conflict detection, retaining the snapshot on an identical retry: the same content digest and the same load
    generation on every row. A table made before load generations gains the column first. Every row names a load generation (silver refuses a table whose
    metadata names none), and the rows of the tables that left the scope (``leaving``) leave the generation. ``schema_stage`` times the added column."""
    validate(rows)
    refuse_unnamed(rows)
    lit = importlib.import_module("pyspark.sql.functions").lit
    head = snapshot(spark, namespace)
    previous = read(spark, namespace, head) if head is not None else []
    validate_successor(previous, rows, leaving)
    if previous and previous[0]["generation"] == rows[0]["generation"] and stamps(previous) == stamps(rows):
        if snapshot(spark, namespace) != head:
            raise MetadataError("metadata snapshot changed during idempotent publication")
        return str(rows[0]["generation"])
    frame = spark.createDataFrame([tuple(row[field] for field in FIELDS) for row in rows], SCHEMA)
    writer = frame.writeTo(f"{namespace}.{TABLE}")
    if head is None:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
        writer.using("iceberg").tableProperty("format-version", "2").create()
    else:
        if "load_generation" not in spark.table(f"{namespace}.{TABLE}").columns:
            with schema_stage():
                spark.sql(f"ALTER TABLE {namespace}.{TABLE} ADD COLUMNS (load_generation STRING)")
        writer.option("isolation-level", "serializable").option("validate-from-snapshot-id", str(head)).overwrite(lit(True))
    return str(rows[0]["generation"])


def bootstrap_bytes(rows: list[dict[str, Any]]) -> bytes:
    """Export the verified generation's immutable checksum-to-version map for acquisition review."""
    validate(rows)
    try:
        scopes = {reference_scope(row["s3_key"], row["sha256"]) for row in rows if row["kind"] == "object"}
    except CaptureError as error:
        raise MetadataError("bootstrap object is outside the data-object scope") from error
    if scopes - {"objects"}:
        raise MetadataError("bootstrap object is outside the data-object scope")
    document = {
        "schema_version": 2,
        "generation": rows[0]["generation"],
        "evidence_objects": {},
        "objects": {
            row["sha256"]: {
                "bucket": row["bucket"],
                "key": row["s3_key"],
                "version_id": row["s3_version_id"],
                "sha256": row["sha256"],
                "byte_count": row["byte_count"],
            }
            for row in rows
            if row["kind"] == "object"
        },
    }
    return (json.dumps(document, indent=2, sort_keys=True) + "\n").encode()


def write_bootstrap(rows: list[dict[str, Any]], output: Path) -> str:
    """Publish a complete generation's bootstrap index once and return its content SHA-256."""
    content = bootstrap_bytes(rows)
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        if output.read_bytes() != content:
            raise MetadataError("bootstrap output already exists with different immutable content")
    else:
        with tempfile.TemporaryDirectory(prefix="bootstrap_", dir=output.parent) as folder:
            path = Path(folder) / "index.json"
            with path.open("xb") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.link(path, output)
            except FileExistsError:
                if output.read_bytes() != content:
                    raise MetadataError("concurrent bootstrap publication differs") from None
    return hashlib.sha256(content).hexdigest()
