"""The run manifest: what a pinned silver run judges itself by, written once and read by every party.

A run's declarations (the bronze table map, the silver dbt sources, the publish contracts and the pin policy) are read once, when the code is staged or the
run is submitted, and written into one manifest (``run_manifest.json``). The manifest sits in the staged code archive, so the archive digest that the launch
claim binds covers it, and in the run folder of a run that the local launcher submits, where the launcher records its digest. The job's pin writer, the
launcher's completion check and pin acceptance, the Airflow steps and the lineage replay read only the manifest, never a declaration file of a checkout, so
two readers cannot disagree: they read the same bytes.

A run, or a retained attempt, without a manifest is refused (``missing``): nothing falls back to a checkout. This module imports nothing from ``scripts``, so
it runs in the Airflow image and in the Spark image.
"""

from __future__ import annotations

import ast
import errno
import hashlib
import json
import os
import re
import stat
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

MANIFEST_NAME = "run_manifest.json"
SCHEMA = 1
MANIFEST_LIMIT = 4 * 1024**2
LAYERS = ("silver", "gold", "features")
KEYS = frozenset(
    {"schema", "git_revision", "bronze_tables", "silver_sources", "silver_sources_sha256", "publish_contracts", "pin_policy", "pin_tables", "silver_publish"}
)
SHA256 = re.compile(r"[0-9a-f]{64}")
# The settings of the silver publish contract that the local producer (``scripts/lakehouse/silver_publish.py``) and the launcher's render of a silver
# publication read: frozen here so that neither reads the contract of a checkout after the submit.
PUBLISH_KEYS = frozenset({"backup_prefix", "branch_prefix", "maintenance", "namespaces", "runs_table", "tables"})
MAINTENANCE_KEYS = frozenset({"expire_after_days", "orphan_after_days", "retain_sets"})
IDENTIFIER = re.compile(r"[a-z][a-z0-9_]{0,127}")
COLUMN = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")  # a merge key column of a publish contract (loader columns start with an underscore)
REVISION = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
SOURCE_TABLE = re.compile(r"\s*- name:\s*(\S+)\s*")
POLICY_NAME = "PINNED_ALWAYS"
LEGACY_PINNED_ALWAYS = ("file_metadata",)  # what a revision before the loader tables were pinned held: its pin code names no policy
DRAIN = "drain it: let the run finish or cancel it, then start a new run, which carries a run manifest (nothing falls back to a checkout)"


class ManifestError(RuntimeError):
    """The manifest cannot be built, read or trusted. The message says why and, for a missing manifest, how to drain the run."""


def missing(where: str) -> ManifestError:
    """The refusal for a run or an attempt that has no manifest."""
    return ManifestError(f"{where} has no run manifest, so it started before run manifests: {DRAIN}")


def declared_sources(text: str) -> set[str]:
    """The table names under every ``tables:`` key of a dbt sources file, read with the standard library (the Spark image has no YAML parser)."""
    names: set[str] = set()
    block_indent: int | None = None
    item_indent: int | None = None
    for line in text.splitlines():
        content = line.strip()
        if not content or content.startswith("#"):
            continue
        indent = len(line) - len(line.lstrip())
        if block_indent is not None and indent <= block_indent:
            block_indent = item_indent = None
        if block_indent is None:
            block_indent = indent if content == "tables:" else None
            continue
        item_indent = indent if item_indent is None else item_indent
        match = SOURCE_TABLE.fullmatch(line) if indent == item_indent else None
        if match:
            names.add(match.group(1).strip("'\""))
    return names


def pinned_always_of(source: str) -> tuple[str, ...]:
    """The loader tables that the pin code ``source`` (the text of ``scripts/lakehouse/pins.py`` at some revision) pins beside the declared sources: its
    ``PINNED_ALWAYS`` tuple, or the file metadata table alone when that revision names no policy."""
    try:
        body = ast.parse(source).body
    except SyntaxError:
        raise ManifestError("the pin code of the revision is not Python") from None
    for node in body:
        if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == POLICY_NAME for target in node.targets):
            try:
                value = ast.literal_eval(node.value)
            except ValueError:
                value = None
            if isinstance(value, tuple) and value and all(isinstance(name, str) and IDENTIFIER.fullmatch(name) for name in value):
                return value
            raise ManifestError(f"{POLICY_NAME} of the pin code is not a non-empty tuple of table names")
    return LEGACY_PINNED_ALWAYS


def derive_pin_tables(bronze: Sequence[str], declared: Sequence[str], always: Sequence[str]) -> tuple[str, ...]:
    """The pin's table list: the mapped bronze tables that a silver source declares, and the loader tables of the pin policy."""
    if not declared:
        raise ManifestError("the silver sources declare no bronze tables")
    return tuple(sorted((set(bronze) & set(declared)) | set(always)))


@dataclass(frozen=True)
class RunManifest:
    """The declarations of one run, each list sorted and without duplicates."""

    git_revision: str
    bronze_tables: tuple[str, ...]
    silver_sources: tuple[str, ...]
    silver_sources_sha256: str  # the SHA-256 of the whole silver sources file: the relation of each source (database, schema, identifier), not its name alone
    publish_contracts: Mapping[str, tuple[str, ...]]
    pin_policy: tuple[str, ...]
    pin_tables: tuple[str, ...]
    silver_publish: Mapping[str, Any]

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema": SCHEMA,
            "git_revision": self.git_revision,
            "bronze_tables": list(self.bronze_tables),
            "silver_sources": list(self.silver_sources),
            "silver_sources_sha256": self.silver_sources_sha256,
            "publish_contracts": {layer: {"tables": list(self.publish_contracts[layer])} for layer in LAYERS},
            "pin_policy": list(self.pin_policy),
            "pin_tables": list(self.pin_tables),
            "silver_publish": self.silver_publish,
        }

    def to_bytes(self) -> bytes:
        return (json.dumps(self.as_dict(), indent=2, sort_keys=True) + "\n").encode()


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def names(value: Any, where: str) -> tuple[str, ...]:
    """A sorted list of distinct plain identifiers."""
    if not isinstance(value, list) or not all(isinstance(item, str) and IDENTIFIER.fullmatch(item) for item in value) or value != sorted(set(value)):
        raise ManifestError(f"the run manifest's {where} is not a sorted list of distinct plain table names")
    return tuple(value)


def merge_key(entry: Any) -> bool:
    """Whether a table entry of the publish settings holds exactly a non-empty list of plain merge key columns."""
    keys = entry.get("merge_key") if isinstance(entry, dict) and set(entry) == {"merge_key"} else None
    return isinstance(keys, list) and bool(keys) and all(isinstance(name, str) and COLUMN.fullmatch(name) for name in keys)


def publish_settings(value: Any, tables: Sequence[str]) -> dict[str, Any]:
    """The silver publish settings ``value`` checked closed against the silver publish contract's ``tables``: exactly the keys of ``PUBLISH_KEYS``, each table
    with its merge key columns, a namespace by mode, the branch prefix, the runs table, the backup prefix and the maintenance counts. Returns a canonical
    copy (keys sorted)."""
    where = "the run manifest's silver publish settings"
    if not isinstance(value, dict) or set(value) != PUBLISH_KEYS:
        raise ManifestError(f"{where} do not hold exactly the keys {sorted(PUBLISH_KEYS)}")
    entries, namespaces, maintenance = value["tables"], value["namespaces"], value["maintenance"]
    if not isinstance(entries, dict) or sorted(entries) != list(tables) or not all(merge_key(entry) for entry in entries.values()):
        raise ManifestError(f"{where} do not name exactly the silver publish contract's tables, each with its merge key columns")
    if (
        not isinstance(namespaces, dict)
        or not namespaces
        or not all(isinstance(mode, str) and isinstance(name, str) and IDENTIFIER.fullmatch(name) for mode, name in namespaces.items())
    ):
        raise ManifestError(f"{where} do not map each mode to a namespace")
    if (
        not isinstance(maintenance, dict)
        or set(maintenance) != MAINTENANCE_KEYS
        or not all(type(count) is int and count >= 0 for count in maintenance.values())
    ):
        raise ManifestError(f"{where} do not hold the maintenance counts {sorted(MAINTENANCE_KEYS)}")
    if not all(isinstance(value[key], str) and IDENTIFIER.fullmatch(value[key].rstrip("_")) for key in ("branch_prefix", "runs_table")):
        raise ManifestError(f"{where} do not name a plain branch prefix and runs table")
    if not isinstance(value["backup_prefix"], str) or not value["backup_prefix"].startswith("lakehouse/") or not value["backup_prefix"].endswith("/"):
        raise ManifestError(f"{where} do not name a backup prefix under lakehouse/")
    return dict(json.loads(json.dumps(value, sort_keys=True)))


def build(*, revision: str, bronze_map: str, sources: str, contracts: Mapping[str, str], pins_code: str) -> RunManifest:
    """The manifest of the declaration texts of one revision. A text of an unexpected shape is a ``ManifestError``."""
    if not REVISION.fullmatch(revision):
        raise ManifestError("the revision of the run manifest is not a Git commit ID")
    try:
        bronze = sorted({entry["table"] for entry in json.loads(bronze_map)["tables"]})
        published = {}
        for layer in LAYERS:
            published[layer] = tuple(sorted(json.loads(contracts[layer])["publish"]["tables"]))
        settings = json.loads(contracts["silver"])["publish"]
    except (ValueError, KeyError, TypeError) as error:
        raise ManifestError(f"a declaration file has an unexpected shape ({type(error).__name__})") from None
    declared = sorted(declared_sources(sources))
    always = tuple(sorted(pinned_always_of(pins_code)))
    frozen = publish_settings(settings, published["silver"])
    manifest = RunManifest(
        revision, tuple(bronze), tuple(declared), digest(sources.encode("utf-8")), published, always, derive_pin_tables(bronze, declared, always), frozen
    )
    return parse(manifest.to_bytes())


def unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    found: dict[str, Any] = {}
    for key, value in pairs:
        if key in found:
            raise ManifestError(f"the run manifest repeats the key {key if IDENTIFIER.fullmatch(key) else '<not a plain name>'}")
        found[key] = value
    return found


def parse(data: bytes) -> RunManifest:
    """The manifest in ``data``, checked closed: exact keys, plain sorted names, and a pin list that is what its own bronze map, sources and policy derive."""
    if len(data) > MANIFEST_LIMIT:
        raise ManifestError("the run manifest is too large")
    try:
        document = json.loads(data, object_pairs_hook=unique)
    except ValueError as error:
        if isinstance(error, ManifestError):
            raise
        raise ManifestError("the run manifest is not JSON") from None
    if not isinstance(document, dict) or set(document) != KEYS or type(document["schema"]) is not int or document["schema"] != SCHEMA:
        raise ManifestError(f"the run manifest does not have exactly the keys {sorted(KEYS)} of schema {SCHEMA}")
    revision = document["git_revision"]
    if not isinstance(revision, str) or not REVISION.fullmatch(revision):
        raise ManifestError("the run manifest's git_revision is not a Git commit ID")
    contracts = document["publish_contracts"]
    if not isinstance(contracts, dict) or set(contracts) != set(LAYERS):
        raise ManifestError(f"the run manifest's publish_contracts do not name exactly {list(LAYERS)}")
    published = {}
    for layer in LAYERS:
        entry = contracts[layer]
        if not isinstance(entry, dict) or set(entry) != {"tables"}:
            raise ManifestError(f"the run manifest's {layer} publish contract does not hold exactly its tables")
        published[layer] = names(entry["tables"], f"{layer} publish contract")
    bronze, declared, always = (
        names(document["bronze_tables"], "bronze_tables"),
        names(document["silver_sources"], "silver_sources"),
        names(document["pin_policy"], "pin_policy"),
    )
    pinned = names(document["pin_tables"], "pin_tables")
    sources_sha256 = document["silver_sources_sha256"]
    if not isinstance(sources_sha256, str) or not SHA256.fullmatch(sources_sha256):
        raise ManifestError("the run manifest's silver_sources_sha256 is not a SHA-256")
    if pinned != derive_pin_tables(bronze, declared, always):
        raise ManifestError("the run manifest's pin_tables are not what its bronze tables, silver sources and pin policy give")
    return RunManifest(revision, bronze, declared, sources_sha256, published, always, pinned, publish_settings(document["silver_publish"], published["silver"]))


def of_archive(commit: str, held: bytes | None, where: str) -> RunManifest:
    """The manifest that a staged code archive of revision ``commit`` holds (``held``, None when the archive has none): an archive without one is refused
    with the drain instruction, and a manifest must parse and name the archive's own revision. Every reader of a staged archive (the launch preflight, the
    lineage replay) judges it here."""
    if held is None:
        raise missing(where)
    manifest = parse(held)
    if manifest.git_revision != commit:
        raise ManifestError(f"its manifest names revision {manifest.git_revision}, but the archive is revision {commit}")
    return manifest


def held_bytes(descriptor: int, what: str) -> bytes:
    """The bytes of the manifest file open at ``descriptor`` (opened without blocking): its status is checked first, so a file that is not regular (a named
    pipe, a device) or is over ``MANIFEST_LIMIT`` bytes is refused before any read."""
    status = os.fstat(descriptor)
    if not stat.S_ISREG(status.st_mode):
        raise ManifestError(f"{what} is not a regular file")
    if status.st_size > MANIFEST_LIMIT:
        raise ManifestError("the run manifest is too large")
    return os.read(descriptor, MANIFEST_LIMIT + 1)


def read_file(path: Path, expected_sha256: str | None = None) -> RunManifest:
    """The manifest in the regular file ``path`` (never a link), within ``MANIFEST_LIMIT`` bytes and, when given, hashing to ``expected_sha256``.
    The file is opened without blocking and its type and size are checked before any byte is read (``held_bytes``). Every failure of the read is a
    ``ManifestError``."""
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        raise missing(str(path)) from None
    except OSError as error:
        raise ManifestError(f"{path} cannot be opened as a regular file ({errno.errorcode.get(error.errno or 0, 'error')})") from None
    try:
        data = held_bytes(descriptor, str(path))
    except OSError as error:
        raise ManifestError(f"{path} cannot be read ({type(error).__name__})") from None
    finally:
        os.close(descriptor)
    if expected_sha256 is not None and digest(data) != expected_sha256:
        raise ManifestError(f"{path} is not the run manifest that was recorded for the run (its bytes changed)")
    return parse(data)
