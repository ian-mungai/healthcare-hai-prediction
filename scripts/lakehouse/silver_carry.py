"""Whole-layer silver carry: a silver run is Built (the whole layer, the base path) or Carried (it builds, validates and exports nothing and commits
a run row that names the last committed set unchanged). No run builds some tables and carries others.

- ``Inputs`` is what a carry must equal, as one whole record: the code by its Git commit and its dbt tree digest (both from ``layer_run.json``), the digest
  of the validated pins map, the mode and the namespace. Every field is required and pattern-checked; an absent, null, extra or malformed field is refused.
- ``decide`` (the pin phase) returns ``Carried`` only when the run was not started with ``--full``, the namespace has a committed head row, that run's uploaded
  ``silver_carry.json`` parses and names that run, its inputs equal this run's as whole records, its ``silver_snapshot.json`` names the head row's set of
  exactly the contract's tables, and every contract table's main head is that set's snapshot (``moved`` is empty). Anything else is ``Built`` with its
  reason, in one place.
- ``shape`` (build, validate, verify, export and publish) derives the shape again: Carried only when the run folder's record is carried, names this run and
  its inputs equal the inputs computed again from the folder now. Every other state is Built.

Every silver run writes ``silver_carry.json`` once in the pin phase. ``silver_snapshot.json`` keeps exactly its five keys in both shapes.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar

from orchestration import run_manifest
from scripts.lakehouse.gold_publish_record import STORED_RUN

RECORD = "silver_carry.json"  # in the run folder: written once by the pin phase, uploaded with the run folder
HEAD_RECORD = "previous_head.json"  # in the run folder: the newest committed silver set and its moved tables when the pin ran (``silver_publish head``)
SNAPSHOT_RECORD = "silver_snapshot.json"  # the record step's file of the predecessor, under lakehouse/layer_runs/silver/<run>/
SNAPSHOT_KEYS = frozenset({"schema", "run_id", "mode", "namespace", "snapshot_set"})
HEAD_KEYS = frozenset({"schema", "mode", "namespace", "run_id", "snapshot_set", "moved"})
SCHEMA = 1
BUILT, CARRIED = "built", "carried"
BUILT_KEYS = frozenset({"schema", "run_id", "shape", "reason", "inputs"})
CARRIED_KEYS = BUILT_KEYS | {"source_run", "snapshot_set"}
TABLE = re.compile(r"[a-z][a-z0-9_]{0,127}")
SNAPSHOT_TEXT = re.compile(r"[0-9]{1,19}")
MAX_SNAPSHOT = 9223372036854775807
LINEAGE_TIMES = "lineage_times.json"  # ecs_lineage.TIMES_FILE, restated: that module needs what the Spark and Airflow images do not hold
CODE_COPY = "snapshot"  # the copy of the dbt project and packages that the pin makes in the task's run folder (layer_run.bundle); never uploaded
CODE_COPY_PARTS = frozenset({"project", "packages"})
# Every path that a carried silver run writes in its run folder or under its upload prefix, and nothing else: the pin (the code identity, the bronze pins,
# the carry record, the head record), the lineage times of a launched run, the carry step (silver_snapshot.json, the backup and commit records and the reports
# of its two hooks) and the claim of the run ID under the upload prefix. A folder is allowed only as the folder of these files, and holds only them. A
# carried folder that holds any other path, a file of a built run, a partial export or a temporary sibling of a record included, is of no single shape
# and is refused by name: by the driver before the lease and after the carry step, by the carry step before any write, and by the acceptance.
CARRIED_PATHS = frozenset(
    {
        "layer_run.json",
        "pins.json",
        RECORD,
        HEAD_RECORD,
        LINEAGE_TIMES,
        SNAPSHOT_RECORD,
        "state/pinned.json",
        *(f"publish/{name}" for name in ("backup.json", "commit.json", "mirror.json", "dictionary.json")),
    }
)


class CarryError(RuntimeError):
    """A record or input that a carry cannot use. The text names the cause and holds no value of a table."""


@dataclass(frozen=True)
class Inputs:
    """The inputs a carried run must share with its source, as one whole record."""

    git_revision: str
    source_sha256: str
    pins_sha256: str
    mode: str
    namespace: str

    FIELDS: ClassVar[tuple[str, ...]] = ("git_revision", "source_sha256", "pins_sha256", "mode", "namespace")
    PATTERNS: ClassVar[dict[str, re.Pattern[str]]] = {
        "git_revision": re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}"),
        "source_sha256": re.compile(r"[0-9a-f]{64}"),
        "pins_sha256": re.compile(r"[0-9a-f]{64}"),
        "mode": re.compile(r"real|publish_fixture"),
        "namespace": re.compile(r"[a-z][a-z0-9_]{0,63}"),
    }

    def __post_init__(self) -> None:
        for name in self.FIELDS:
            value = getattr(self, name)
            if not isinstance(value, str) or not self.PATTERNS[name].fullmatch(value):
                raise CarryError(f"the carry inputs' {name} is absent or malformed")

    @classmethod
    def parse(cls, value: Any) -> Inputs:
        """The inputs of a stored record: an object with exactly the five fields, each a string of its pattern."""
        if not isinstance(value, dict) or set(value) != set(cls.FIELDS):
            raise CarryError(f"the carry inputs do not hold exactly {list(cls.FIELDS)}")
        return cls(**{name: value[name] for name in cls.FIELDS})

    def document(self) -> dict[str, str]:
        return {
            "git_revision": self.git_revision,
            "source_sha256": self.source_sha256,
            "pins_sha256": self.pins_sha256,
            "mode": self.mode,
            "namespace": self.namespace,
        }


@dataclass(frozen=True)
class Carried:
    source_run: str
    snapshot_set: Mapping[str, int]


@dataclass(frozen=True)
class Built:
    reason: str


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def pins_digest(data: bytes) -> str:
    """The digest of the validated pins map (``pins.read_pins``): a non-empty object of bronze table to snapshot ID, in canonical form."""
    try:
        pins = json.loads(data)
    except ValueError:
        raise CarryError("pins.json is not JSON") from None
    if not isinstance(pins, dict) or not pins:
        raise CarryError("pins.json is not a non-empty object")
    if not all(
        isinstance(table, str) and TABLE.fullmatch(table) and isinstance(value, str) and SNAPSHOT_TEXT.fullmatch(value) for table, value in pins.items()
    ):
        raise CarryError("pins.json is not an object of bronze table to snapshot ID")
    return digest(json.dumps(pins, sort_keys=True, separators=(",", ":")).encode())


def inputs_of(folder: Path, namespace: str) -> Inputs:
    """This run's inputs, computed from its run folder: ``layer_run.json`` (the revision, the dbt tree digest and the mode) and ``pins.json``."""
    try:
        identity = json.loads((folder / "layer_run.json").read_text())
        pins = (folder / "pins.json").read_bytes()
    except (OSError, ValueError) as error:
        raise CarryError(f"the run folder's identity or pins cannot be read ({type(error).__name__})") from None
    if not isinstance(identity, dict) or identity.get("layer") != "silver":
        raise CarryError("layer_run.json is not the identity of a silver run")
    found = {"git_revision": identity.get("git_revision"), "source_sha256": identity.get("source_sha256"), "mode": identity.get("mode")}
    return Inputs.parse(found | {"pins_sha256": pins_digest(pins), "namespace": namespace})


def moved(snapshot_set: Mapping[str, Any], heads: Mapping[str, int | None]) -> list[str]:
    """The tables whose main head is not the set's snapshot: the one test both the decision (through the head step) and the carried commit use."""
    return sorted(name for name in set(snapshot_set) | set(heads) if heads.get(name) != snapshot_set.get(name))


def checked_set(value: Any, tables: Iterable[str]) -> dict[str, int]:
    """A snapshot set that names exactly the contract's tables, each with a positive 64-bit snapshot ID."""
    wanted = set(tables)
    if not isinstance(value, dict) or set(value) != wanted or not wanted:
        raise CarryError("the snapshot set does not name exactly the silver publish contract's tables")
    if not all(type(snapshot) is int and 0 < snapshot <= MAX_SNAPSHOT for snapshot in value.values()):
        raise CarryError("the snapshot set holds a snapshot ID that is not a positive 64-bit integer")
    return dict(sorted(value.items()))


def stray_paths(folder: Path, code_digest: Callable[[Path], str] | None = None) -> list[str]:
    """Every path in a carried run folder that a carried run does not write (``CARRIED_PATHS``), relative to the folder and sorted: an allowed name that is a
    link or not a plain file, a folder that holds no allowed path and every path under it, and the code copy unless ``code_digest`` is given and the copy is
    exactly the pin's: its two plain folders, whose tree digest is the ``source_sha256`` of ``layer_run.json``. An upload never holds the code copy, so the
    acceptance gives no digest. A folder that is named is not walked further."""
    folders = {str(Path(path).parent) for path in CARRIED_PATHS} - {"."}
    stray: list[str] = []
    pending = [""]
    while pending:
        relative = pending.pop()
        for name in sorted(os.listdir(folder / relative)):
            inner = f"{relative}/{name}" if relative else name
            mode = os.lstat(folder / inner).st_mode
            if stat.S_ISREG(mode) and inner in CARRIED_PATHS:
                continue
            if stat.S_ISDIR(mode) and inner in folders:
                pending.append(inner)
                continue
            if inner == CODE_COPY and stat.S_ISDIR(mode) and code_digest is not None and code_copy_matches(folder, code_digest):
                continue
            stray.append(inner)
    return sorted(stray)


def code_copy_matches(folder: Path, code_digest: Callable[[Path], str]) -> bool:
    """Whether the code copy holds exactly the pin's two folders, with the tree digest that ``layer_run.json`` records. Any failure is False."""
    copy = folder / CODE_COPY
    try:
        if set(os.listdir(copy)) != CODE_COPY_PARTS or not all(stat.S_ISDIR(os.lstat(copy / part).st_mode) for part in CODE_COPY_PARTS):
            return False
        identity = json.loads((folder / "layer_run.json").read_bytes())
        return isinstance(identity, dict) and code_digest(copy) == identity.get("source_sha256")
    except Exception:  # an unreadable copy or identity is not the pin's copy
        return False


def refused_paths(stray: list[str]) -> str:
    """The text that names the stray paths of a carried folder: at most ten, then their count."""
    shown = ", ".join(stray[:10]) + (f" and {len(stray) - 10} more" if len(stray) > 10 else "")
    return f"the carried run folder holds {shown}, which a carried run does not write (silver_carry.CARRIED_PATHS)"


def carry_record(run_id: str, decision: Carried | Built, inputs: Inputs) -> dict[str, Any]:
    """The ``silver_carry.json`` of a run."""
    record: dict[str, Any] = {"schema": SCHEMA, "run_id": run_id, "inputs": inputs.document()}
    if isinstance(decision, Carried):
        return record | {
            "shape": CARRIED,
            "reason": f"inputs equal run {decision.source_run}",
            "source_run": decision.source_run,
            "snapshot_set": dict(decision.snapshot_set),
        }
    return record | {"shape": BUILT, "reason": decision.reason}


def parse_record(data: bytes) -> tuple[dict[str, Any], Inputs]:
    """A stored ``silver_carry.json``: exactly the keys of its shape, each once, a run ID, a reason, whole inputs and, when carried, a source run and a set."""
    try:
        record = json.loads(data, object_pairs_hook=run_manifest.unique)
    except run_manifest.ManifestError:
        raise CarryError("silver_carry.json repeats a key") from None
    except ValueError:
        raise CarryError("silver_carry.json is not JSON") from None
    if not isinstance(record, dict) or record.get("schema") != SCHEMA or record.get("shape") not in (BUILT, CARRIED):
        raise CarryError("silver_carry.json is not a schema 1 record of a built or carried run")
    if set(record) != (CARRIED_KEYS if record["shape"] == CARRIED else BUILT_KEYS):
        raise CarryError("silver_carry.json does not hold exactly the keys of its shape")
    if not isinstance(record["run_id"], str) or not STORED_RUN.fullmatch(record["run_id"]) or not isinstance(record["reason"], str):
        raise CarryError("silver_carry.json names no run ID or reason")
    if record["shape"] == CARRIED and (not isinstance(record["source_run"], str) or not STORED_RUN.fullmatch(record["source_run"])):
        raise CarryError("silver_carry.json names no source run")
    return record, Inputs.parse(record["inputs"])


def carried_from(head: Any, record: bytes | None, snapshot: bytes | None, inputs: Inputs, tables: Iterable[str]) -> Carried:
    """The carry the predecessor allows, or ``CarryError`` naming why the run builds."""
    wanted = sorted(tables)
    if isinstance(head, str):
        raise CarryError(head)
    if head is None:
        raise CarryError("no earlier committed silver run")
    if not isinstance(head, dict) or set(head) != HEAD_KEYS or head.get("schema") != SCHEMA:
        raise CarryError("the head record does not hold exactly its keys")
    if (head["mode"], head["namespace"]) != (inputs.mode, inputs.namespace):
        raise CarryError("the head record is of another mode or namespace")
    source = head["run_id"]
    if source is None:
        raise CarryError("no earlier committed silver run")
    if not isinstance(source, str) or not STORED_RUN.fullmatch(source):
        raise CarryError("the head row names no run ID")
    snapshot_set = checked_set(head["snapshot_set"], wanted)
    if not isinstance(head["moved"], list) or not all(isinstance(name, str) for name in head["moved"]):
        raise CarryError("the head record names no list of moved tables")
    if record is None:
        raise CarryError(f"the silver_carry.json of {source} cannot be read")
    found, theirs = parse_record(record)
    if found["run_id"] != source:
        raise CarryError(f"the silver_carry.json of {source} names another run")
    if theirs != inputs:
        raise CarryError(f"the inputs of {source} differ from this run's (code, pins, mode or namespace)")
    if found["shape"] == CARRIED:  # a carried predecessor's own record must hold the set its row committed
        try:
            own = checked_set(found["snapshot_set"], wanted)
        except CarryError as error:
            raise CarryError(f"the silver_carry.json of {source}: {error}") from None
        if own != snapshot_set:
            raise CarryError(f"the silver_carry.json of {source} was carried with another set than its publish_runs row")
    if snapshot is None:
        raise CarryError(f"the silver_snapshot.json of {source} cannot be read")
    try:
        produced = json.loads(snapshot)
    except ValueError:
        raise CarryError(f"the silver_snapshot.json of {source} is not JSON") from None
    if not isinstance(produced, dict) or set(produced) != SNAPSHOT_KEYS or produced["schema"] != SCHEMA:
        raise CarryError(f"the silver_snapshot.json of {source} does not hold exactly its five keys")
    if (produced["run_id"], produced["mode"], produced["namespace"]) != (source, inputs.mode, inputs.namespace):
        raise CarryError(f"the silver_snapshot.json of {source} names another run, mode or namespace")
    if checked_set(produced["snapshot_set"], wanted) != snapshot_set:
        raise CarryError(f"the silver_snapshot.json of {source} names another set than its publish_runs row")
    if head["moved"]:
        raise CarryError(f"the main head of {len(head['moved'])} silver tables is not the committed snapshot of {source}")
    return Carried(source, snapshot_set)


def decide(*, full: bool, head: Any, record: bytes | None, snapshot: bytes | None, inputs: Inputs, tables: Iterable[str]) -> Carried | Built:
    """The shape of a silver run, in the pin phase. Every failure is Built, with its reason, here and nowhere else."""
    if full:
        return Built("the run was started with --full")
    try:
        return carried_from(head, record, snapshot, inputs, tables)
    except (CarryError, ValueError, TypeError, KeyError, AttributeError) as error:
        return Built(str(error) or type(error).__name__)


def shape(folder: Path, run_id: str, namespace: str) -> Carried | Built:
    """The shape of a silver run in a phase after the pin, derived again from the run folder now."""
    try:
        record, stored = parse_record((folder / RECORD).read_bytes())
        if record["run_id"] != run_id:
            raise CarryError("silver_carry.json names another run")
        if record["shape"] != CARRIED:
            raise CarryError(record["reason"])
        if stored != inputs_of(folder, namespace):
            raise CarryError("the inputs of the run folder differ from the ones the pin decided on")
        snapshots = record["snapshot_set"]
        if not isinstance(snapshots, dict) or not snapshots or not all(type(value) is int and 0 < value <= MAX_SNAPSHOT for value in snapshots.values()):
            raise CarryError("silver_carry.json names no snapshot set")
        return Carried(record["source_run"], dict(sorted(snapshots.items())))
    except (CarryError, OSError, ValueError, TypeError, KeyError, AttributeError) as error:
        return Built(str(error) or type(error).__name__)
