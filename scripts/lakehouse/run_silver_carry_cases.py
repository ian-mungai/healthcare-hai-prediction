"""Cases of the whole-layer silver carry: the decision of the pin phase, the shape the skipping phases derive again, and the carry step of the
publish on a stand-in catalog.

Run from the repository root: ``.venv/bin/python -m scripts.lakehouse.run_silver_carry_cases [--case NAME ...] [--stamp STAMP]``. The report is
data/e2e/silver_carry/<stamp>/cases.json and holds names, booleans and causes only.

The decision and shape cases call ``silver_carry`` with whole records, as the pin phase and the skipping phases read them. The carry and pin cases run the
real ``silver_publish`` command line (``carry``, ``head``, ``record``, ``pin``) against ``CatalogSpark``, a small stand-in for the Spark session that keeps
each table's snapshots, refs and metadata files and the ``publish_runs`` rows in memory, and the real folder backup store of a local warehouse. The run
driver's use of these steps is covered by ``run_layer_run_e2e``; the Iceberg behavior of the same SQL runs in the Spark image.
"""

from __future__ import annotations

import argparse
import ast
import contextlib
import functools
import io
import json
import re
import sys
import tempfile
import traceback
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest import mock

from orchestration import ecs_lineage
from scripts.infrastructure import openmetadata_dictionary_edges as dictionary_edges
from scripts.lakehouse import glue_mirror, gold_publish, layer_dictionary, silver_publish
from scripts.lakehouse.run_glue_mirror_e2e import FakeGlue

REPORT_ROOT = Path("data/e2e/silver_carry")
MODE = "publish_fixture"
NAMESPACE = "silver_e2e"
REVISION = "0123456789abcdef0123456789abcdef01234567"
TREE = "1" * 64
RUN_A, RUN_B, RUN_C = "silver_0a1b2c3d", "silver_0a1b2c3e", "silver_0a1b2c3f"
PINS = {"bronze_alpha": "11", "bronze_beta": "12"}
SEALED, EXPORT = "e" * 64, "f" * 64
# Paths that a carried silver run never writes, each with one file to plant for it, keyed by the name the refusal must report. They are
# the artifacts of a built run (build, validate, verify, export and publish, a dry one and a partial export included), a temporary sibling of a built record,
# an unknown file at the folder root and in an allowed folder, and a changed code copy. The driver (before the lease and after the carry step), the carry step
# and the acceptance cases plant each one in a carried folder.
STRAY_PLANTS = {
    "build_receipt.json": "build_receipt.json",
    "staging.duckdb": "staging.duckdb",
    "staging.duckdb.wal": "staging.duckdb.wal",
    "validate_memory.json": "validate_memory.json",
    "target": "target/run_results.json",
    "logs": "logs/dbt.log",
    "layer_sealed": "layer_sealed/silver/planted.duckdb",
    "quality_silver": "quality_silver/result.json",
    "publish/candidates.json": "publish/candidates.json",
    "publish/reconcile.json": "publish/reconcile.json",
    "publish/export": "publish/export/manifest.json",
    "publish/consumer_result.json": "publish/consumer_result.json",
    "publish/catalog_state.json": "publish/catalog_state.json",
    "publish/dry_run_plan.json": "publish/dry_run_plan.json",
    "publish/export.partial": "publish/export.partial/t.parquet",
    "publish/candidates.json.abc12345.tmp": "publish/candidates.json.abc12345.tmp",
    "unknown.bin": "unknown.bin",
    "publish/unknown.json": "publish/unknown.json",
    "snapshot": "snapshot/extra.txt",
}
# The paths a carried run writes only in a real, launched run (lineage times, the claim's record under the run prefix, the two hooks' reports): a carried
# folder that holds them still carries.
CARRIED_REAL_ONLY = ("lineage_times.json", "state/pinned.json", "publish/mirror.json", "publish/dictionary.json")


def plant_file(folder: Path, relative: str) -> list[Path]:
    """Plant one file in a run folder; returns what it made, the file last, for ``unplant``."""
    path, made = folder / relative, []
    for parent in reversed(path.relative_to(folder).parents):
        if parent != Path(".") and not (folder / parent).exists():
            made.append(folder / parent)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("planted\n")
    return [*made, path]


def plant_stray(folder: Path, entry: str) -> list[Path]:
    """Plant the file of one stray path in a run folder."""
    return plant_file(folder, STRAY_PLANTS[entry])


def unplant(made: Sequence[Path]) -> None:
    """Remove what a plant made, the file first: a folder that was there before (the code copy) is kept, and so is a folder a step has since written in."""
    for path in reversed(made):
        if not path.is_dir():
            path.unlink()
        elif not any(path.iterdir()):
            path.rmdir()


def require(condition: bool, evidence: object = "") -> None:
    if not condition:
        raise AssertionError(str(evidence)[:2000])


def carry_module() -> Any:
    """The module under test, imported when a case runs: a tree without it fails each case by name."""
    from scripts.lakehouse import silver_carry

    return silver_carry


def tables() -> list[str]:
    return sorted(silver_publish.publish_plan(MODE).tables)


def pins_bytes(pins: Mapping[str, str] = PINS) -> bytes:
    return (json.dumps(dict(pins), indent=2, sort_keys=True) + "\n").encode()


def run_folder(root: Path, run: str, *, revision: str = REVISION, tree: str = TREE, pins: Mapping[str, str] = PINS, mode: str = MODE) -> Path:
    """The run folder of a silver run after its pin: ``layer_run.json`` (the code identity) and ``pins.json``."""
    folder = root / "runs" / run
    folder.mkdir(parents=True, exist_ok=True)
    identity = {"run_id": run, "layer": "silver", "mode": mode, "code_run": "20261029T230000Z-c0dec0de", "code_sha256": "c" * 64}
    identity |= {"git_revision": revision, "source_sha256": tree}
    (folder / "layer_run.json").write_text(json.dumps(identity, indent=2, sort_keys=True) + "\n")
    (folder / "pins.json").write_bytes(pins_bytes(pins))
    return folder


# The stand-in catalog -------------------------------------------------------------------------------------------------------------------------------------


@dataclass
class Table:
    snapshots: dict[int, tuple[int | None, str]] = field(default_factory=dict)
    refs: dict[str, int] = field(default_factory=dict)
    metadata: list[str] = field(default_factory=list)


class Field:
    def __init__(self, name: str) -> None:
        self.name = name


class Frame:
    def __init__(self, spark: CatalogSpark, rows: list[tuple[Any, ...]] | None = None) -> None:
        self.spark, self.rows = spark, rows or []
        self.schema = type("Schema", (), {"fields": [Field(name) for name, _ in gold_publish.RUNS_COLUMNS]})()

    def createOrReplaceTempView(self, name: str) -> None:
        self.spark.views[name] = self.rows


class Rows:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.rows = rows

    def collect(self) -> list[tuple[Any, ...]]:
        return self.rows


class CatalogSpark:
    """Tables with snapshots, refs and metadata files, and the ``publish_runs`` rows, answering exactly the statements the silver publish steps send."""

    def __init__(self) -> None:
        self.tables: dict[str, Table] = {}
        self.runs: list[dict[str, Any]] | None = None
        self.views: dict[str, list[tuple[Any, ...]]] = {}
        self.next_snapshot = 5000
        self.clock = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
        self.catalog = self
        self.statements: list[str] = []
        self.dictionaries: dict[str, Table] = {}  # the data dictionary tables the publish hooks rebuild, apart from the contract tables

    def stop(self) -> None:
        return None

    def tableExists(self, fq: str) -> bool:
        name = fq.rsplit(".", 1)[-1]
        return self.runs is not None if name == "publish_runs" else name in self.tables

    def table(self, fq: str) -> Frame:
        return Frame(self)

    def createDataFrame(self, rows: list[tuple[Any, ...]], schema: str) -> Frame:
        return Frame(self, list(rows))

    def snapshot(self, name: str) -> int:
        """A new snapshot on main of a table: what any writer of the table leaves."""
        table = self.tables.setdefault(name, Table())
        self.next_snapshot += 1
        table.snapshots[self.next_snapshot] = (table.refs.get("main"), "overwrite")
        table.refs["main"] = self.next_snapshot
        table.metadata.append(f"s3://bucket/{name}/metadata/{len(table.metadata) + 1:05d}.metadata.json")
        return self.next_snapshot

    def replace_dictionary(self, spark: Any, fq: str, rows: Sequence[tuple[Any, ...]], schema: str, **keywords: Any) -> int:
        """``layer_dictionary.replace_table``: one new snapshot of the dictionary table, replaced whole."""
        name = fq.rsplit(".", 1)[-1]
        table = self.dictionaries.setdefault(name, Table())
        self.next_snapshot += 1
        table.snapshots[self.next_snapshot] = (table.refs.get("main"), "overwrite")
        table.refs["main"] = self.next_snapshot
        table.metadata.append(f"s3://bucket/silver_dictionary/{name}/metadata/{len(table.metadata) + 1:05d}.metadata.json")
        return len(rows)

    def metadata_of(self, name: str, snapshot: int, dictionary: bool) -> str | None:
        """The metadata file that ``snapshot`` of a contract or dictionary table was committed in, or None."""
        table = (self.dictionaries if dictionary else self.tables).get(name)
        if table is None or int(snapshot) not in table.snapshots:
            return None
        return table.metadata[list(table.snapshots).index(int(snapshot))]

    def silver_snapshots(self) -> dict[str, int]:
        """The number of snapshots of every contract table: a carried commit adds none."""
        return {name: len(table.snapshots) for name, table in self.tables.items() if name != "publish_runs"}

    def add_row(self, row: Mapping[str, Any]) -> None:
        if self.runs is None:
            self.runs = []
        self.runs.append(dict(row))
        self.snapshot("publish_runs")

    def row_tuple(self, row: Mapping[str, Any]) -> tuple[Any, ...]:
        return tuple(row[name] for name, _ in gold_publish.RUNS_COLUMNS)

    def ordered(self) -> list[dict[str, Any]]:
        return sorted(self.runs or [], key=lambda row: (row["committed_at"], row["run_id"]))

    def sql(self, text: str) -> Rows:
        self.statements.append(text)
        if text.startswith(("DESCRIBE NAMESPACE", "CREATE NAMESPACE")) or re.fullmatch(r"REFRESH TABLE [\w.]+\.publish_runs", text):
            return Rows([])
        if text.startswith("CREATE TABLE IF NOT EXISTS"):
            require(text.split()[5].endswith(".publish_runs"), text)
            self.runs = [] if self.runs is None else self.runs
            return Rows([])
        found = re.fullmatch(r"SELECT name, type, snapshot_id FROM (?P<fq>[\w.]+)\.refs", text)
        if found:
            table = self.tables[found["fq"].rsplit(".", 1)[-1]]
            return Rows([(name, "BRANCH", snapshot) for name, snapshot in table.refs.items()])
        found = re.fullmatch(r"SELECT snapshot_id FROM (?P<fq>[\w.]+)\.snapshots WHERE snapshot_id = (?P<id>\d+)", text)
        if found:
            table = self.tables[found["fq"].rsplit(".", 1)[-1]]
            return Rows([(int(found["id"]),)] if int(found["id"]) in table.snapshots else [])
        found = re.fullmatch(r"SELECT snapshot_id, parent_id, operation, committed_at FROM (?P<fq>[\w.]+)\.snapshots", text)
        if found:
            table = self.tables[found["fq"].rsplit(".", 1)[-1]]
            return Rows([(snapshot, parent, operation, self.clock) for snapshot, (parent, operation) in table.snapshots.items()])
        found = re.fullmatch(r"SELECT file FROM (?P<fq>[\w.]+)\.metadata_log_entries ORDER BY timestamp DESC LIMIT 1", text)
        if found:
            table = self.tables[found["fq"].rsplit(".", 1)[-1]]
            return Rows([(table.metadata[-1],)] if table.metadata else [])
        found = re.fullmatch(r"SELECT .+ FROM (?P<fq>[\w.]+) WHERE run_id = '(?P<run>[\w-]+)'", text, re.S)
        if found:
            return Rows([self.row_tuple(row) for row in self.ordered() if row["run_id"] == found["run"]])
        if re.fullmatch(r"SELECT .+ FROM [\w.]+ ORDER BY committed_at DESC, run_id DESC LIMIT 1", text, re.S):
            return Rows([self.row_tuple(row) for row in self.ordered()[-1:]])
        if re.fullmatch(r"SELECT .+ FROM [\w.]+ ORDER BY committed_at ASC, run_id ASC", text, re.S):
            return Rows([self.row_tuple(row) for row in self.ordered()])
        found = re.fullmatch(r"MERGE INTO (?P<fq>[\w.]+) AS t USING (?P<view>\w+) AS s ON t.run_id = s.run_id WHEN NOT MATCHED THEN INSERT \*", text)
        if found:
            for values in self.views[found["view"]]:
                row = {name: values[index] for index, (name, _) in enumerate(gold_publish.RUNS_COLUMNS)}
                if not any(existing["run_id"] == row["run_id"] for existing in self.runs or []):
                    self.add_row(row)
            return Rows([])
        found = re.fullmatch(r"INSERT INTO (?P<fq>[\w.]+) SELECT \* FROM (?P<view>\w+)", text)
        if found:
            for values in self.views[found["view"]]:
                self.add_row({name: values[index] for index, (name, _) in enumerate(gold_publish.RUNS_COLUMNS)})
            return Rows([])
        raise AssertionError(f"the stand-in catalog has no answer for {text[:120]!r}")


@dataclass
class Lake:
    """One stand-in catalog with its local warehouse folder and the runs a case makes."""

    root: Path
    spark: CatalogSpark = field(default_factory=CatalogSpark)

    @property
    def warehouse(self) -> Path:
        return self.root / "warehouse"

    def publish(self, run: str) -> Path:
        path = self.root / "runs" / run / "publish"
        path.mkdir(parents=True, exist_ok=True)
        return path

    def command(self, step: str, run: str, *extra: str | Path) -> tuple[int, str]:
        """One ``silver_publish`` step through its command line, on this catalog."""
        arguments = [step, "--run", run, "--mode", MODE, "--publish-dir", str(self.publish(run)), "--local-warehouse", str(self.warehouse), *map(str, extra)]
        error = io.StringIO()
        with (
            mock.patch("scripts.lakehouse.session.spark_session", lambda name, local=None: self.spark),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(error),
        ):
            code = silver_publish.main(arguments)
        return code, error.getvalue()

    def built_run(self, run: str) -> dict[str, int]:
        """A committed built run, as ``commit_publish`` leaves it: a new main snapshot of every table, the row, the receipt and the run's records."""
        snapshot_set = {name: self.spark.snapshot(name) for name in tables()}
        self.spark.clock += timedelta(minutes=10)
        backup = {"schema": 1, "run_id": run, "name": gold_publish.backup_name(run), "backup_sha256": "d" * 64, "read_back": True}
        backup_sha = gold_publish.write_record(self.publish(run) / "backup.json", backup)
        row = {"run_id": run, "mode": MODE, "committed_at": self.spark.clock, "sealed_sha256": SEALED, "export_manifest_sha256": EXPORT}
        row |= {"backup_name": backup["name"], "backup_sha256": backup["backup_sha256"], "snapshot_set": json.dumps(snapshot_set), "base_run": None}
        self.spark.add_row(row)
        receipt = {"schema": 1, "run_id": run, "backup_sha256": backup_sha, "snapshot_set": snapshot_set, "state": "committed"}
        gold_publish.write_record(self.publish(run) / "commit.json", receipt)
        folder = run_folder(self.root, run)
        code, error = self.command("record", run, "--record", folder / "silver_snapshot.json")
        require(code == 0, error)
        return snapshot_set

    def carried_folder(self, run: str, source: str, snapshot_set: Mapping[str, int], **identity: Any) -> Path:
        """The run folder of a run whose pin decided Carried from ``source``."""
        silver_carry = carry_module()
        folder = run_folder(self.root, run, **identity)
        inputs = silver_carry.inputs_of(folder, NAMESPACE)
        record = silver_carry.carry_record(run, silver_carry.Carried(source, dict(snapshot_set)), inputs)
        (folder / silver_carry.RECORD).write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
        return folder

    def carry(self, run: str) -> tuple[int, str]:
        folder = self.root / "runs" / run
        return self.command("carry", run, "--carry", folder / carry_module().RECORD, "--record", folder / "silver_snapshot.json")

    def rows(self) -> list[dict[str, Any]]:
        return self.spark.ordered()


@contextlib.contextmanager
def lake() -> Iterator[Lake]:
    with tempfile.TemporaryDirectory() as folder:
        yield Lake(Path(folder))


# --- the decision of the pin phase ---


def inputs() -> Any:
    silver_carry = carry_module()
    return silver_carry.Inputs(REVISION, TREE, silver_carry.pins_digest(pins_bytes()), MODE, NAMESPACE)


def head_of(run: str, snapshot_set: Mapping[str, Any], moved: Sequence[str] = ()) -> dict[str, Any]:
    return {"schema": 1, "mode": MODE, "namespace": NAMESPACE, "run_id": run, "snapshot_set": dict(snapshot_set), "moved": list(moved)}


def snapshot_set_of(start: int = 100) -> dict[str, int]:
    return {name: start + index for index, name in enumerate(tables())}


def predecessor(run: str = RUN_A, snapshot_set: Mapping[str, int] | None = None, **changes: Any) -> tuple[bytes, bytes]:
    """The two uploaded records of a committed predecessor: its ``silver_carry.json`` (built) and its ``silver_snapshot.json``."""
    silver_carry = carry_module()
    found = dict(snapshot_set or snapshot_set_of())
    record = silver_carry.carry_record(run, silver_carry.Built("no earlier committed silver run"), inputs())
    snapshot = {"schema": 1, "run_id": run, "mode": MODE, "namespace": NAMESPACE, "snapshot_set": found}
    return json.dumps(record | changes.get("record", {})).encode(), json.dumps(snapshot | changes.get("snapshot", {})).encode()


def carried_predecessor(snapshot_set: Mapping[str, int] | None = None) -> dict[str, Any]:
    """The ``silver_carry.json`` of a predecessor that was itself carried from an earlier run, with the set its row committed."""
    silver_carry = carry_module()
    carry = silver_carry.Carried(RUN_C, dict(snapshot_set or snapshot_set_of()))
    return silver_carry.carry_record(RUN_A, carry, inputs())


def decide(**overrides: Any) -> Any:
    silver_carry = carry_module()
    record, snapshot = predecessor()
    arguments: dict[str, Any] = {
        "full": False,
        "head": head_of(RUN_A, snapshot_set_of()),
        "record": record,
        "snapshot": snapshot,
        "inputs": inputs(),
        "tables": tables(),
    }
    return silver_carry.decide(**(arguments | overrides))


def without(document: Mapping[str, Any], *path: str) -> dict[str, Any]:
    found = json.loads(json.dumps(document))
    target = found
    for key in path[:-1]:
        target = target[key]
    del target[path[-1]]
    return found


def edited(document: Mapping[str, Any], value: Any, *path: str) -> dict[str, Any]:
    found = json.loads(json.dumps(document))
    target = found
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    return found


def repeated(body: bytes, key: str, value: Any) -> bytes:
    """A JSON object with ``key`` a second time, before its own: a plain reading keeps the later value and hides this one."""
    return b"{" + json.dumps(key).encode() + b": " + json.dumps(value).encode() + b", " + body.lstrip().removeprefix(b"{")


def damaged_predecessors() -> dict[str, dict[str, Any]]:
    """Every damage of the predecessor's records or of the head that must give Built: each is one keyword set of ``decide``."""
    silver_carry = carry_module()
    record_bytes, snapshot_bytes = predecessor()
    record, snapshot = json.loads(record_bytes), json.loads(snapshot_bytes)
    head = head_of(RUN_A, snapshot_set_of())
    carried = carried_predecessor()

    def as_record(document: Any) -> dict[str, Any]:
        return {"record": json.dumps(document).encode()}

    def as_snapshot(document: Any) -> dict[str, Any]:
        return {"snapshot": json.dumps(document).encode()}

    found: dict[str, dict[str, Any]] = {
        "the record is absent": {"record": None},
        "the record is not JSON": {"record": b"{not json"},
        "the record is not an object": as_record([record]),
        "the record names two runs": {"record": repeated(record_bytes, "run_id", RUN_B)},
        "the record names another run": as_record(edited(record, RUN_B, "run_id")),
        "the record has another schema": as_record(edited(record, 2, "schema")),
        "the record has an extra field": as_record(record | {"plan": {}}),
        "the inputs have an extra field": as_record(edited(record, record["inputs"] | {"dbt_project_sha256": TREE}, "inputs")),
        "the inputs are null": as_record(edited(record, None, "inputs")),
        "the inputs name another mode": as_record(edited(record, "real", "inputs", "mode")),
        "the inputs name another namespace": as_record(edited(record, "silver", "inputs", "namespace")),
        "the inputs name another revision": as_record(edited(record, "9" * 40, "inputs", "git_revision")),
        "the inputs name another tree digest": as_record(edited(record, "2" * 64, "inputs", "source_sha256")),
        "the inputs name other pins": as_record(
            edited(record, silver_carry.pins_digest(pins_bytes({"bronze_alpha": "13", "bronze_beta": "12"})), "inputs", "pins_sha256")
        ),
        "the snapshot record is absent": {"snapshot": None},
        "the snapshot record is not JSON": {"snapshot": b"[1,"},
        "the snapshot record names another run": as_snapshot(edited(snapshot, RUN_B, "run_id")),
        "the snapshot record has an extra key": as_snapshot(snapshot | {"built": []}),
        "the snapshot record names another mode": as_snapshot(edited(snapshot, "real", "mode")),
        "the set differs from the head row": as_snapshot(edited(snapshot, snapshot_set_of(200), "snapshot_set")),
        "the set lacks a contract table": {
            "snapshot": json.dumps(edited(snapshot, without(snapshot_set_of(), tables()[0]), "snapshot_set")).encode(),
            "head": head_of(RUN_A, without(snapshot_set_of(), tables()[0])),
        },
        "the set names a table outside the contract": {
            "snapshot": json.dumps(edited(snapshot, snapshot_set_of() | {"int_outside": 7}, "snapshot_set")).encode(),
            "head": head_of(RUN_A, snapshot_set_of() | {"int_outside": 7}),
        },
        "the set holds a snapshot ID that is not a positive integer": {
            "snapshot": json.dumps(edited(snapshot, snapshot_set_of() | {tables()[0]: "100"}, "snapshot_set")).encode(),
            "head": head_of(RUN_A, snapshot_set_of() | {tables()[0]: "100"}),
        },
        "a main head differs from the set": {"head": head_of(RUN_A, snapshot_set_of(), [tables()[1]])},
        "the head could not be read": {"head": "the last committed silver run cannot be read (StepError)"},
        "the head names another mode": {"head": edited(head, "real", "mode")},
        "the head has no moved list": {"head": without(head, "moved")},
        "the head names a run ID that is not one": {"head": edited(head, "silver;drop", "run_id")},
        "a carried predecessor's own set is null": as_record(edited(carried, None, "snapshot_set")),
        "a carried predecessor's own set is empty": as_record(edited(carried, {}, "snapshot_set")),
        "a carried predecessor's own set is another valid set": as_record(edited(carried, snapshot_set_of(200), "snapshot_set")),
    }
    for name in silver_carry.Inputs.FIELDS:
        found[f"the inputs lack {name}"] = as_record(without(record, "inputs", name))
        found[f"the inputs hold a null {name}"] = as_record(edited(record, None, "inputs", name))
        found[f"the inputs hold a malformed {name}"] = as_record(edited(record, "x", "inputs", name))
    for key in record:
        found[f"the record lacks {key}"] = as_record(without(record, key))
    for key in snapshot:
        found[f"the snapshot record lacks {key}"] = as_snapshot(without(snapshot, key))
    return found


def case_whole_equal_records_carry(work: Path) -> None:
    """The baseline: an equal predecessor, a head whose every main is its set: Carried from that run with that set."""
    silver_carry = carry_module()
    found = decide()
    require(found == silver_carry.Carried(RUN_A, snapshot_set_of()), found)
    found = decide(record=json.dumps(carried_predecessor()).encode())
    require(found == silver_carry.Carried(RUN_A, snapshot_set_of()), f"a carried predecessor whose own set is the head's set carries: {found}")


def case_each_damaged_predecessor_builds(work: Path) -> None:
    """Each damaged or stale predecessor record, head or field gives Built, with its reason."""
    silver_carry = carry_module()
    wrong = {}
    for label, overrides in damaged_predecessors().items():
        found = decide(**overrides)
        if not isinstance(found, silver_carry.Built) or not found.reason:
            wrong[label] = repr(found)[:200]
    require(not wrong, wrong)


def case_changed_suite_with_the_same_project_builds(work: Path) -> None:
    """A commit that changes only a quality suite keeps the dbt tree digest and moves the revision: Built."""
    silver_carry = carry_module()
    before = silver_carry.inputs_of(run_folder(work, RUN_A), NAMESPACE)
    after = silver_carry.inputs_of(run_folder(work, RUN_B, revision="fedcba9876543210fedcba9876543210fedcba98"), NAMESPACE)
    require(before.source_sha256 == after.source_sha256 and before.git_revision != after.git_revision, (before, after))
    record = silver_carry.carry_record(RUN_A, silver_carry.Built("first"), before)
    _, snapshot = predecessor()
    found = silver_carry.decide(
        full=False, head=head_of(RUN_A, snapshot_set_of()), record=json.dumps(record).encode(), snapshot=snapshot, inputs=after, tables=tables()
    )
    require(isinstance(found, silver_carry.Built) and "inputs" in found.reason, found)


def case_full_no_predecessor_and_no_record_build(work: Path) -> None:
    """``--full``, a namespace without a committed run and a predecessor without ``silver_carry.json`` give Built."""
    silver_carry = carry_module()
    full, empty, before = decide(full=True), decide(head=None), decide(record=None)
    require(all(isinstance(item, silver_carry.Built) for item in (full, empty, before)), (full, empty, before))
    require("--full" in full.reason and "no earlier" in empty.reason and "silver_carry.json" in before.reason, (full, empty, before))


def case_inputs_are_whole_required_records(work: Path) -> None:
    """An ``Inputs`` field that is absent, null, extra or malformed is refused when the record is parsed or the folder read."""
    silver_carry = carry_module()
    document = inputs().document()
    require(list(document) == list(silver_carry.Inputs.FIELDS), f"the record holds every field in FIELDS order: {list(document)}")
    require(silver_carry.Inputs.parse(document) == inputs(), document)
    refused = []
    for label, value in [
        *((f"absent {name}", without(document, name)) for name in silver_carry.Inputs.FIELDS),
        *((f"null {name}", edited(document, None, name)) for name in silver_carry.Inputs.FIELDS),
        *((f"malformed {name}", edited(document, "x-1", name)) for name in silver_carry.Inputs.FIELDS),
        ("extra field", document | {"suites_sha256": TREE}),
        ("not an object", [document]),
    ]:
        try:
            silver_carry.Inputs.parse(value)
        except silver_carry.CarryError:
            refused.append(label)
    require(len(refused) == 3 * len(silver_carry.Inputs.FIELDS) + 2, refused)
    folder = run_folder(work, RUN_A)
    (folder / "layer_run.json").write_text(json.dumps(without(json.loads((folder / "layer_run.json").read_text()), "git_revision")))
    try:
        silver_carry.inputs_of(folder, NAMESPACE)
    except silver_carry.CarryError:
        return
    raise AssertionError("a layer_run.json without its revision gave inputs")


# --- the shape of the skipping phases ---


def case_shape_is_derived_again_from_the_folder(work: Path) -> None:
    """A skipping phase is Carried only when the record is carried, names this run and its inputs equal the inputs computed again
    from the folder now. An absent record, absent inputs, other pins, another run or an unreadable record give Built."""
    silver_carry = carry_module()
    with lake() as found:
        folder = found.carried_folder(RUN_B, RUN_A, snapshot_set_of())
        require(silver_carry.shape(folder, RUN_B, NAMESPACE) == silver_carry.Carried(RUN_A, snapshot_set_of()), "a whole carried record carries")
        require(isinstance(silver_carry.shape(folder, RUN_C, NAMESPACE), silver_carry.Built), "a record of another run builds")
        record = json.loads((folder / silver_carry.RECORD).read_text())
        damaged: dict[str, Callable[[], object]] = {
            "absent record": lambda: (folder / silver_carry.RECORD).unlink(),
            "unreadable record": lambda: (folder / silver_carry.RECORD).write_text("{"),
            "a second source": lambda: (folder / silver_carry.RECORD).write_bytes(repeated((folder / silver_carry.RECORD).read_bytes(), "source_run", RUN_C)),
            "absent inputs": lambda: (folder / silver_carry.RECORD).write_text(json.dumps(without(record, "inputs"))),
            "a built record": lambda: (folder / silver_carry.RECORD).write_text(
                json.dumps(silver_carry.carry_record(RUN_B, silver_carry.Built("x"), silver_carry.inputs_of(folder, NAMESPACE)))
            ),
            "pins changed after the pin": lambda: (folder / "pins.json").write_bytes(pins_bytes({"bronze_alpha": "11", "bronze_beta": "99"})),
            "the code identity changed": lambda: (folder / "layer_run.json").write_text(
                json.dumps(edited(json.loads((folder / "layer_run.json").read_text()), "2" * 64, "source_sha256"))
            ),
        }
        for label, damage in damaged.items():
            found.carried_folder(RUN_B, RUN_A, snapshot_set_of())
            damage()
            shape = silver_carry.shape(folder, RUN_B, NAMESPACE)
            require(isinstance(shape, silver_carry.Built) and shape.reason, f"{label}: {shape!r}")


# --- the carry step of the publish ---


def case_unchanged_rerun_commits_one_equal_row(work: Path) -> None:
    """The carry step adds one runs row whose set is the source's, with the source's sealed and export hashes and its own backup, writes no
    snapshot on any silver table, and a repeat adds nothing."""
    with lake() as found:
        source = found.built_run(RUN_A)
        before = found.spark.silver_snapshots()
        found.carried_folder(RUN_B, RUN_A, source)
        code, error = found.carry(RUN_B)
        require(code == 0, error)
        rows = found.rows()
        require([row["run_id"] for row in rows] == [RUN_A, RUN_B], rows)
        require(json.loads(rows[1]["snapshot_set"]) == source, "the carried row names the source set")
        require((rows[1]["sealed_sha256"], rows[1]["export_manifest_sha256"]) == (SEALED, EXPORT), "the carried row copies the source's hashes")
        require(rows[1]["backup_name"] == gold_publish.backup_name(RUN_B) and rows[1]["backup_sha256"] != rows[0]["backup_sha256"], "its own backup")
        require(found.spark.silver_snapshots() == before, "no snapshot on any silver table")
        commit = json.loads((found.publish(RUN_B) / "commit.json").read_text())
        require((commit["run_id"], commit["state"], commit["snapshot_set"]) == (RUN_B, "committed", source), commit)
        record = json.loads((found.root / "runs" / RUN_B / "silver_snapshot.json").read_text())
        require(set(record) == ecs_lineage.SNAPSHOT_KEYS and record["snapshot_set"] == source and record["run_id"] == RUN_B, record)
        stored = (found.root / "catalog_backup" / gold_publish.committed_name(RUN_B)).read_bytes()
        code, error = found.carry(RUN_B)
        require(code == 0, error)
        require(len(found.rows()) == 2 and found.spark.silver_snapshots() == before, "a repeat of the carry step adds nothing")
        require((found.root / "catalog_backup" / gold_publish.committed_name(RUN_B)).read_bytes() == stored, "the recovery snapshot is kept")


def case_interruption_after_the_row_restores_the_receipt(work: Path) -> None:
    """An interruption after the row and before ``commit.json`` leaves the row; the repeat restores the receipt and adds no row."""
    with lake() as found:
        source = found.built_run(RUN_A)
        found.carried_folder(RUN_B, RUN_A, source)
        faults = gold_publish.Faults(points=frozenset({"carry:after_publish_runs"}))
        with mock.patch.object(silver_publish, "Context", functools.partial(gold_publish.Context, faults=faults)):
            try:
                code, error = found.carry(RUN_B)
            except gold_publish.InjectedFault as fault:
                code, error = 1, str(fault)
        require(code != 0 and "carry:after_publish_runs" in faults.hits, (code, error, faults.hits))
        require([row["run_id"] for row in found.rows()] == [RUN_A, RUN_B] and not (found.publish(RUN_B) / "commit.json").exists(), "the row, no receipt")
        code, error = found.carry(RUN_B)
        require(code == 0, error)
        require(len(found.rows()) == 2 and json.loads((found.publish(RUN_B) / "commit.json").read_text())["snapshot_set"] == source, "restored")


def case_a_landed_row_write_is_not_repeated(work: Path) -> None:
    """The row is merged on its run ID, so a write of this run's row that landed before the step wrote it (a request an earlier attempt
    had sent) leaves one row of the run, not two."""
    with lake() as found:
        source = found.built_run(RUN_A)
        found.carried_folder(RUN_B, RUN_A, source)
        landed = found.rows()[0] | {"run_id": RUN_B}
        faults = gold_publish.Faults(actions={"carry:before_publish_runs": lambda: found.spark.add_row(landed)})
        with mock.patch.object(silver_publish, "Context", functools.partial(gold_publish.Context, faults=faults)):
            code, error = found.carry(RUN_B)
        require(code == 0, error)
        require([row["run_id"] for row in found.rows()] == [RUN_A, RUN_B], [row["run_id"] for row in found.rows()])


def case_the_silver_build_has_one_selection(work: Path) -> None:
    """The silver build's dbt call selects exactly the layer selection, with nothing else after ``--select``, and no
    other selection input (``@source``, ``HAI_BUILD_SELECTION`` or ``--plan``) is left in the build or the driver. The models it lists on the real project
    need dbt (``dbt ls``) and are a hand-back check."""
    from scripts.lakehouse import layer_run, pipeline_build

    require(pipeline_build.layer_selection("silver") == ["resource_type:seed", "+path:models/silver"], pipeline_build.layer_selection("silver"))
    tree = ast.parse(Path(pipeline_build.__file__).read_text())
    calls = [
        node for node in ast.walk(tree) if isinstance(node, ast.List) and any(isinstance(item, ast.Constant) and item.value == "--select" for item in node.elts)
    ]
    require(len(calls) == 1, "one dbt call selects")
    items = calls[0].elts
    after = items[[getattr(item, "value", None) for item in items].index("--select") + 1 :]
    selected = after[: [getattr(item, "value", None) for item in after].index("--indirect-selection")]
    shown = [ast.unparse(item) for item in selected]
    require(shown == ["*layer_selection(args.layer)"], shown)
    for module in (pipeline_build, layer_run):
        text = Path(str(module.__file__)).read_text()
        require(not any(word in text for word in ("@source", "HAI_BUILD_SELECTION", '"--plan"')), f"{module.__name__} names another selection")


def case_a_moved_head_stops_the_carry_with_no_row(work: Path) -> None:
    """A main head or the newest row that moves between the decision and the carried commit stops the run before it writes anything, and the
    head step then names the moved table, so the next decision is Built."""
    silver_carry = carry_module()
    with lake() as found:
        source = found.built_run(RUN_A)
        found.carried_folder(RUN_B, RUN_A, source)
        moved = tables()[2]
        found.spark.snapshot(moved)
        code, error = found.carry(RUN_B)
        require(code != 0 and moved in error, error)
        require([row["run_id"] for row in found.rows()] == [RUN_A], "no row")
        require(not (found.publish(RUN_B) / "commit.json").exists() and not (found.publish(RUN_B) / "backup.json").exists(), "nothing written")
        head_path = found.root / "runs" / RUN_C / silver_carry.HEAD_RECORD
        run_folder(found.root, RUN_C)
        code, error = found.command("head", RUN_C, "--record", head_path)
        require(code == 0, error)
        head = json.loads(head_path.read_text())
        require(head["run_id"] == RUN_A and head["moved"] == [moved], head)
        record, snapshot = predecessor(RUN_A, source)
        decision = silver_carry.decide(full=False, head=head, record=record, snapshot=snapshot, inputs=inputs(), tables=tables())
        require(isinstance(decision, silver_carry.Built), decision)
    with lake() as found:
        source = found.built_run(RUN_A)
        found.carried_folder(RUN_C, RUN_A, source)
        found.built_run(RUN_B)
        code, error = found.carry(RUN_C)
        require(code != 0 and RUN_B in error, error)
        require([row["run_id"] for row in found.rows()] == [RUN_A, RUN_B], "no row of the stopped carry")


def case_the_carry_step_needs_a_carried_shape(work: Path) -> None:
    """The carry step commits only the set of a carried record of this run with equal inputs; a record that names another set than the
    head row, or whose inputs moved after the pin, stops it with no row."""
    with lake() as found:
        source = found.built_run(RUN_A)
        found.carried_folder(RUN_B, RUN_A, {name: value + 1 for name, value in source.items()})
        code, error = found.carry(RUN_B)
        require(code != 0 and [row["run_id"] for row in found.rows()] == [RUN_A], error)
        found.carried_folder(RUN_B, RUN_A, source)
        (found.root / "runs" / RUN_B / "pins.json").write_bytes(pins_bytes({"bronze_alpha": "11", "bronze_beta": "99"}))
        code, error = found.carry(RUN_B)
        require(code != 0 and [row["run_id"] for row in found.rows()] == [RUN_A], error)


def case_a_carried_folder_with_a_stray_path_commits_nothing(work: Path) -> None:
    """The carry step refuses a carried run folder that holds any path a carried run does not write, before any write: no backup, no row,
    and the refusal names the path. The same folder without it commits, and so does a folder that holds the paths a carried run writes only when launched."""
    committed = {}
    for entry in STRAY_PLANTS:
        with lake() as found:
            source = found.built_run(RUN_A)
            folder = found.carried_folder(RUN_B, RUN_A, source)
            made = plant_stray(folder, entry)
            code, error = found.carry(RUN_B)
            rows = [row["run_id"] for row in found.rows()]
            if code == 0 or rows != [RUN_A] or (found.publish(RUN_B) / "backup.json").exists() or entry not in error:
                committed[entry] = f"exit {code}, rows {rows}: {error[-200:]}"
            unplant(made)
            code, error = found.carry(RUN_B)
            if code != 0 or [row["run_id"] for row in found.rows()] != [RUN_A, RUN_B]:
                committed[f"{entry} removed"] = f"the clean folder did not commit: {error[-200:]}"
    with lake() as found:
        source = found.built_run(RUN_A)
        folder = found.carried_folder(RUN_B, RUN_A, source)
        for relative in CARRIED_REAL_ONLY:
            plant_file(folder, relative)
        code, error = found.carry(RUN_B)
        if code != 0 or [row["run_id"] for row in found.rows()] != [RUN_A, RUN_B]:
            committed["the paths of a launched carried run"] = f"exit {code}: {error[-300:]}"
    silver_carry = carry_module()
    require(silver_carry.LINEAGE_TIMES == ecs_lineage.TIMES_FILE, "the lineage times name is ecs_lineage.TIMES_FILE")
    require(not committed, committed)


def case_gold_pins_the_source_snapshots_of_a_carried_run(work: Path) -> None:
    """A gold pin of a carried run pins the source run's snapshot IDs under the carried run ID."""
    with lake() as found:
        source = found.built_run(RUN_A)
        found.carried_folder(RUN_B, RUN_A, source)
        code, error = found.carry(RUN_B)
        require(code == 0, error)
        pin = found.root / "gold_pins.json"
        code, error = found.command("pin", "gold_1b2c3d4e", "--source-run", RUN_B, "--record", pin)
        require(code == 0, error)
        document = json.loads(pin.read_text())
        require(document["source_run_id"] == RUN_B and document["snapshot_set"] == source, document)


def case_snapshot_records_pass_the_lineage_reads(work: Path) -> None:
    """The ``silver_snapshot.json`` of a built and of a carried run hold exactly ``SNAPSHOT_KEYS`` and pass ``ecs_lineage.output_set`` and
    gold's producer read of the frozen set."""
    with lake() as found:
        source = found.built_run(RUN_A)
        found.carried_folder(RUN_B, RUN_A, source)
        code, error = found.carry(RUN_B)
        require(code == 0, error)
        for run in (RUN_A, RUN_B):
            document = json.loads((found.root / "runs" / run / "silver_snapshot.json").read_text())
            require(set(document) == ecs_lineage.SNAPSHOT_KEYS, sorted(document))
            evidence = Evidence({f"{ecs_lineage.EVIDENCE_PREFIX}/silver/{run}/silver_snapshot.json": real_mode(document)})
            items, _ = ecs_lineage.output_set(evidence, "silver", run, required=True)
            require(items is not None and {item["name"].rsplit(".", 1)[-1] for item in items} == set(source), items)
            frozen, _ = ecs_lineage.output_set(evidence, "silver", run, required=True)
            require(frozen == items, "gold's producer read of the same record")


# --- the publish hooks of a carried commit ---

HOOK_COLUMNS = [("id", "bigint"), ("loaded_at", "timestamp")]


class CatalogSource:
    """``glue_mirror.SparkSource`` over the stand-in catalog: the metadata file of each committed snapshot of a contract or dictionary table."""

    def __init__(self, spark: CatalogSpark, catalog: str, namespace: str) -> None:
        self.spark, self.namespace = spark, namespace

    def pointer(self, table: str, snapshot_id: int) -> str | None:
        return self.spark.metadata_of(table, snapshot_id, dictionary=self.namespace.endswith("_dictionary"))

    def columns(self, table: str) -> list[tuple[str, str]]:
        return list(HOOK_COLUMNS)


class BrokenGlue:
    """A Glue client every call of which raises."""

    def __getattr__(self, name: str) -> Callable[..., Any]:
        def broken(**arguments: Any) -> Any:
            raise RuntimeError("stand-in Glue outage")

        return broken


@contextlib.contextmanager
def hooks_reach(found: Lake, glue: Any) -> Iterator[None]:
    """The two publish hooks as a real silver publish runs them, on the stand-in catalog: the mirror on, the layer and its dictionaries mirrored as in real
    mode (a local warehouse runs only the fixture mode, whose namespaces are never mirrored), ``glue`` as the Glue client, and the schema reads and dictionary
    writes answered by the stand-in catalog."""
    real_tables = glue_mirror.tables_to_mirror
    loaded = replace(glue_mirror.load_config(), enabled=True)
    with (
        mock.patch.object(glue_mirror, "load_config", lambda *arguments: loaded),
        mock.patch.object(glue_mirror, "tables_to_mirror", lambda config, layer, mode, published: real_tables(config, layer, "real", published)),
        mock.patch.object(gold_publish, "dictionary_namespace", lambda ctx: "silver_dictionary"),
        mock.patch.object(glue_mirror, "glue_client", lambda: glue),
        mock.patch.object(glue_mirror, "SparkSource", CatalogSource),
        mock.patch.object(gold_publish, "iceberg_columns", lambda ctx, name, snapshot: list(HOOK_COLUMNS)),
        mock.patch.object(layer_dictionary, "replace_table", found.spark.replace_dictionary),
        mock.patch.object(gold_publish, "main_snapshot", lambda ctx, space, name, budget: found.spark.dictionaries[name].refs["main"]),
    ):
        yield


def source_registered(found: Lake, glue: Any, snapshot_set: Mapping[str, int], run: str = RUN_A) -> None:
    """The Glue registrations that the source run's own commit left: each table at its snapshot under its run ID."""
    loaded = replace(glue_mirror.load_config(), enabled=True)
    report = glue_mirror.mirror(loaded, "silver", "real", snapshot_set, CatalogSource(found.spark, gold_publish.CATALOG, "silver"), glue, run)
    require(report["status"] == "ok", report)


def mirror_check(found: Lake, glue: Any, snapshot_set: Mapping[str, int], run: str) -> dict[str, Any]:
    """``glue_mirror check`` against the newest row: each table's registration against the committed set and run."""
    loaded = replace(glue_mirror.load_config(), enabled=True)
    return glue_mirror.check(loaded, "silver", snapshot_set, CatalogSource(found.spark, gold_publish.CATALOG, "silver"), glue, run)


def layer_writes(glue: FakeGlue) -> list[tuple[str, str, str]]:
    return [call for call in glue.writes() if call[1] == "silver"]


def case_a_carried_commit_mirrors_its_run(work: Path) -> None:
    """After a carried commit, ``glue_mirror check`` against the newest row says ``match`` for every table, the carry
    moving only the run of each registration; a repeat of the step writes nothing to the layer's Glue database."""
    with lake() as found:
        source = found.built_run(RUN_A)
        glue = FakeGlue()
        source_registered(found, glue, source)
        found.carried_folder(RUN_B, RUN_A, source)
        with hooks_reach(found, glue):
            code, error = found.carry(RUN_B)
        require(code == 0, error)
        checked = mirror_check(found, glue, source, RUN_B)
        require(checked["ok"] and set(checked["tables"]) == set(tables()), checked)
        moved = [call for call in layer_writes(glue) if call[0] == "update_table"]
        require(len(moved) == len(tables()) and len(layer_writes(glue)) == 2 * len(tables()), layer_writes(glue))
        mirrored = json.loads((found.publish(RUN_B) / "mirror.json").read_text())
        require((mirrored["run_id"], mirrored["status"]) == (RUN_B, "ok"), mirrored)
        before = list(layer_writes(glue))
        with hooks_reach(found, glue):
            code, error = found.carry(RUN_B)
        require(code == 0 and layer_writes(glue) == before, (error, layer_writes(glue)[len(before) :]))
        require(mirror_check(found, glue, source, RUN_B)["ok"], "the repeat keeps every registration")


def case_a_carried_commit_repairs_the_registrations(work: Path) -> None:
    """A registration that the source run left missing is created by the carried commit, and a carry whose mirror failed
    is repaired by the repeat of the step."""
    with lake() as found:
        source = found.built_run(RUN_A)
        glue = FakeGlue()
        source_registered(found, glue, source)
        missing = tables()[1]
        del glue.tables[("silver", missing)]
        found.carried_folder(RUN_B, RUN_A, source)
        with hooks_reach(found, glue):
            code, error = found.carry(RUN_B)
        require(code == 0 and ("create_table", "silver", missing) in glue.writes(), (error, glue.writes()))
        require(mirror_check(found, glue, source, RUN_B)["ok"], "every registration matches the newest row")
    with lake() as found:
        source = found.built_run(RUN_A)
        glue = FakeGlue()
        source_registered(found, glue, source)
        found.carried_folder(RUN_B, RUN_A, source)
        with hooks_reach(found, glue), mock.patch.object(glue_mirror, "glue_client", BrokenGlue):
            code, error = found.carry(RUN_B)
        require(code == 0 and json.loads((found.publish(RUN_B) / "mirror.json").read_text())["status"] == "failed", error)
        with hooks_reach(found, glue):
            code, error = found.carry(RUN_B)
        require(code == 0 and mirror_check(found, glue, source, RUN_B)["ok"], (error, mirror_check(found, glue, source, RUN_B)))
        require(json.loads((found.publish(RUN_B) / "mirror.json").read_text())["status"] == "ok", "the repeat records the repaired mirror")


def case_a_carried_commit_rebuilds_the_dictionaries(work: Path) -> None:
    """After a carried commit, ``publish/dictionary.json`` names this run and the metadata job's dictionary rule
    (``openmetadata_dictionary_edges.evidence_problem``) finds no problem in it; no contract table gets a snapshot, each dictionary gets one."""
    with lake() as found:
        source = found.built_run(RUN_A)
        glue = FakeGlue()
        source_registered(found, glue, source)
        before = found.spark.silver_snapshots()
        found.carried_folder(RUN_B, RUN_A, source)
        with hooks_reach(found, glue):
            code, error = found.carry(RUN_B)
        require(code == 0, error)
        path = found.publish(RUN_B) / "dictionary.json"
        record = json.loads(path.read_text()) if path.is_file() else None
        declared = {"outputs": [{"name": f"silver.{name}"} for name in tables()]}
        problem = dictionary_edges.evidence_problem("silver", RUN_B, record, declared)
        require(problem == "" and record is not None and record["run_id"] == RUN_B, problem)
        require(found.spark.silver_snapshots() == before, "no snapshot on any silver contract table")
        rebuilt = {name: len(table.snapshots) for name, table in found.spark.dictionaries.items()}
        require(rebuilt == dict.fromkeys([*tables(), layer_dictionary.GLOSSARY_TABLE], 1), rebuilt)


def case_the_hooks_never_decide_the_carry(work: Path) -> None:
    """A Glue client that raises leaves the row, ``commit.json`` and exit 0, with ``status: failed`` in
    ``mirror.json``; a fault before the row leaves no ``mirror.json``, no ``dictionary.json`` and no Glue write."""
    with lake() as found:
        source = found.built_run(RUN_A)
        found.carried_folder(RUN_B, RUN_A, source)
        with hooks_reach(found, BrokenGlue()):
            code, error = found.carry(RUN_B)
        require(code == 0, error)
        require([row["run_id"] for row in found.rows()] == [RUN_A, RUN_B] and (found.publish(RUN_B) / "commit.json").is_file(), found.rows())
        mirrored = found.publish(RUN_B) / "mirror.json"
        require(mirrored.is_file() and json.loads(mirrored.read_text())["status"] == "failed", "the failed mirror is recorded")
    with lake() as found:
        source = found.built_run(RUN_A)
        glue = FakeGlue()
        source_registered(found, glue, source)
        before = list(glue.writes())
        found.carried_folder(RUN_B, RUN_A, source)
        faults = gold_publish.Faults(points=frozenset({"carry:before_publish_runs"}))
        with hooks_reach(found, glue), mock.patch.object(silver_publish, "Context", functools.partial(gold_publish.Context, faults=faults)):
            try:
                code, error = found.carry(RUN_B)
            except gold_publish.InjectedFault as fault:
                code, error = 1, str(fault)
        require(code != 0 and "carry:before_publish_runs" in faults.hits, (code, error))
        require(not (found.publish(RUN_B) / "mirror.json").exists() and not (found.publish(RUN_B) / "dictionary.json").exists(), "no hook record")
        require(glue.writes() == before and not found.spark.dictionaries, glue.writes()[len(before) :])


def case_the_evidence_list_names_are_the_carry_records(work: Path) -> None:
    """``layer_acceptance`` restates the carry record's name as a literal, which the preflight parses; it is the name ``silver_carry`` writes."""
    from scripts.lakehouse import layer_acceptance

    require(layer_acceptance.CARRY_RECORD == carry_module().RECORD == "silver_carry.json", layer_acceptance.CARRY_RECORD)
    tree = ast.parse(Path(layer_acceptance.__file__).read_text())
    literal = [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == "CARRY_RECORD" for target in node.targets)
    ]
    require(len(literal) == 1 and isinstance(literal[0], ast.Constant), "CARRY_RECORD is a literal")


def real_mode(document: Mapping[str, Any]) -> dict[str, Any]:
    """The record as a real run writes it: the lineage reads only real mode records of the ``silver`` namespace."""
    return dict(document) | {"mode": "real", "namespace": "silver"}


class Evidence(ecs_lineage.S3Evidence):
    def __init__(self, objects: Mapping[str, Any]) -> None:
        super().__init__(None, "")
        self.objects = dict(objects)

    def read(self, key: str) -> Any:
        return self.objects.get(key)


CASES: dict[str, Callable[[Path], None]] = {
    "whole_equal_records_carry": case_whole_equal_records_carry,
    "each_damaged_predecessor_builds": case_each_damaged_predecessor_builds,
    "changed_suite_with_the_same_project_builds": case_changed_suite_with_the_same_project_builds,
    "full_no_predecessor_and_no_record_build": case_full_no_predecessor_and_no_record_build,
    "inputs_are_whole_required_records": case_inputs_are_whole_required_records,
    "shape_is_derived_again_from_the_folder": case_shape_is_derived_again_from_the_folder,
    "unchanged_rerun_commits_one_equal_row": case_unchanged_rerun_commits_one_equal_row,
    "interruption_after_the_row_restores_the_receipt": case_interruption_after_the_row_restores_the_receipt,
    "a_landed_row_write_is_not_repeated": case_a_landed_row_write_is_not_repeated,
    "a_moved_head_stops_the_carry_with_no_row": case_a_moved_head_stops_the_carry_with_no_row,
    "the_silver_build_has_one_selection": case_the_silver_build_has_one_selection,
    "the_carry_step_needs_a_carried_shape": case_the_carry_step_needs_a_carried_shape,
    "a_carried_folder_with_a_stray_path_commits_nothing": case_a_carried_folder_with_a_stray_path_commits_nothing,
    "gold_pins_the_source_snapshots_of_a_carried_run": case_gold_pins_the_source_snapshots_of_a_carried_run,
    "snapshot_records_pass_the_lineage_reads": case_snapshot_records_pass_the_lineage_reads,
    "a_carried_commit_mirrors_its_run": case_a_carried_commit_mirrors_its_run,
    "a_carried_commit_repairs_the_registrations": case_a_carried_commit_repairs_the_registrations,
    "a_carried_commit_rebuilds_the_dictionaries": case_a_carried_commit_rebuilds_the_dictionaries,
    "the_hooks_never_decide_the_carry": case_the_hooks_never_decide_the_carry,
    "the_evidence_list_names_are_the_carry_records": case_the_evidence_list_names_are_the_carry_records,
}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else "")
    parser.add_argument("--case", action="append", choices=sorted(CASES))
    parser.add_argument("--stamp", default=datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ"))
    args = parser.parse_args(argv)
    results: dict[str, dict[str, Any]] = {}
    for name in args.case or list(CASES):
        with tempfile.TemporaryDirectory() as folder:
            try:
                CASES[name](Path(folder))
                results[name] = {"passed": True}
            except Exception as error:  # a case reports its cause and the run goes on to the next case
                results[name] = {"passed": False, "cause": f"{type(error).__name__}: {error}"[:600]}
                sys.stderr.write(f"{name}: FAILED\n{traceback.format_exc()[-1500:]}\n")
        sys.stdout.write(f"{name}: {'pass' if results[name]['passed'] else 'FAIL'}\n")
    report = REPORT_ROOT / args.stamp / "cases.json"
    report.parent.mkdir(parents=True, exist_ok=True)
    passed = sum(item["passed"] for item in results.values())
    report.write_text(json.dumps({"cases": results, "passed": passed, "total": len(results)}, indent=2, sort_keys=True) + "\n")
    sys.stdout.write(f"{passed} of {len(results)} silver carry cases passed; report {report}\n")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
