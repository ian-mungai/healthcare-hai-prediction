"""Cases of the silver and gold publish cuts: fewer fingerprint scans (changes 1 and 2) and a smaller gold input (change 3), and the timing lines of gold
maintenance (change 8), which run against a stand-in catalog.

Run from the repository root: ``.venv/bin/python -m scripts.lakehouse.run_publish_cuts_cases [--case NAME ...] [--stamp STAMP]``. The report is
data/e2e/publish_cuts/<stamp>/cases.json and holds counts, names and booleans only.

The scan cases drive the real ``publish_candidates`` and ``reconcile_candidates`` against a small stand-in for the Spark session (``FakeSpark``). The stand-in
keeps tables, snapshots and branches in memory and counts every fingerprint scan by its source, so a case can say how many scans a step ran. The Iceberg
behavior of the same code and the null-position case of the fingerprint formula run in the Spark image (``run_gold_publish_cases``). A case whose tool is
missing (the pinned dbt) reports itself as ``not_run``, never as passed.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import io
import json
import re
import sys
import tempfile
import traceback
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.lakehouse import gold_maintenance as maintenance
from scripts.lakehouse import gold_publish as publish
from scripts.lakehouse.gold_publish import Context, Plan
from scripts.lakehouse.gold_publish_record import PublishError

REPORT_ROOT = Path("data/e2e/publish_cuts")
CATALOG_NAME = publish.CATALOG
NAMESPACE = "gold_e2e"
RUN = "gold_00000001"
BRANCH = publish.branch_name("publish_", RUN)
SEALED = "a" * 64
ACCEPTED = "b" * 64
MANIFEST_SHA = "c" * 64
PLAN = Plan(
    tables={"fct_visit": ("k",), "dim_site": ("k",), "bridge_pair": ("k",)},
    namespaces={"publish_fixture": NAMESPACE, "real": "gold"},
    branch_prefix="publish_",
    runs_table="publish_runs",
    backup_prefix=None,
    retain_sets=2,
    expire_after_days=7,
    orphan_after_days=7,
)
COLUMNS = [["k", "bigint"], ["v", "string"]]
CURRENT_FIELDS: dict[int, tuple[str, str]] = {1: ("k", "bigint"), 2: ("v", "string")}
Check = dict[str, bool]
Rows = tuple[tuple[Any, ...], ...]
FP_SOURCE = re.compile(r" FROM (?P<source>.+)$")
BRANCH_SOURCE = re.compile(r"^(?P<fq>[\w.]+)\.branch_(?P<branch>\w+)$")
VALUES = "SELECT * FROM VALUES {tuples} AS v(a, b, c)"
VERSION_SOURCE = re.compile(r"^(?P<fq>[\w.]+) VERSION AS OF (?P<snapshot>\d+)$")


def content_fingerprint(rows: Rows) -> tuple[int, str]:
    """A stand-in content fingerprint: the row count and an order-independent hash of the rows."""
    total = sum(int(hashlib.sha256(repr(row).encode()).hexdigest()[:15], 16) for row in rows)
    return len(rows), str(total)


class ReachedMainCommit(Exception):
    """The stand-in session was asked to move ``main`` (``commit_main``): the commit passed every check before it."""


class Field:
    def __init__(self, name: str, kind: str) -> None:
        self.name = name
        self.dataType = self
        self._kind = kind

    def simpleString(self) -> str:
        return self._kind


class Schema:
    def __init__(self) -> None:
        self.fields = [Field(name, kind) for name, kind in COLUMNS]


class Frame:
    """What ``spark.read.parquet`` and ``spark.table`` return: a schema, and ``createOrReplaceTempView`` for a read."""

    def __init__(self, spark: FakeSpark, path: str | None = None) -> None:
        self.spark = spark
        self.path = path
        self.schema = Schema()

    def createOrReplaceTempView(self, name: str) -> None:
        self.spark.views[name] = Path(str(self.path)).stem


class Result:
    def __init__(self, rows: list[tuple[Any, ...]], columns: list[str] | None = None) -> None:
        self.rows = rows
        self.columns = columns or []

    def collect(self) -> list[tuple[Any, ...]]:
        return self.rows


class Catalog:
    def __init__(self, spark: FakeSpark) -> None:
        self.spark = spark

    def tableExists(self, fq: str) -> bool:
        return fq.rsplit(".", 1)[-1] in self.spark.tables


@dataclass
class FakeTable:
    snapshots: dict[int, Rows] = field(default_factory=dict)
    refs: dict[str, int] = field(default_factory=dict)
    schemas: dict[int, dict[int, tuple[str, str]]] = field(default_factory=dict)


class FakeSpark:
    """Tables with snapshots and branches, the export views, and a list of the fingerprint scans by source."""

    def __init__(self, exports: dict[str, Rows]) -> None:
        self.exports = exports
        self.views: dict[str, str] = {}
        self.tables: dict[str, FakeTable] = {}
        self.scans: list[str] = []
        self.merges: list[str] = []
        self.inserts: list[str] = []
        self.main_commits: list[str] = []
        self.field_reads: list[int | None] | None = None
        self.on_scan: Callable[[str], Callable[[], None] | None] | None = None
        self.next_snapshot = 1000
        self.catalog = Catalog(self)
        self.read = self

    def parquet(self, path: str) -> Frame:
        return Frame(self, path)

    def table(self, name: str) -> Frame:
        return Frame(self)

    def snapshot(self, table: FakeTable, rows: Rows) -> int:
        self.next_snapshot += 1
        table.snapshots[self.next_snapshot] = rows
        return self.next_snapshot

    def seed_main(self, name: str, rows: Rows) -> int:
        """A table that already has a committed main snapshot with these rows."""
        table = self.tables.setdefault(name, FakeTable())
        table.refs["main"] = self.snapshot(table, rows)
        return table.refs["main"]

    def rows_of(self, source: str) -> Rows:
        if source.startswith("export_"):
            return self.exports[self.views[source]]
        match = BRANCH_SOURCE.fullmatch(source)
        if match:
            table = self.tables[match["fq"].rsplit(".", 1)[-1]]
            return table.snapshots[table.refs[match["branch"]]]
        match = VERSION_SOURCE.fullmatch(source)
        if match:
            table = self.tables[match["fq"].rsplit(".", 1)[-1]]
            if set(table.schemas.get(int(match["snapshot"]), CURRENT_FIELDS)) != set(CURRENT_FIELDS):
                raise AssertionError(f"UNRESOLVED_COLUMN: {source} read with the current schema")
            return table.snapshots[int(match["snapshot"])]
        raise AssertionError(f"unknown scan source {source!r}")

    def sql(self, text: str) -> Result:
        if "xxhash64" in text:
            found = FP_SOURCE.search(text)
            if found is None:
                raise AssertionError(f"no scan source in {text[:80]!r}")
            source = found["source"]
            self.scans.append(source)
            restore = self.on_scan(source) if self.on_scan is not None else None
            count, value = content_fingerprint(self.rows_of(source))
            if restore is not None:
                restore()
            return Result([(count, value)])
        if text.startswith("DESCRIBE NAMESPACE"):
            return Result([])
        if text.startswith("CREATE TABLE IF NOT EXISTS"):
            self.tables.setdefault(text.split()[5].rsplit(".", 1)[-1], FakeTable())
            return Result([])
        if text.startswith("SELECT name, type, snapshot_id FROM"):
            name = text.split()[5].removesuffix(".refs").rsplit(".", 1)[-1]
            return Result([(ref, "BRANCH", snapshot) for ref, snapshot in self.tables[name].refs.items()])
        if text.startswith("ALTER TABLE") and " CREATE BRANCH " in text:
            parts = text.split()
            table = self.tables[parts[2].rsplit(".", 1)[-1]]
            table.refs[parts[5]] = table.refs["main"] if "main" in table.refs else self.snapshot(table, ())
            return Result([])
        if text.startswith("MERGE INTO"):
            parts = text.split()
            fq, branch = parts[2].rsplit(".branch_", 1)
            table = self.tables[fq.rsplit(".", 1)[-1]]
            view = parts[6]
            rows = self.rows_of(view)
            if table.snapshots[table.refs[branch]] != rows:
                table.refs[branch] = self.snapshot(table, rows)
            self.merges.append(fq.rsplit(".", 1)[-1])
            return Result([])
        if text.startswith("INSERT INTO"):
            fq, branch = text.split()[2].rsplit(".branch_", 1)
            table = self.tables[fq.rsplit(".", 1)[-1]]
            table.refs[branch] = self.snapshot(table, table.snapshots[table.refs[branch]] + self.rows_of(text.split()[-1]))
            self.inserts.append(fq.rsplit(".", 1)[-1])
            return Result([])
        raise AssertionError(f"unexpected statement {text[:80]!r}")

    def commit_main(self, name: str, expected: int | None, candidate: int) -> None:
        """The stand-in for ``gold_publish.commit_main``: it records the request and stops the commit there."""
        self.main_commits.append(f"{name}: {expected} -> {candidate}")
        raise ReachedMainCommit(name)

    def fields(self, name: str, snapshot: int | None = None) -> dict[int, tuple[str, str]]:
        """The Iceberg fields (ID, name and type) of the table's schema now, or of the schema that a snapshot was written with."""
        if self.field_reads is not None:
            self.field_reads.append(snapshot)
        return dict(CURRENT_FIELDS if snapshot is None else self.tables[name].schemas.get(snapshot, CURRENT_FIELDS))

    def tamper(self, name: str, rows: Rows) -> int:
        """Another snapshot with other rows on the run's branch, as a writer outside the run would leave it."""
        table = self.tables[name]
        table.refs[BRANCH] = self.snapshot(table, rows)
        return table.refs[BRANCH]


def export_rows(name: str, version: int = 1) -> Rows:
    return tuple((index, f"{name}-{version}-{index}") for index in range(3))


@contextmanager
def patched(**replacements: Any) -> Iterator[None]:
    """Replace names of ``gold_publish`` for the length of a case."""
    saved = {name: getattr(publish, name, None) for name in replacements}
    for name, value in replacements.items():
        setattr(publish, name, value)
    try:
        yield
    finally:
        for name, value in saved.items():
            if value is None:
                delattr(publish, name)
            else:
                setattr(publish, name, value)


@dataclass
class Rig:
    """One run: a stand-in session, a folder for the run's records and a context on them."""

    spark: FakeSpark
    folder: Path
    ctx: Context

    def candidates(self) -> dict[str, Any]:
        return publish.publish_candidates(self.ctx)

    def reconcile(self) -> dict[str, Any]:
        return publish.reconcile_candidates(self.ctx)

    def scans_during(self, action: Callable[[], Any]) -> list[str]:
        start = len(self.spark.scans)
        action()
        return self.spark.scans[start:]

    def record(self) -> dict[str, Any]:
        return json.loads((self.folder / "candidates.json").read_text())


def manifest_for() -> dict[str, Any]:
    tables = {
        name: {"rows": 3, "columns": COLUMNS, "merge_key": list(key), "file": f"{name}.parquet", "file_sha256": "d" * 64} for name, key in PLAN.tables.items()
    }
    return {"tables": tables, "run_id": RUN}


def rig(folder: Path, main: dict[str, Rows] | None = None) -> Rig:
    """A run whose export holds version 1 of every table; ``main`` names the tables that already have a committed main snapshot."""
    exports = {name: export_rows(name) for name in PLAN.tables}
    spark = FakeSpark(exports)
    for name, rows in (main or {}).items():
        spark.seed_main(name, rows)
    folder.mkdir(parents=True, exist_ok=True)
    ctx = Context(spark, PLAN, RUN, "publish_fixture", folder, SEALED, None, publish.Faults(), True, True, ACCEPTED)
    return Rig(spark, folder, ctx)


@contextmanager
def with_export(folder: Path) -> Iterator[None]:
    """The export, the Iceberg field reads and the commit of main come from the stand-in. The lineage check of the commit reads Iceberg metadata, which the
    stand-in does not keep, so it passes here; ``run_gold_publish_cases`` (``sibling_candidate_refused``) covers it."""
    manifest = manifest_for()
    with patched(
        verified_export=lambda ctx: (manifest, MANIFEST_SHA, folder / "export"),
        table_fields=lambda ctx, name, snapshot=None: ctx.spark.fields(name, snapshot),
        commit_main=lambda ctx, name, expected, candidate: ctx.spark.commit_main(name, expected, candidate),
        require_descendant=lambda ctx, name, expected, candidate, metadata=None: None,
    ):
        yield


def scan_kinds(scans: Sequence[str]) -> dict[str, int]:
    """How many scans read the export, a branch or a snapshot by ID."""
    return {
        "export": sum(1 for source in scans if source.startswith("export_")),
        "branch": sum(1 for source in scans if ".branch_" in source),
        "snapshot": sum(1 for source in scans if "VERSION AS OF" in source),
    }


def scans_of_unchanged_tables(work: Path) -> Check:
    """Case 1: an unchanged table costs reconcile no scan; a table that a MERGE changed costs it one scan of the new snapshot."""
    checks: Check = {}
    unchanged = {name: export_rows(name) for name in PLAN.tables}
    run = rig(work / "unchanged", main=unchanged)
    with with_export(run.folder):
        candidate_scans = run.scans_during(run.candidates)
        reconcile_scans = run.scans_during(run.reconcile)
    checks["candidates scans each table twice (the export and the branch head by its snapshot ID) when nothing changed"] = scan_kinds(candidate_scans) == {
        "export": 3,
        "branch": 0,
        "snapshot": 3,
    }
    checks["no table changed: the candidate snapshot is the base snapshot"] = not run.spark.merges
    checks["reconcile runs no fingerprint scan for a table candidates already fingerprinted"] = reconcile_scans == []
    checks["reconcile still records every table as equal"] = json.loads((run.folder / "reconcile.json").read_text())["pass"] is True
    changed = rig(work / "changed", main={**unchanged, "fct_visit": export_rows("fct_visit", 0)})
    with with_export(changed.folder):
        changed.candidates()
        scans = changed.scans_during(changed.reconcile)
    checks["one table changed by a MERGE: reconcile scans exactly its new snapshot, once"] = (
        len(scans) == 1 and "VERSION AS OF" in scans[0] and "fct_visit" in scans[0]
    )
    checks["the changed table was merged once"] = changed.spark.merges == ["fct_visit"]
    fresh = rig(work / "fresh")
    with with_export(fresh.folder):
        fresh.candidates()
        scans = fresh.scans_during(fresh.reconcile)
    checks["a new table (no main snapshot) takes an insert into its empty branch, no merge"] = (
        sorted(fresh.spark.inserts) == sorted(PLAN.tables) and fresh.spark.merges == []
    )
    checks["a new table's insert writes a snapshot, so reconcile scans each new snapshot once"] = scan_kinds(scans) == {
        "export": 0,
        "branch": 0,
        "snapshot": 3,
    }
    return checks


def planted_mismatch_is_caught(work: Path) -> Check:
    """Case 2: a candidate whose content differs from the export fails reconcile, with or without the reuse."""
    checks: Check = {}
    unchanged = {name: export_rows(name) for name in PLAN.tables}
    run = rig(work / "tamper", main=unchanged)
    with with_export(run.folder):
        run.candidates()
        snapshot = run.spark.tamper("fct_visit", export_rows("fct_visit", 9))
        document = run.record()
        document["tables"]["fct_visit"]["candidate_snapshot_id"] = snapshot
        publish.write_record(run.folder / "candidates.json", document)
        try:
            run.reconcile()
            failed = ""
        except PublishError as error:
            failed = str(error)
    checks["a candidate snapshot that differs from the export fails reconcile"] = "differs from the export" in failed
    record = json.loads((run.folder / "reconcile.json").read_text())
    checks["the reconcile record is not a pass and names the table"] = record["pass"] is False and record["tables"]["fct_visit"]["equal"] is False
    checks["the untouched tables still reconcile equal"] = all(record["tables"][name]["equal"] for name in ("dim_site", "bridge_pair"))
    other = rig(work / "tamper_rows", main=unchanged)
    with with_export(other.folder):
        other.candidates()
        document = other.record()
        document["tables"]["dim_site"]["rows"] = 99
        publish.write_record(other.folder / "candidates.json", document)
        other.reconcile()
    checks["the manifest row count, not the record's, decides the row check"] = json.loads((other.folder / "reconcile.json").read_text())["pass"] is True
    return checks


def old_fingerprint_version_is_not_reused(work: Path) -> Check:
    """Case 4: a candidates.json of fingerprint version 1 is not used by reconcile, and a candidates rerun fingerprints its tables again."""
    checks: Check = {}
    unchanged = {name: export_rows(name) for name in PLAN.tables}
    run = rig(work / "version", main=unchanged)
    with with_export(run.folder):
        run.candidates()
        checks["candidates.json records the fingerprint version"] = (
            run.record().get("fingerprint_version") == getattr(publish, "FINGERPRINT_VERSION", None) == 4
        )
        document = run.record()
        document["fingerprint_version"] = 1
        publish.write_record(run.folder / "candidates.json", document)
        try:
            run.reconcile()
            refused = ""
        except PublishError as error:
            refused = str(error)
        checks["reconcile refuses a candidates.json of fingerprint version 1"] = "fingerprint version" in refused
        run.ctx.faults = publish.Faults(points=frozenset({"candidates:planned"}))
        with contextlib.suppress(publish.InjectedFault):
            run.candidates()
        run.ctx.faults = publish.Faults()
        checks["a rerun stopped after its plan holds none of the version 1 table entries"] = (
            run.record()["tables"] == {} and run.record()["fingerprint_version"] == 4
        )
        document = run.record()
        document["fingerprint_version"] = 1
        publish.write_record(run.folder / "candidates.json", document)
        again = run.scans_during(run.candidates)
        checks["a candidates rerun over version 1 fingerprints every table again"] = scan_kinds(again) == {"export": 3, "branch": 0, "snapshot": 3}
        checks["the rewritten record is version 4"] = run.record().get("fingerprint_version") == 4
        checks["reconcile passes on the rewritten record without a scan"] = run.scans_during(run.reconcile) == []
        retry = run.scans_during(run.candidates)
        checks["a candidates retry on version 4 creates no merge and no second snapshot"] = not run.spark.merges and scan_kinds(retry)["export"] == 3
    return checks


def reconcile_reuse_names_the_snapshot(work: Path) -> Check:
    """The reuse is by snapshot ID: a record whose candidate snapshot is not the one candidates fingerprinted gets one scan of that snapshot."""
    checks: Check = {}
    unchanged = {name: export_rows(name) for name in PLAN.tables}
    run = rig(work / "by_id", main=unchanged)
    with with_export(run.folder):
        run.candidates()
        later = run.spark.tamper("dim_site", export_rows("dim_site"))
        document = run.record()
        document["tables"]["dim_site"]["candidate_snapshot_id"] = later
        publish.write_record(run.folder / "candidates.json", document)
        scans = run.scans_during(run.reconcile)
    checks["a candidate snapshot that candidates did not fingerprint is scanned once by its ID"] = len(scans) == 1 and f"VERSION AS OF {later}" in scans[0]
    return checks


def formula_text() -> Check:
    """Case 3, part 1: the fingerprint names one boolean null flag per column inside the same hash call and keeps no string mask."""
    sql = publish.fingerprint_sql([["a", "string"], ["b", "string"], ["c", "string"]], "t")
    return {
        "the fingerprint version constant is 4": getattr(publish, "FINGERPRINT_VERSION", None) == 4,
        "the formula builds no string mask": "concat_ws" not in sql,
        "the formula carries one isnull flag per column": sql.count("isnull(") == 3,
        "the flags sit in the same xxhash64 call as the columns": re.search(r"xxhash64\(`a`, `b`, `c`, isnull\(`a`\), isnull\(`b`\), isnull\(`c`\)\)", sql)
        is not None,
    }


SILVER = ("stg_a", "stg_b", "int_c", "int_d", "int_e", "int_f", "int_g")
PIN_RUN = "gold_00000002"
SOURCE_RUN = "silver_00000001"
SILVER_PLAN = Plan(
    tables={name: ("k",) for name in SILVER},
    namespaces={"publish_fixture": "silver_e2e", "real": "silver"},
    branch_prefix="publish_",
    runs_table="publish_runs",
    backup_prefix=None,
    retain_sets=2,
    expire_after_days=7,
    orphan_after_days=7,
)


def node(unique_id: str, kind: str, path: str, parents: Sequence[str] = ()) -> tuple[str, dict[str, Any]]:
    return unique_id, {"name": unique_id.split(".")[-1], "resource_type": kind, "original_file_path": path, "depends_on": {"nodes": list(parents)}}


def small_manifest() -> dict[str, Any]:
    """A dbt manifest of seven silver models, two gold models, a seed and tests in each place a gold node can sit.

    Gold reads stg_a (model), int_c (a test of the gold model's YAML) and int_d (a singular test that also reads a gold model). int_e and int_f are silver
    models that gold does not read: a silver suite names int_e and the gold contract's reconcile reads int_f. Silver tests alone read stg_b and int_g."""
    nodes = dict(
        [
            *(node(f"model.hai.{name}", "model", f"models/silver/x/{name}.sql") for name in SILVER),
            node("model.hai.fct_one", "model", "models/gold/facts/fct_one.sql", ["model.hai.stg_a", "seed.hai.codes"]),
            node("model.hai.dim_two", "model", "models/gold/dimensions/dim_two.sql", ["model.hai.fct_one"]),
            node("seed.hai.codes", "seed", "seeds/codes.csv"),
            node("test.hai.gold_yaml_test", "test", "models/gold/facts/_facts.yml", ["model.hai.fct_one", "model.hai.int_c"]),
            node("test.hai.singular_gold", "test", "tests/assert_gold.sql", ["model.hai.dim_two", "model.hai.int_d"]),
            node("test.hai.silver_only", "test", "models/silver/x/_x.yml", ["model.hai.stg_b", "model.hai.int_g"]),
        ]
    )
    return {"nodes": nodes, "sources": {}}


def write_suites(root: Path, silver_tables: Sequence[str], gold_tables: Sequence[str]) -> Path:
    """The suite files that ``gold_inputs.SUITE_FILES`` names: the tables in the first file of each folder and an empty suite in the others."""
    from scripts.lakehouse import gold_inputs

    for folder, tables in (("suites", silver_tables), ("gold", gold_tables)):
        (root / folder).mkdir(parents=True, exist_ok=True)
        for index, name in enumerate(gold_inputs.SUITE_FILES[folder]):
            expectations = [
                {"id": f"{table}.{n}", "table": table, "type": "ExpectTableRowCountToBeBetween", "kwargs": {}, "severity": "fail"}
                for n, table in enumerate(tables if index == 0 else ())
            ]
            (root / folder / name).write_text(json.dumps({"name": name.removesuffix(".json"), "expectations": expectations}))
    return root


def write_contract(path: Path, silver_model: str) -> Path:
    path.write_text(json.dumps({"facts": {"fct_one": {"silver_model": silver_model}}, "dimensions_and_bridges": {"dim_two": {"grain": "x"}}}))
    return path


def gold_inputs_module() -> Any:
    """The module of change 3, or None while the checkout lacks it."""
    try:
        from scripts.lakehouse import gold_inputs
    except ImportError:
        return None
    return gold_inputs


def derived_in(work: Path, silver_suite: Sequence[str] = ("int_e",), reconcile: str = "int_f") -> dict[str, Any] | None:
    """The derived inputs of the small project: dbt parents stg_a, int_c, int_d; suite tables int_e (silver suite) and fct_one (gold suite); reconcile int_f."""
    inputs = gold_inputs_module()
    if inputs is None:
        return None
    suites = write_suites(work / "suites_root", silver_suite, ["fct_one", "dim_two"])
    contract = write_contract(work / "gold_contract.json", reconcile)
    return dict(inputs.derive(small_manifest(), suites, contract))


def derived_list_follows_the_project(work: Path) -> Check:
    """Change 3: the list is the silver parents of gold nodes, the tables of the cross pass's suites and the silver models the reconcile reads."""
    derived = derived_in(work)
    if derived is None:
        return {"the module scripts.lakehouse.gold_inputs exists": False}
    return {
        "the silver parents of gold models, gold tests and singular tests that read a gold model": derived["dbt_parents"] == ["int_c", "int_d", "stg_a"],
        "a silver model that only a silver test reads is not in the list": not {"stg_b", "int_g"} & set(derived["tables"]),
        "the tables of the cross pass's suites that are silver models": derived["suite_tables"] == ["int_e"],
        "the silver models that the gold reconcile reads": derived["reconcile_models"] == ["int_f"],
        "the list is the sorted union of the three": derived["tables"] == ["int_c", "int_d", "int_e", "int_f", "stg_a"],
    }


def build_refuses_gold_reading_an_unextracted_table(work: Path) -> Check:
    """Change 3: a gold model that reads a silver table that was not extracted fails the gold build, by name; the control passes."""
    inputs = gold_inputs_module()
    if inputs is None:
        return {"the module scripts.lakehouse.gold_inputs exists": False}
    suites = write_suites(work / "suites_root", ["int_e"], ["fct_one"])
    contract = write_contract(work / "gold_contract.json", "int_f")
    everything = ["int_c", "int_d", "int_e", "int_f", "stg_a"]

    def problem(extracted: Sequence[str], manifest: dict[str, Any] | None = None) -> str:
        try:
            inputs.check_build(manifest or small_manifest(), extracted, suites, contract)
        except inputs.GoldInputsError as error:
            return str(error)
        return ""

    gold_read = small_manifest()
    gold_read["nodes"]["model.hai.dim_two"]["depends_on"]["nodes"].append("model.hai.int_g")
    return {
        "control: every table gold reads is extracted": problem(everything) == "",
        "a gold model reads int_g, which was not extracted: the build fails and names it": "int_g" in problem(everything, gold_read),
        "a missing table of the dbt parents fails and names it": "stg_a" in problem([name for name in everything if name != "stg_a"]),
        "a gold test of a YAML file that reads an unextracted table fails": "int_c" in problem([name for name in everything if name != "int_c"]),
        "a silver suite expectation that names an unextracted table fails the build, not only validate": "int_e"
        in problem([name for name in everything if name != "int_e"]),
        "the gold reconcile's silver model that was not extracted fails": "int_f" in problem([name for name in everything if name != "int_f"]),
        "extra extracted tables are allowed": problem([*everything, "stg_b"]) == "",
    }


def derivation_refuses_unknown_tables(work: Path) -> Check:
    """A suite or reconcile entry that names neither a silver model nor a gold table is refused, so a typo does not shrink the list."""
    inputs = gold_inputs_module()
    if inputs is None:
        return {"the module scripts.lakehouse.gold_inputs exists": False}
    checks: Check = {}
    for label, silver_suite, reconcile in (("suite", ["int_typo"], "int_f"), ("reconcile", ["int_e"], "int_typo")):
        suites = write_suites(work / f"suites_{label}", silver_suite, ["fct_one"])
        contract = write_contract(work / f"contract_{label}.json", reconcile)
        try:
            inputs.derive(small_manifest(), suites, contract)
            refused = ""
        except inputs.GoldInputsError as error:
            refused = str(error)
        checks[f"a {label} entry that names an unknown table is refused by name"] = "int_typo" in refused
    return checks


class FakeFrame:
    """The Spark frame of one snapshot read: ``write.mode(...).parquet(path)`` leaves one file."""

    def __init__(self, table: str, log: list[str]) -> None:
        self.table = table
        self.log = log
        self.write = self

    def mode(self, name: str) -> FakeFrame:
        return self

    def parquet(self, path: str) -> None:
        self.log.append(self.table)
        Path(path).mkdir(parents=True)
        (Path(path) / "part-00000.parquet").write_bytes(f"rows of {self.table}".encode())


class ExtractSpark:
    def __init__(self) -> None:
        self.read: list[str] = []

    def sql(self, text: str) -> FakeFrame:
        return FakeFrame(text.split(" version as of ")[0].split()[-1].rsplit(".", 1)[-1], self.read)


class FakeConnection:
    def __init__(self) -> None:
        self.imported: list[str] = []

    def execute(self, sql: str, parameters: Sequence[Any] = ()) -> None:
        self.imported.append(sql.split('main."')[1].split('"')[0])


def extraction(work: Path, tables: Sequence[str]) -> tuple[dict[str, Any], Path, list[str], str, str]:
    """Run the real extract on a stand-in session; returns its manifest, the run folder, the tables read, and the pin's digest and text."""
    from orchestration.pipeline_protocol import source_namespace
    from scripts.lakehouse import silver_input

    folder = work / "run"
    folder.mkdir(parents=True)
    pin = {
        "schema": 1,
        "run_id": PIN_RUN,
        "mode": "publish_fixture",
        "namespace": source_namespace("silver", "publish_fixture"),
        "source_run_id": SOURCE_RUN,
        "snapshot_set": {name: 5000 + index for index, name in enumerate(SILVER)},
    }
    pin_sha = publish.write_record(folder / "silver_pins.json", pin)
    spark = ExtractSpark()
    ctx = Context(spark, SILVER_PLAN, PIN_RUN, "publish_fixture", folder / "publish", "", needs_sealed=False)
    silver_input.extract(ctx, folder, pin_sha, tables)
    return json.loads((folder / "silver_input/manifest.json").read_text()), folder, spark.read, pin_sha, (folder / "silver_pins.json").read_text()


def extract_reads_only_the_derived_tables(work: Path) -> Check:
    """Change 3: the extract reads exactly the derived list, and the pin record still names the whole silver snapshot set and is not rewritten."""
    wanted = ["int_c", "int_e", "stg_a"]
    manifest, folder, read, pin_sha, pin_text = extraction(work, wanted)
    pin = json.loads(pin_text)
    files = sorted({name.split("/")[0] for name in manifest["files"]})
    return {
        "the extract reads exactly the derived tables": sorted(read) == wanted,
        "the extract manifest lists those tables as extracted": manifest.get("extracted") == wanted,
        "the extract wrote files for those tables only": files == wanted,
        "the extract manifest still names the whole snapshot set of the pin": manifest["snapshot_set"] == pin["snapshot_set"]
        and len(manifest["snapshot_set"]) == len(SILVER),
        "the manifest names the digest of the unchanged pin record": manifest["pins_sha256"] == pin_sha,
        "the pin record is byte for byte as it was": publish.sha256_file(folder / "silver_pins.json") == pin_sha,
    }


def extract_refuses_a_table_outside_the_pin(work: Path) -> Check:
    """A list that names a table the pin does not hold is refused before any table is read."""
    try:
        extraction(work, ["int_c", "int_typo"])
        refused = ""
    except Exception as error:
        refused = str(error)
    return {"a table outside the pinned snapshot set is refused by name": "int_typo" in refused}


def import_takes_the_extracted_tables(work: Path) -> Check:
    """Change 3: import_silver imports exactly the extracted tables and refuses a file of another table."""
    from orchestration.pipeline_protocol import PipelineError, digest_file
    from scripts.lakehouse import pipeline_build

    wanted = ["int_c", "int_e", "stg_a"]
    manifest, folder, _, pin_sha, _ = extraction(work, wanted)
    expected = publish.sha256_file(folder / "silver_input/manifest.json")
    connection = FakeConnection()
    pipeline_build.import_silver(folder, expected, pin_sha, PIN_RUN, connection)
    checks: Check = {"the import creates exactly the extracted tables": sorted(connection.imported) == wanted}
    other = work / "other"
    other.mkdir()
    shutil_copytree(folder, other / "run")
    stray = other / "run/silver_input/int_d"
    stray.mkdir()
    (stray / "part-00000.parquet").write_bytes(b"x")
    document = json.loads((other / "run/silver_input/manifest.json").read_text())
    document["files"]["int_d/part-00000.parquet"] = digest_file(stray / "part-00000.parquet")
    (other / "run/silver_input/manifest.json").chmod(0o644)
    publish.write_record(other / "run/silver_input/manifest.json", document)
    try:
        pipeline_build.import_silver(other / "run", publish.sha256_file(other / "run/silver_input/manifest.json"), pin_sha, PIN_RUN, FakeConnection())
        refused = ""
    except PipelineError as error:
        refused = str(error)
    checks["a file of a table the manifest does not list as extracted is refused"] = "unexpected file" in refused
    return checks


def branch_moves_during_the_scan(work: Path) -> Check:
    """Another writer moves the run's branch from snapshot A to B during the candidates scan and back to A before the second head lookup: the fingerprint that
    candidates records belongs to the snapshot it names."""
    checks: Check = {}
    unchanged = {name: export_rows(name) for name in PLAN.tables}
    run = rig(work / "moving", main=unchanged)
    table = run.spark.tables["fct_visit"]
    table.refs[BRANCH] = run.spark.snapshot(table, export_rows("fct_visit", 9))
    original = table.refs[BRANCH]
    moved = run.spark.snapshot(table, export_rows("fct_visit"))

    def hook(source: str) -> Callable[[], None] | None:
        if "fct_visit" not in source or source.startswith("export_"):
            return None
        table.refs[BRANCH] = moved

        def restore() -> None:
            table.refs[BRANCH] = original

        return restore

    run.spark.on_scan = hook
    with with_export(run.folder):
        run.candidates()
        run.spark.on_scan = None
        checks["the branch started at snapshot A, whose rows differ from the export, so candidates merged it"] = run.spark.merges == ["fct_visit"]
        entries = run.record()["tables"]
        snapshots = {name: run.spark.tables[name].snapshots for name in PLAN.tables}
        checks["every recorded snapshot fingerprint is the fingerprint of the snapshot it names"] = all(
            entry["fingerprinted_snapshot_id"] is None
            or (entry["snapshot_rows"], entry["snapshot_fingerprint"]) == content_fingerprint(snapshots[name][entry["fingerprinted_snapshot_id"]])
            for name, entry in entries.items()
        )
        checks["the candidate snapshot of the moved table holds the export's rows"] = snapshots["fct_visit"][
            entries["fct_visit"]["candidate_snapshot_id"]
        ] == export_rows("fct_visit")
        checks["the candidate snapshot is not the snapshot A that the scan did not show"] = entries["fct_visit"]["candidate_snapshot_id"] != original
        reconciled = run.reconcile()
    checks["reconcile passes on the merged candidate"] = reconciled["step"] == "reconcile"
    checks["no table's candidate snapshot differs from the export"] = all(
        snapshots[name][entry["candidate_snapshot_id"]] == export_rows(name) for name, entry in entries.items()
    )
    later = rig(work / "moved_after_scan", main=unchanged)
    after = later.spark.tables["fct_visit"]
    other = later.spark.snapshot(after, export_rows("fct_visit", 9))

    def move_after(source: str) -> Callable[[], None] | None:
        if "fct_visit" not in source or source.startswith("export_"):
            return None

        def move() -> None:
            after.refs[BRANCH] = other

        return move

    later.spark.on_scan = move_after
    with with_export(later.folder):
        later.candidates()
        later.spark.on_scan = None
        entry = later.record()["tables"]["fct_visit"]
        checks["a branch that another writer moved after the scan: the record names the new head and holds no fingerprint of it"] = (
            entry["candidate_snapshot_id"] == other and entry["fingerprinted_snapshot_id"] is None
        )
        try:
            later.reconcile()
            failed = ""
        except PublishError as error:
            failed = str(error)
    checks["the new head's rows differ from the export, so reconcile fails and names the table"] = "fct_visit" in failed and "differs from the export" in failed
    return checks


def candidates_rerun_keeps_the_entries(work: Path) -> Check:
    """A candidates rerun over a branch that no one moved writes the table entries of the run before it: a table that the first run merged keeps its entry."""
    checks: Check = {}
    unchanged = {name: export_rows(name) for name in PLAN.tables}
    run = rig(work / "rerun_entries", main={**unchanged, "fct_visit": export_rows("fct_visit", 0)})
    with with_export(run.folder):
        run.candidates()
        first = run.record()["tables"]
        merges = list(run.spark.merges)
        ids_first = {name: sorted(table.snapshots) for name, table in run.spark.tables.items()}
        run.candidates()
        second = run.record()["tables"]
        checks["the first run merged the changed table and fingerprinted the others by ID"] = (
            merges == ["fct_visit"]
            and first["fct_visit"]["fingerprinted_snapshot_id"] is None
            and first["dim_site"]["fingerprinted_snapshot_id"] == first["dim_site"]["candidate_snapshot_id"]
        )
        checks["a rerun writes the same entries for every table"] = second == first
        checks["a rerun merges nothing and creates no snapshot"] = (
            run.spark.merges == merges and {name: sorted(table.snapshots) for name, table in run.spark.tables.items()} == ids_first
        )
        scans = run.scans_during(run.reconcile)
    checks["reconcile scans only the snapshot that the MERGE wrote"] = len(scans) == 1 and "fct_visit" in scans[0] and "VERSION AS OF" in scans[0]
    return checks


def old_schema(table: FakeTable, rows: Rows, fields: dict[int, tuple[str, str]]) -> int:
    """A snapshot that was written with another schema than the table's current one."""
    snapshot = max(table.snapshots, default=2000) + 1
    table.snapshots[snapshot] = rows
    table.schemas[snapshot] = fields
    return snapshot


NO_V = {1: ("k", "bigint")}


def column_added_after_the_snapshot(work: Path) -> Check:
    """The branch snapshot predates a column that the export adds: a non-null column is merged into a snapshot that holds it; a column that is null in every row
    leaves no snapshot that holds it, so candidates refuses the table by name; a rerun and reconcile see the same."""
    checks: Check = {}
    unchanged = {name: export_rows(name) for name in PLAN.tables}
    run = rig(work / "added", main=unchanged)
    table = run.spark.tables["dim_site"]
    old = table.refs["main"] = old_schema(table, tuple((index, None) for index in range(3)), NO_V)
    with with_export(run.folder):
        scans = run.scans_during(run.candidates)
        entry = run.record()["tables"]["dim_site"]
        checks["the old snapshot is merged, not scanned: no scan names it"] = not any(f"dim_site VERSION AS OF {old}" in source for source in scans)
        checks["a non-null added column: the merge wrote a snapshot with the current schema and no fingerprint is recorded for it"] = (
            run.spark.merges == ["dim_site"]
            and entry["candidate_snapshot_id"] != table.refs["main"]
            and entry["candidate_snapshot_id"] not in table.schemas
            and entry["fingerprinted_snapshot_id"] is None
        )
        ids = {name: sorted(t.snapshots) for name, t in run.spark.tables.items()}
        run.candidates()
        checks["a rerun creates no snapshot and writes the same entry"] = {name: sorted(t.snapshots) for name, t in run.spark.tables.items()} == ids and (
            run.record()["tables"]["dim_site"] == entry
        )
        scans = run.scans_during(run.reconcile)
        checks["reconcile reads the merged snapshot by its ID, once"] = len(scans) == 1 and f"VERSION AS OF {entry['candidate_snapshot_id']}" in scans[0]
    nulls = rig(work / "all_null", main=unchanged)
    nulls.spark.exports["dim_site"] = tuple((index, None) for index in range(3))
    table = nulls.spark.tables["dim_site"]
    table.refs["main"] = old_schema(table, tuple((index, None) for index in range(3)), NO_V)
    nulls_main = {name: nulls.spark.tables[name].refs.get("main") for name in PLAN.tables}
    with with_export(nulls.folder):
        try:
            nulls.candidates()
            refused = ""
        except PublishError as error:
            refused = str(error)
        checks["a column that is null in every row: candidates refuses, names the table and the column and says that no snapshot holds it"] = (
            "dim_site" in refused and "`v`" in refused and "no snapshot" in refused
        )
        checks["the refused run's record is not complete and main did not move"] = (
            nulls.record()["complete"] is False and {name: nulls.spark.tables[name].refs.get("main") for name in nulls_main} == nulls_main
        )
    return checks


def reconcile_refuses_an_older_schema(work: Path) -> Check:
    """A candidate snapshot that was written before a column of the export: candidates refuses a branch that another writer moved there after the scan, and
    reconcile refuses a record that names one, each by table, instead of an unresolved column. A cache hit runs no scan and reads two schemas for each table."""
    checks: Check = {}
    unchanged = {name: export_rows(name) for name in PLAN.tables}
    later = rig(work / "moved_older", main=unchanged)
    table = later.spark.tables["dim_site"]
    older = old_schema(table, export_rows("dim_site", 5), NO_V)

    def move_after(source: str) -> Callable[[], None] | None:
        if "dim_site" not in source or source.startswith("export_"):
            return None

        def move() -> None:
            table.refs[BRANCH] = older

        return move

    later.spark.on_scan = move_after
    with with_export(later.folder):
        try:
            later.candidates()
            refused = ""
        except PublishError as error:
            refused = str(error)
        later.spark.on_scan = None
    checks["a branch moved to an older-schema snapshot after the scan: candidates refuses and names the table and the snapshot"] = (
        "dim_site" in refused and str(older) in refused and "before" in refused
    )
    fresh = rig(work / "record_older")
    with with_export(fresh.folder):
        fresh.candidates()
        document = fresh.record()
        table = fresh.spark.tables["dim_site"]
        document["tables"]["dim_site"]["candidate_snapshot_id"] = old_schema(table, export_rows("dim_site"), NO_V)
        publish.write_record(fresh.folder / "candidates.json", document)
        try:
            fresh.reconcile()
            failed = ""
        except (PublishError, AssertionError) as error:
            failed = f"{type(error).__name__}: {error}"
    checks["reconcile of a record that names an older-schema snapshot refuses by table"] = (
        failed.startswith("PublishError") and "dim_site" in failed and "before" in failed
    )
    cached = rig(work / "cached", main=unchanged)
    with with_export(cached.folder):
        cached.candidates()
        calls: list[int | None] = []

        cached.spark.field_reads = calls
        scans = cached.scans_during(cached.reconcile)
    wanted = [read for entry in cached.record()["tables"].values() for read in (None, entry["candidate_snapshot_id"])]
    checks["reconcile of cached fingerprints runs no scan and reads the live and the candidate's schema of each table once"] = (
        scans == [] and bool(wanted) and sorted(map(str, calls)) == sorted(map(str, wanted))
    )
    return checks


class JavaType:
    """The part of an Iceberg ``Type`` that ``canonical_type`` reads: a primitive, or a struct, list or map with child IDs and nullability."""

    def __init__(
        self, kind: str, text: str = "", fields: Sequence[Any] = (), ids: Sequence[int] = (), required: bool = False, inner: Sequence[Any] = ()
    ) -> None:
        self.kind, self.text, self.field_list, self.ids, self.required, self.inner = kind, text, fields, ids, required, inner

    def isPrimitiveType(self) -> bool:
        return self.kind == "primitive"

    def toString(self) -> str:
        return self.text

    def typeId(self) -> Any:
        return SimpleNamespace(name=lambda: self.kind.upper())

    def asStructType(self) -> Any:
        return SimpleNamespace(fields=lambda: self.field_list)

    def asListType(self) -> Any:
        return SimpleNamespace(elementId=lambda: self.ids[0], isElementRequired=lambda: self.required, elementType=lambda: self.inner[0])

    def asMapType(self) -> Any:
        return SimpleNamespace(
            keyId=lambda: self.ids[0],
            valueId=lambda: self.ids[1],
            isValueRequired=lambda: self.required,
            keyType=lambda: self.inner[0],
            valueType=lambda: self.inner[1],
        )


def java_field(field_id: int, name: str, kind: JavaType, required: bool = False, doc: str | None = None) -> Any:
    return SimpleNamespace(fieldId=lambda: field_id, name=lambda: name, type=lambda: kind, isRequired=lambda: required, doc=lambda: doc)


def nested_types_are_compared_structurally(work: Path) -> Check:
    """Two schemas whose nested types print alike still differ when a child ID, a child name or a nullability differs; a comment alone does not differ."""
    checks: Check = {}
    text = JavaType("primitive", "string")
    number = JavaType("primitive", "long")
    base = JavaType("struct", fields=[java_field(10, "a", text), java_field(11, "b", number)])
    comment = JavaType("struct", fields=[java_field(10, "a", text, doc="note"), java_field(11, "b", number)])
    renamed = JavaType("struct", fields=[java_field(10, "a2", text), java_field(11, "b", number)])
    renumbered = JavaType("struct", fields=[java_field(12, "a", text), java_field(11, "b", number)])
    required = JavaType("struct", fields=[java_field(10, "a", text, required=True), java_field(11, "b", number)])
    canon = publish.canonical_type
    checks["a comment on a struct child does not change the type"] = canon(base) == canon(comment)
    checks["a renamed struct child changes the type"] = canon(base) != canon(renamed)
    checks["a struct child with another field ID changes the type"] = canon(base) != canon(renumbered)
    checks["a struct child that became required changes the type"] = canon(base) != canon(required)
    listing = JavaType("list", "list<string>", ids=[20], inner=[text])
    checks["a list with another element ID prints alike and differs"] = canon(listing) != canon(JavaType("list", "list<string>", ids=[21], inner=[text]))
    checks["a list whose element became required differs"] = canon(listing) != canon(JavaType("list", "list<string>", ids=[20], required=True, inner=[text]))
    mapping = JavaType("map", "map<string, long>", ids=[30, 31], inner=[text, number])
    checks["a map with another value ID differs"] = canon(mapping) != canon(JavaType("map", "map<string, long>", ids=[30, 32], inner=[text, number]))
    checks["a map whose value became required differs"] = canon(mapping) != canon(
        JavaType("map", "map<string, long>", ids=[30, 31], required=True, inner=[text, number])
    )
    checks["equal nested types are equal"] = canon(mapping) == canon(JavaType("map", "map<string, long>", ids=[30, 31], inner=[text, number]))
    return checks


def column_identity_is_checked_by_field_id(work: Path) -> Check:
    """The snapshot holds a name that is not the export's column: a renamed field, a field that replaced a dropped one under the same name and a retyped field
    are each refused by table and column, whatever the rows hold."""
    checks: Check = {}
    unchanged = {name: export_rows(name) for name in PLAN.tables}
    variants = {
        "a renamed field": ({1: ("k", "bigint"), 2: ("old_v", "string")}, "renamed"),
        "a field that replaced a dropped one under the same name": ({1: ("k", "bigint"), 5: ("v", "string")}, "replaced"),
        "a retyped field": ({1: ("k", "bigint"), 2: ("v", "int")}, "type"),
        "a field that replaced a dropped one under a name that differs by case": ({1: ("k", "bigint"), 5: ("V", "string")}, "replaced"),
        "a field renamed by case only": ({1: ("k", "bigint"), 2: ("V", "string")}, "renamed"),
        "two fields whose names match the column by case": ({1: ("k", "bigint"), 5: ("V", "string"), 6: ("v", "string")}, "ambiguous"),
    }
    for index, (label, (fields, word)) in enumerate(variants.items()):
        run = rig(work / f"identity_{index}", main=unchanged)
        table = run.spark.tables["dim_site"]
        table.refs["main"] = old_schema(table, export_rows("dim_site"), fields)
        with with_export(run.folder):
            try:
                run.candidates()
                refused = ""
            except PublishError as error:
                refused = str(error)
        checks[f"{label}: candidates refuses and names the table, the column and the cause"] = "dim_site" in refused and "`v`" in refused and word in refused
        checks[f"{label}: no merge or insert ran"] = run.spark.merges == [] and run.spark.inserts == []
    return checks


def commit_refuses_a_moved_branch(work: Path) -> Check:
    """Only the branch moves after candidates (the record is intact): commit refuses before it moves main of any table. A branch at the candidate goes on."""
    checks: Check = {}
    run = rig(work / "branch_moved")
    with with_export(run.folder):
        run.candidates()
        run.reconcile()
        reconcile_sha = publish.sha256_file(run.folder / "reconcile.json")
        publish.write_record(
            run.folder / "backup.json", {"read_back": True, "reconcile_sha256": reconcile_sha, "run_id": RUN, "name": "backup", "backup_sha256": "e" * 64}
        )
        candidate = run.spark.tables["fct_visit"].refs[BRANCH]
        run.spark.tamper("fct_visit", export_rows("fct_visit", 9))
        record_before = publish.sha256_file(run.folder / "candidates.json")
        try:
            publish.commit_publish(run.ctx)
            refused = ""
        except PublishError as error:
            refused = str(error)
        checks["commit refuses and names the table and the branch head"] = "fct_visit" in refused and "branch head is not the reconciled candidate" in refused
        checks["the candidates record is intact"] = publish.sha256_file(run.folder / "candidates.json") == record_before
        checks["no main commit was issued before the refusal"] = run.spark.main_commits == []
        checks["no table's main moved"] = all("main" not in run.spark.tables[name].refs for name in PLAN.tables)
        run.spark.tables["fct_visit"].refs[BRANCH] = candidate
        try:
            publish.commit_publish(run.ctx)
            reached = False
        except ReachedMainCommit:
            reached = True
    checks["control: a branch at the reconciled candidate passes the checks and reaches the first main commit"] = reached
    return checks


def rewrite_records(run: Rig, candidates_version: int | None, reconcile_version: int | None) -> None:
    """Rewrite the run's records as another fingerprint version wrote them and bind the chain again (reconcile to candidates, backup to reconcile)."""
    folder = run.folder
    document = run.record()
    if candidates_version is not None:
        document["fingerprint_version"] = candidates_version
    candidates_sha = publish.write_record(folder / "candidates.json", document)
    if not (folder / "reconcile.json").is_file():
        return
    reconcile = json.loads((folder / "reconcile.json").read_text())
    reconcile["candidates_sha256"] = candidates_sha
    if reconcile_version is None:
        reconcile.pop("fingerprint_version", None)
    else:
        reconcile["fingerprint_version"] = reconcile_version
    reconcile_sha = publish.write_record(folder / "reconcile.json", reconcile)
    backup = json.loads((folder / "backup.json").read_text())
    backup["reconcile_sha256"] = reconcile_sha
    publish.write_record(folder / "backup.json", backup)


def reconciled_run(work: Path) -> Rig:
    """A run of new tables through candidates, reconcile and a backup record, ready for commit."""
    run = rig(work)
    with with_export(run.folder):
        run.candidates()
        run.reconcile()
    reconcile_sha = publish.sha256_file(run.folder / "reconcile.json")
    publish.write_record(
        run.folder / "backup.json", {"read_back": True, "reconcile_sha256": reconcile_sha, "run_id": RUN, "name": "backup", "backup_sha256": "e" * 64}
    )
    return run


def old_fingerprint_versions_are_regenerated(work: Path) -> Check:
    """A record that the version 2 scan wrote (the branch read by name) is refused at reconcile and regenerated by a candidates rerun; an uncommitted run whose
    records are version 2 stops before any main commit; a committed run keeps its receipt recovery."""
    checks: Check = {}
    unchanged = {name: export_rows(name) for name in PLAN.tables}
    run = rig(work / "reconcile", main=unchanged)
    with with_export(run.folder):
        run.candidates()
        rewrite_records(run, 2, None)
        try:
            run.reconcile()
            refused = ""
        except PublishError as error:
            refused = str(error)
        checks["a version 2 candidates.json is refused at reconcile and the message says to run candidates again"] = (
            "fingerprint version 2" in refused and "run the candidates step again" in refused
        )
        rewrite_records(run, 3, None)
        try:
            run.reconcile()
            refused_three = ""
        except PublishError as error:
            refused_three = str(error)
        checks["a version 3 candidates.json (columns matched by name) is refused at reconcile and the message says to run candidates again"] = (
            "fingerprint version 3" in refused_three and "run the candidates step again" in refused_three
        )
        rewrite_records(run, 2, None)
        run.ctx.faults = publish.Faults(points=frozenset({"candidates:planned"}))
        with contextlib.suppress(publish.InjectedFault):
            run.candidates()
        run.ctx.faults = publish.Faults()
        checks["a version 2 rerun stopped after its plan holds none of the version 2 table entries"] = (
            run.record()["tables"] == {} and run.record()["fingerprint_version"] == 4
        )
        rewrite_records(run, 2, None)
        again = run.scans_during(run.candidates)
        checks["a candidates rerun over version 2 fingerprints every table again"] = scan_kinds(again) == {"export": 3, "branch": 0, "snapshot": 3}
        checks["the rewritten candidates.json is version 4"] = run.record().get("fingerprint_version") == 4
        run.reconcile()
        record = json.loads((run.folder / "reconcile.json").read_text())
        checks["reconcile passes on the regenerated record and writes its version"] = record["pass"] is True and record.get("fingerprint_version") == 4

    def commit_refusal(label: str, candidates_version: int | None, reconcile_version: int | None) -> tuple[str, Rig]:
        ready = reconciled_run(work / label)
        with with_export(ready.folder):
            rewrite_records(ready, candidates_version, reconcile_version)
            try:
                publish.commit_publish(ready.ctx)
                return "", ready
            except PublishError as error:
                return str(error), ready

    for label, candidates_version, reconcile_version in (
        ("reconcile_v3", 4, 3),
        ("reconcile_v2", 4, 2),
        ("reconcile_unversioned", 4, None),
        ("candidates_v3", 3, 4),
        ("candidates_v2", 2, 4),
        ("both_v3", 3, 3),
    ):
        message, ready = commit_refusal(label, candidates_version, reconcile_version)
        checks[f"an uncommitted run with {label}: commit refuses and says to rerun candidates and reconcile"] = (
            "fingerprint version" in message and "rerun" in message and "candidates" in message and "reconcile" in message
        )
        checks[f"an uncommitted run with {label}: no main commit was issued and no main moved"] = ready.spark.main_commits == [] and all(
            "main" not in ready.spark.tables[name].refs for name in PLAN.tables
        )
    current = reconciled_run(work / "current")
    with with_export(current.folder):
        try:
            publish.commit_publish(current.ctx)
            reached = False
        except ReachedMainCommit:
            reached = True
    checks["control: records of the current version reach the first main commit"] = reached

    old = reconciled_run(work / "committed")
    with with_export(old.folder):
        rewrite_records(old, 2, None)
        document = old.record()
        snapshot_set = {name: int(document["tables"][name]["candidate_snapshot_id"]) for name in sorted(PLAN.tables)}
        row = {
            "mode": old.ctx.mode,
            "sealed_sha256": SEALED,
            "export_manifest_sha256": MANIFEST_SHA,
            "backup_name": "backup",
            "backup_sha256": "e" * 64,
            "snapshot_set": snapshot_set,
            "base_run": old.ctx.base_run,
        }
        stubs = {
            "committed_run": lambda ctx: row,
            "ensure_committed_snapshot": lambda ctx, snapshots: {"name": "stub"},
            "mirror_after_commit": lambda ctx: {"status": "skipped"},
        }
        with patched(**stubs):
            result = publish.commit_publish(old.ctx)
    checks["a committed run of version 2 records still recovers: it reports itself committed and issues no main commit"] = (
        result["already_committed"] is True and old.spark.main_commits == []
    )
    receipt = json.loads((old.folder / "commit.json").read_text())
    checks["a committed run of version 2 records restores its missing receipt"] = receipt["state"] == "committed" and receipt["snapshot_set"] == snapshot_set
    return checks


def legacy_manifest_resumes_at_build(work: Path) -> Check:
    """A gold extract accepted before this change (a manifest without ``extracted``, with every pinned table) resumes at build.

    The importer reads the tables the manifest names, under the same digest and pin checks, and the input check counts those tables as extracted."""
    from orchestration.pipeline_protocol import PipelineError
    from scripts.lakehouse import pipeline_build

    checks: Check = {}
    manifest, folder, _, pin_sha, _ = extraction(work, list(SILVER))
    legacy = {key: value for key, value in manifest.items() if key != "extracted"}
    path = folder / "silver_input/manifest.json"
    path.chmod(0o644)
    publish.write_record(path, legacy)
    expected = publish.sha256_file(path)
    connection = FakeConnection()
    pipeline_build.import_silver(folder, expected, pin_sha, PIN_RUN, connection)
    checks["the legacy manifest imports every table that it names"] = sorted(connection.imported) == sorted(SILVER)

    def refusal(action: Callable[[], Any]) -> str:
        try:
            action()
        except PipelineError as error:
            return str(error)
        return ""

    checks["a manifest digest other than the accepted one is refused"] = "differs from its accepted input" in refusal(
        lambda: pipeline_build.import_silver(folder, "0" * 64, pin_sha, PIN_RUN, FakeConnection())
    )
    checks["a pin digest other than the manifest's is refused"] = "differs from its accepted input" in refusal(
        lambda: pipeline_build.import_silver(folder, expected, "0" * 64, PIN_RUN, FakeConnection())
    )
    gap = {**legacy, "files": {name: sha for name, sha in legacy["files"].items() if not name.startswith("int_d/")}}
    path.chmod(0o644)
    publish.write_record(path, gap)
    checks["a legacy manifest that lacks the files of a pinned table is refused by table"] = "int_d" in refusal(
        lambda: pipeline_build.import_silver(folder, publish.sha256_file(path), pin_sha, PIN_RUN, FakeConnection())
    )
    path.chmod(0o644)
    publish.write_record(path, legacy)
    target = folder / "target"
    target.mkdir()
    (target / "manifest.json").write_text(json.dumps(small_manifest()))
    checks["the input check counts every table of a legacy manifest as extracted"] = refusal(lambda: pipeline_build.check_gold_inputs(folder, None, True)) == ""
    path.chmod(0o644)
    publish.write_record(path, {**legacy, "extracted": [name for name in SILVER if name != "stg_a"]})
    checks["control: a current manifest that lacks a table gold reads still fails the input check"] = "stg_a" in refusal(
        lambda: pipeline_build.check_gold_inputs(folder, None, True)
    )
    return checks


def shutil_copytree(source: Path, destination: Path) -> None:
    import shutil

    shutil.copytree(source, destination)


def committed_list_matches_the_project(work: Path) -> Check | None:
    """Change 3: the committed list is what the derivation gives for the real dbt project, suites and contract (needs the pinned dbt; None without it)."""
    inputs = gold_inputs_module()
    if inputs is None:
        return {"the module scripts.lakehouse.gold_inputs exists": False}
    from scripts.lakehouse import gold_inputs_declare as declare
    from scripts.quality import dbt_manifest_labels as labels

    if not labels.DBT.exists():
        return None
    root = labels.ROOT
    manifest = declare.parse_project(root)
    derived = inputs.derive(manifest, root / "data_contracts/great_expectations", root / "data_contracts/lakehouse/gold_contract.json")
    committed = json.loads((root / inputs.CONTRACT).read_text())
    silver = {
        item["name"] for item in manifest["nodes"].values() if item["resource_type"] == "model" and item["original_file_path"].startswith("models/silver/")
    }
    MEASURED["dbt_parents"] = len(derived["dbt_parents"])
    MEASURED["suite_tables"] = len(derived["suite_tables"])
    MEASURED["reconcile_models"] = len(derived["reconcile_models"])
    MEASURED["tables"] = len(derived["tables"])
    MEASURED["silver_models"] = len(silver)
    return {
        "the committed list equals the derivation from the real project": {key: committed.get(key) for key in derived} == derived,
        "the derived list is a strict subset of the silver models": set(derived["tables"]) < silver,
        "the suite folders hold exactly the files that SUITE_FILES names": declare.unlisted_suite_files(root / inputs.SUITES) == [],
        "a gold build over the derived list passes the build check": inputs.check_build(
            manifest, derived["tables"], root / "data_contracts/great_expectations", root / "data_contracts/lakehouse/gold_contract.json"
        )
        is None,
    }


class MaintenanceSpark:
    """The calls of gold maintenance on three tables: their snapshots, the expiry call and the orphan call, with the order they came in."""

    def __init__(self, fail_on: str = "") -> None:
        self.calls: list[str] = []
        self.fail_on = fail_on
        self.catalog = SimpleNamespace(tableExists=lambda fq: True)

    def sql(self, text: str) -> Result:
        if text.startswith("SELECT snapshot_id, committed_at FROM"):
            return Result([(index, datetime(2026, 1, index, tzinfo=UTC)) for index in (1, 2, 3)])
        for kind in ("expire_snapshots", "remove_orphan_files"):
            if f".system.{kind}(" in text:
                table = re.search(r"table => '[\w.]+\.(\w+)'", text)
                self.calls.append(f"{kind} {table[1] if table else '?'}")
                if self.fail_on and self.fail_on in self.calls[-1]:
                    raise RuntimeError("the catalog refused the call")
                return Result([("orphan_1",), ("orphan_2",)] if kind == "remove_orphan_files" else [])
        raise AssertionError(f"unexpected statement {text[:80]!r}")


class BrokenLog(io.StringIO):
    """A standard error whose writes of lines holding ``breaks`` fail as a closed pipe does; every other line is kept."""

    def __init__(self, breaks: str = "") -> None:
        super().__init__()
        self.breaks = breaks

    def write(self, text: str) -> int:
        if self.breaks and self.breaks in text:
            raise BrokenPipeError(32, "Broken pipe")
        return super().write(text)


class StepClock:
    """A clock that moves one second at every reading."""

    def __init__(self) -> None:
        self.now = datetime(2026, 12, 2, 1, 0, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        self.now += timedelta(seconds=1)
        return self.now


def maintenance_run(work: Path, fail_on: str = "", late_tag: bool = False, log_breaks: str = "") -> tuple[MaintenanceSpark, dict[str, Any] | None, str, str]:
    """Maintenance on the three tables, with the catalog reads replaced: returns the session, the result (None when it raised), the error as
    ``<type>: <message>`` and the log. ``log_breaks`` makes each log line that holds it fail as a closed pipe."""
    work.mkdir(parents=True, exist_ok=True)
    spark = MaintenanceSpark(fail_on)
    ctx = Context(spark, PLAN, "gold_00000009", "publish_fixture", work, "", needs_sealed=False)
    runs = [
        {"run_id": f"gold_0000000{index}", "committed_at": f"2026-01-0{index}T12:00:00+00:00", "snapshot_set": {name: index for name in PLAN.tables}}
        for index in (1, 2, 3)
    ]
    log = BrokenLog(log_breaks)
    result: dict[str, Any] | None = None
    error = ""
    refs: dict[str, int] = {"main": 3}
    hooks = maintenance.Hooks(after_plan=lambda: refs.update({"late_tag": 1}) if late_tag else None)
    with (
        mock.patch.object(maintenance, "published_runs", lambda _ctx: runs),
        mock.patch.object(maintenance, "table_exists", lambda _ctx, _name: True),
        mock.patch.object(maintenance, "table_refs", lambda _ctx, _name: dict(refs)),
        contextlib.redirect_stderr(log),
    ):
        try:
            result = maintenance.maintain(
                ctx,
                maintenance.chain_protection("gold_00000009"),
                hooks=hooks,
                now=datetime(2026, 12, 1, tzinfo=UTC),
                orphan_now=datetime(2026, 12, 1, tzinfo=UTC),
                clock=StepClock(),
            )
        except (RuntimeError, OSError, ValueError) as exc:
            error = f"{type(exc).__name__}: {exc}"
    return spark, result, error, log.getvalue()


def maintenance_leaves_timing_lines(work: Path) -> Check:
    spark, result, _, log = maintenance_run(work)
    timing = (result or {}).get("timing", [])
    tables = list(PLAN.tables) + [PLAN.runs_table]
    expected_steps = [("plan", "all")] + [(step, table) for table in tables for step in ("recheck", "expire")] + [("orphans", table) for table in tables]
    lines = [line for line in log.splitlines() if line.startswith("gold maintenance: ")]
    return {
        "the record lists the plan, each table's recheck and expiry, then each table's orphan removal, in order": [(e["step"], e["table"]) for e in timing]
        == expected_steps,
        "each entry has a start, an end after it and the seconds between them": bool(timing)
        and all(
            e["started_at"] < e["ended_at"]
            and e["seconds"] == (datetime.fromisoformat(e["ended_at"]) - datetime.fromisoformat(e["started_at"])).total_seconds()
            for e in timing
        ),
        "every entry has a start line before its end line in the log": bool(timing)
        and all(
            any(line.startswith(f"gold maintenance: {e['step']} {e['table']} start {e['started_at']}") for line in lines)
            and any(line.startswith(f"gold maintenance: {e['step']} {e['table']} end {e['ended_at']}") for line in lines)
            and lines.index(next(x for x in lines if x.startswith(f"gold maintenance: {e['step']} {e['table']} start")))
            < lines.index(next(x for x in lines if x.startswith(f"gold maintenance: {e['step']} {e['table']} end")))
            for e in timing
        ),
        "the expiry and orphan entries count what they did": [e["count"] for e in timing if e["step"] == "expire"] == [1, 1, 1, 2]
        and [e["count"] for e in timing if e["step"] == "orphans"] == [2, 2, 2, 2],
        "the seconds of each step are summed in the result": (result or {}).get("timing_seconds", {}).get("expire") == 4.0
        and (result or {}).get("timing_seconds", {}).get("orphans") == 4.0,
        "what is expired and removed is unchanged": (result or {}).get("expired") == {"fct_visit": 1, "dim_site": 1, "bridge_pair": 1, "publish_runs": 2}
        and (result or {}).get("orphans_removed") == {name: 2 for name in tables}
        and spark.calls == [f"expire_snapshots {name}" for name in tables] + [f"remove_orphan_files {name}" for name in tables],
    }


def maintenance_still_rechecks_before_each_expiry(work: Path) -> Check:
    spark, result, _, _ = maintenance_run(work, late_tag=True)
    return {
        "a tag made after the plan keeps its snapshot: nothing of snapshot 1 is expired": (result or {}).get("expired")
        == {"fct_visit": 0, "dim_site": 0, "bridge_pair": 0, "publish_runs": 1}
        and not any(call.startswith("expire_snapshots") and not call.endswith("publish_runs") for call in spark.calls),
        "the recheck of each table is timed": [e["step"] for e in (result or {}).get("timing", [])].count("recheck") == 4,
    }


def maintenance_names_the_step_that_failed(work: Path) -> Check:
    spark, result, error, log = maintenance_run(work, fail_on="remove_orphan_files dim_site")
    return {
        "the failure reaches the caller": result is None and error == "RuntimeError: the catalog refused the call",
        "the failed step has a start line and an end line that says it failed": "gold maintenance: orphans dim_site start " in log
        and "gold maintenance: orphans dim_site end " in log
        and "failed" in next((line for line in log.splitlines() if line.startswith("gold maintenance: orphans dim_site end ")), ""),
        "the steps after it did not start": "orphans bridge_pair" not in log,
        "the steps before it have both lines": "gold maintenance: orphans fct_visit end " in log and "gold maintenance: expire bridge_pair end " in log,
    }


def maintenance_runs_when_its_log_breaks(work: Path) -> Check:
    """The timing lines are evidence only: a log that cannot be written never stops a step and never replaces the step's own error."""
    tables = list(PLAN.tables) + [PLAN.runs_table]
    every_call = [f"expire_snapshots {name}" for name in tables] + [f"remove_orphan_files {name}" for name in tables]
    start_spark, start_result, start_error, _ = maintenance_run(work / "start", log_breaks=" start ")
    every_spark, every_result, every_error, _ = maintenance_run(work / "every", log_breaks="gold maintenance: ")
    end_spark, end_result, end_error, end_log = maintenance_run(work / "end", fail_on="remove_orphan_files dim_site", log_breaks=" end ")
    failed_spark, failed_result, failed_error, _ = maintenance_run(work / "failed", fail_on="expire_snapshots dim_site", log_breaks=" start ")
    MEASURED["maintenance_broken_log"] = {"start": start_error, "every": every_error, "end": end_error, "failed": failed_error}
    return {
        "a start line that cannot be written still runs every step and finishes": start_error == ""
        and start_spark.calls == every_call
        and len((start_result or {}).get("timing", [])) == 13,
        "no log line written at all still runs every step and finishes": every_error == ""
        and every_spark.calls == every_call
        and (every_result or {}).get("orphans_removed") == {name: 2 for name in tables},
        "an end line that cannot be written leaves the catalog error, not the pipe error": end_result is None
        and end_error == "RuntimeError: the catalog refused the call"
        and end_spark.calls[-1] == "remove_orphan_files dim_site"
        and "gold maintenance: orphans dim_site start " in end_log,
        "a failed start line still makes the call, and the call's own error reaches the caller": failed_result is None
        and failed_error == "RuntimeError: the catalog refused the call"
        and failed_spark.calls[-1] == "expire_snapshots dim_site",
    }


MEASURED: dict[str, Any] = {}

EQUALITY_FACTS = ("fct_hcahps_window", "fct_hsa_zip_cases", "fct_timely_effective_care_window", "fct_hai_hospital_window", "fct_hhs_capacity_week")
VALUE_SQL = {
    "VARCHAR": "'v' || i",
    "BIGINT": "i",
    "DOUBLE": "i * 1.5",
    "DATE": "DATE '2026-01-01' + i::INTEGER",
    "BOOLEAN": "i % 2 = 0",
    "VARCHAR[]": "['a' || i, 'b']",
}


def reconcile_module() -> Any:
    """``gold_reconcile`` with a stand-in for ``silver_quality``, whose Great Expectations import only the quality image carries. ``reconcile`` itself, the
    function under test, never calls it."""
    import importlib

    with mock.patch.dict(sys.modules, {"scripts.lakehouse.silver_quality": SimpleNamespace()}):
        sys.modules.pop("scripts.lakehouse.gold_reconcile", None)
        module = importlib.import_module("scripts.lakehouse.gold_reconcile")
    sys.modules.pop("scripts.lakehouse.gold_reconcile", None)
    return module


def equality_build(path: Path, plant: Callable[[Any], None] | None = None) -> dict[str, Any]:
    """A build file with the five facts that had a dbt equality test (four were removed, the HHS one stays) and their silver models, three equal rows
    each, then ``plant`` changes it. Returns the result of the real ``gold_reconcile.reconcile`` over those five facts."""
    import duckdb

    from scripts.lakehouse import gold_checks

    contract = gold_checks.load_contract()
    facts = tuple(fact for fact in contract.facts if fact.name in EQUALITY_FACTS)
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(path))
    for fact in facts:
        silver = ", ".join(f"{gold_checks.ident(column.silver_column)} {column.type}" for column in fact.columns)
        gold = ", ".join(
            [*(f"{gold_checks.ident(column.name)} {column.type}" for column in fact.columns), *(f"{gold_checks.ident(key.name)} VARCHAR" for key in fact.keys)]
        )
        values = ", ".join(VALUE_SQL[column.type] for column in fact.columns)
        keys = "".join(", md5('k' || i)" for _ in fact.keys)
        for table, columns, row in ((fact.silver_model, silver, values), (fact.name, gold, values + keys)):
            connection.execute(gold_checks.build("CREATE TABLE $table ($columns)", table=gold_checks.ident(table), columns=columns))
            connection.execute(gold_checks.build("INSERT INTO $table SELECT $row FROM range(3) AS r(i)", table=gold_checks.ident(table), row=row))
    if plant is not None:
        plant(connection)
    connection.close()
    with mock.patch.object(gold_checks, "load_contract", lambda: replace(contract, facts=facts)):
        return dict(reconcile_module().reconcile(path))


def reconcile_catches_what_the_dbt_equality_tests_caught(work: Path) -> Check:
    """Four dbt equality tests of gold against silver were removed because gold reconcile compares the same rows over the same columns, as a multiset.
    A planted content difference, a duplicated row and a missing row in one fact each still fail the reconcile; equal content passes. The HHS test stays
    for the extra columns that reconcile does not see (``an_extra_hhs_column_is_caught_only_by_the_kept_dbt_test``)."""
    equal = equality_build(work / "equal.duckdb")
    changed = equality_build(
        work / "changed.duckdb", lambda c: c.execute("UPDATE fct_hcahps_window SET hcahps_answer_percent = 'changed' WHERE window_start = DATE '2026-01-02'")
    )
    duplicated = equality_build(work / "duplicated.duckdb", lambda c: c.execute("INSERT INTO fct_hsa_zip_cases SELECT * FROM fct_hsa_zip_cases LIMIT 1"))
    missing = equality_build(work / "missing.duckdb", lambda c: c.execute("DELETE FROM fct_hhs_capacity_week WHERE source_row_number = 2"))
    MEASURED["reconcile_planted"] = {"equal": equal, "changed": changed, "duplicated": duplicated, "missing": missing}

    def problems(result: dict[str, Any]) -> list[str]:
        return [item for items in result["problems"].values() for item in items]

    return {
        "equal content of the five facts reconciles with no problem": equal["facts"] == 5 and problems(equal) == [],
        "a changed value in one fact is a content problem of that fact only": [item.split(":")[0] for item in problems(changed)] == ["fct_hcahps_window"]
        and bool(changed["problems"]["reconcile_content"]),
        "a duplicated row (set-equal, so dbt_utils.equality passed it) fails the rows and the content": any(
            item.startswith("fct_hsa_zip_cases") for item in duplicated["problems"]["reconcile_rows"]
        )
        and any(item.startswith("fct_hsa_zip_cases") for item in duplicated["problems"]["reconcile_content"]),
        "a missing row fails the rows and the content": any(item.startswith("fct_hhs_capacity_week") for item in missing["problems"]["reconcile_rows"])
        and any(item.startswith("fct_hhs_capacity_week") for item in missing["problems"]["reconcile_content"]),
    }


HHS_TEST = "fct_hhs_capacity_week_values_equal_silver"
HHS_MODELS = Path("dbt/models/gold/facts_hospital/_facts_hospital__models.yml")


def hhs_equality_test() -> dict[str, Any] | None:
    """The arguments of the dbt equality test of fct_hhs_capacity_week in the model YAML, or None when the test is not there."""
    import yaml

    document = yaml.safe_load(HHS_MODELS.read_text())
    model: dict[str, Any] = next((item for item in document["models"] if item["name"] == "fct_hhs_capacity_week"), {})
    for test in model.get("data_tests", []):
        found = test.get("dbt_utils.equality") if isinstance(test, dict) else None
        if found and found.get("name") == HHS_TEST:
            return dict(found["arguments"])
    return None


def column_sets_differ(path: Path, gold: str, silver: str, exclude: list[str]) -> bool:
    """The column-set rule of dbt_utils 1.4.1 ``equality`` with ``exclude_columns``, without dbt: the gold columns and the silver columns, each less the
    excluded ones, must be the same set, or the test fails with a compiler error."""
    import duckdb

    connection = duckdb.connect(str(path), read_only=True)
    try:
        names = {
            table: {row[0].lower() for row in connection.execute("SELECT column_name FROM information_schema.columns WHERE table_name = ?", [table]).fetchall()}
            for table in (gold, silver)
        }
    finally:
        connection.close()
    return names[gold] - set(exclude) != names[silver] - set(exclude)


def an_extra_hhs_column_is_caught_only_by_the_kept_dbt_test(work: Path) -> Check:
    """Reconcile compares the contract's columns and does not see a column that gold adds. The dbt equality test of HHS stays for
    that: it compares the column sets of gold and silver less the four surrogate keys."""
    from scripts.lakehouse import gold_checks

    keys = [key.name for fact in gold_checks.load_contract().facts if fact.name == "fct_hhs_capacity_week" for key in fact.keys]
    equal = equality_build(work / "hhs_equal.duckdb")
    extra = equality_build(work / "hhs_extra.duckdb", lambda c: c.execute("ALTER TABLE fct_hhs_capacity_week ADD COLUMN extra_column VARCHAR"))
    arguments = hhs_equality_test()
    MEASURED["hhs_extra_column"] = {"reconcile_problems": extra["problems"], "dbt_test_arguments": arguments}
    exclude = list((arguments or {}).get("exclude_columns", []))
    return {
        "reconcile does not catch an extra gold column (recorded as the gap the dbt test covers)": extra["facts"] == 5 and not any(extra["problems"].values()),
        "the dbt equality test of HHS is in the model YAML against int_hhs_capacity_weeks": arguments is not None
        and arguments.get("compare_model") == "ref('int_hhs_capacity_weeks')",
        "the test lists no compare_columns, so dbt_utils compares the column sets, less exactly the four surrogate keys": arguments is not None
        and "compare_columns" not in arguments
        and sorted(exclude) == sorted(keys)
        and len(keys) == 4,
        "that column-set rule passes equal facts and fails the extra column": not column_sets_differ(
            work / "hhs_equal.duckdb", "fct_hhs_capacity_week", "int_hhs_capacity_weeks", exclude
        )
        and column_sets_differ(work / "hhs_extra.duckdb", "fct_hhs_capacity_week", "int_hhs_capacity_weeks", exclude),
        "the equal build reconciles with no problem": not any(equal["problems"].values()),
    }


CASES: dict[str, Callable[[Path], Check | None]] = {
    "scans_of_unchanged_tables": scans_of_unchanged_tables,
    "planted_mismatch_is_caught": planted_mismatch_is_caught,
    "old_fingerprint_version_is_not_reused": old_fingerprint_version_is_not_reused,
    "reconcile_reuse_names_the_snapshot": reconcile_reuse_names_the_snapshot,
    "formula_text": lambda work: formula_text(),
    "derived_list_follows_the_project": derived_list_follows_the_project,
    "build_refuses_gold_reading_an_unextracted_table": build_refuses_gold_reading_an_unextracted_table,
    "derivation_refuses_unknown_tables": derivation_refuses_unknown_tables,
    "extract_reads_only_the_derived_tables": extract_reads_only_the_derived_tables,
    "extract_refuses_a_table_outside_the_pin": extract_refuses_a_table_outside_the_pin,
    "import_takes_the_extracted_tables": import_takes_the_extracted_tables,
    "committed_list_matches_the_project": committed_list_matches_the_project,
    "branch_moves_during_the_scan": branch_moves_during_the_scan,
    "candidates_rerun_keeps_the_entries": candidates_rerun_keeps_the_entries,
    "column_added_after_the_snapshot": column_added_after_the_snapshot,
    "reconcile_refuses_an_older_schema": reconcile_refuses_an_older_schema,
    "column_identity_is_checked_by_field_id": column_identity_is_checked_by_field_id,
    "nested_types_are_compared_structurally": nested_types_are_compared_structurally,
    "commit_refuses_a_moved_branch": commit_refuses_a_moved_branch,
    "old_fingerprint_versions_are_regenerated": old_fingerprint_versions_are_regenerated,
    "legacy_manifest_resumes_at_build": legacy_manifest_resumes_at_build,
    "maintenance_leaves_timing_lines": maintenance_leaves_timing_lines,
    "maintenance_still_rechecks_before_each_expiry": maintenance_still_rechecks_before_each_expiry,
    "maintenance_names_the_step_that_failed": maintenance_names_the_step_that_failed,
    "reconcile_catches_what_the_dbt_equality_tests_caught": reconcile_catches_what_the_dbt_equality_tests_caught,
    "an_extra_hhs_column_is_caught_only_by_the_kept_dbt_test": an_extra_hhs_column_is_caught_only_by_the_kept_dbt_test,
    "maintenance_runs_when_its_log_breaks": maintenance_runs_when_its_log_breaks,
}


def run_cases(selected: Sequence[str], out: Path) -> int:
    results = []
    with tempfile.TemporaryDirectory(prefix="publish_cuts_") as scratch:
        for name in selected or list(CASES):
            error = ""
            checks: Check | None = {}
            try:
                checks = CASES[name](Path(scratch) / name)
            except Exception as exc:
                checks = {}
                error = f"{type(exc).__name__}: {str(exc)[:300]}\n{traceback.format_exc()[-1200:]}"
            if checks is None:
                status = "not_run"
                checks = {}
                error = "a tool this case needs (pyspark or the pinned dbt) is not installed here: run it where it is"
            else:
                status = "pass" if checks and all(checks.values()) and not error else "fail"
            results.append({"case": name, "status": status, "checks": checks, "error": error})
            sys.stdout.write(f"{status.upper():<8} {name}\n")
            for check, ok in checks.items():
                if not ok:
                    sys.stdout.write(f"         failed: {check}\n")
            if error:
                sys.stdout.write(f"         error: {error.splitlines()[0]}\n")
    out.mkdir(parents=True, exist_ok=True)
    (out / "cases.json").write_text(json.dumps({"cases": results, "measured": MEASURED}, indent=2) + "\n")
    return 0 if all(item["status"] in ("pass", "not_run") for item in results) else 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--case", action="extend", nargs="+", default=[], choices=sorted(CASES))
    parser.add_argument("--stamp", default=datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ"))
    args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    return run_cases(args.case, REPORT_ROOT / args.stamp)


if __name__ == "__main__":
    sys.exit(main())
