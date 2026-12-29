"""Cases of the gold publish on a local file-based Iceberg catalog (runs inside the project's Spark container).

The launcher runs this module as the ``gold_publish_e2e`` job (network none, no Polaris, no S3, no secret):
``.venv/bin/python -m scripts.lakehouse.run_gold_publish_e2e --mode publish_offline``. The module writes ``cases.json`` into
data/e2e/gold_publish/<stamp>/. It holds counts, names, hashes and snapshot IDs only; the planted row values below never reach a record.

An exception raised at a named point of a step (``Faults``) stands for a killed process: the Iceberg state and the step records are on disk
either way.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import traceback
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field, fields, replace
from datetime import UTC, date, datetime, timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, NamedTuple
from unittest import mock

from orchestration.pipeline_protocol import PipelineError
from scripts import data_key
from scripts.lakehouse import gold_maintenance as maintenance
from scripts.lakehouse import gold_publish as publish
from scripts.lakehouse import layer_dictionary
from scripts.lakehouse.gold_publish import Context, Faults, FolderStore, InjectedFault, Plan
from scripts.lakehouse.gold_publish_record import PublishError
from scripts.lakehouse.publish_plan import plan_state
from scripts.lakehouse.session import CATALOG, spark_session

REPORT_ROOT = Path("data/e2e/gold_publish")

ROW_SENTINEL = "ROWVALUE-7f3a91"
MODE = "publish_fixture"
TEST_PLAN = Plan(
    tables={"fct_visit": ("visit_key",), "dim_site": ("site_sk",), "bridge_pair": ("a_sk", "b_sk")},
    namespaces={"publish_fixture": "gold_e2e", "real": "gold"},
    branch_prefix="publish_",
    runs_table="publish_runs",
    backup_prefix=None,
    retain_sets=2,
    expire_after_days=7,
    orphan_after_days=7,
)
Check = dict[str, bool]

SHOW_TABLES = "SHOW TABLES IN {catalog}.{namespace}"
SHOW_SPACES = "SHOW NAMESPACES IN {catalog}"
CREATE_SPACE = "CREATE NAMESPACE IF NOT EXISTS {catalog}.gold_e2e"
CREATE_CHECK = "CREATE TABLE {table} (k int, v string) USING iceberg TBLPROPERTIES ('format-version' = '2')"
REFS_Q = "SELECT name, type, snapshot_id FROM {table}.refs"
BRANCH_Q = "ALTER TABLE {table} CREATE BRANCH {branch}"
TAG_Q = "ALTER TABLE {table} CREATE TAG {tag}"
ROLLBACK_Q = "CALL {catalog}.system.rollback_to_snapshot('{namespace}.{name}', {snapshot})"
MERGE_Q = (
    "MERGE INTO {table}.branch_{branch} t USING {source} s ON t.k = s.k "
    "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT * WHEN NOT MATCHED BY SOURCE THEN DELETE"
)
FF_Q = "CALL {catalog}.system.fast_forward('gold_e2e.check_t', 'main', '{branch}')"
ROWS_Q = "SELECT k, v FROM {table} ORDER BY k"
BRANCH_ROWS_Q = "SELECT k, v FROM {table}.branch_{branch} ORDER BY k"
SNAP_IDS_Q = "SELECT snapshot_id FROM {table}.snapshots"
HISTORY_Q = "SELECT snapshot_id FROM {table}.history"
COUNT_Q = "SELECT count(*) FROM {table}"
SNAP_COUNT_Q = "SELECT count(*) FROM {table}.snapshots"
NULL_ORDINAL_AT_Q = "SELECT count(*) FROM {table} VERSION AS OF {snapshot} WHERE visit_ordinal IS NULL"
COUNT_AT_Q = "SELECT count(*) FROM {table} VERSION AS OF {snapshot}"
UPDATE_AMOUNT_Q = "UPDATE {table}.branch_{branch} SET amount = amount + 1 WHERE visit_key = 'v1'"
UPDATE_SITE_Q = "UPDATE {table}.branch_{branch} SET site_name = 'x' WHERE site_sk = 's1'"
INSERT_SITE_Q = "INSERT INTO {table} VALUES ('s9', 'other writer')"
REPLACE_BRANCH_Q = "ALTER TABLE {table} REPLACE BRANCH {branch} AS OF VERSION {snapshot}"
PARENT_Q = "SELECT parent_id FROM {table}.snapshots WHERE snapshot_id = {snapshot}"
COMMIT_MARKER = "RESPONSEBODY-5c2e8d"
BASE_INSERT = "INSERT INTO {table} SELECT * FROM base_rows"
ADVANCE_Q = "UPDATE {table} SET v = v + 1000"
INPUTS_INSERT = "INSERT INTO {table} VALUES ('{digest}')"
INPUTS_ADVANCE = "UPDATE {table} SET feature_schema_sha256 = '{digest}'"
RENAME_Q = "ALTER TABLE {table} RENAME COLUMN {old} TO {new}"
EXPIRE_Q = "CALL {catalog}.system.expire_snapshots(table => '{namespace}.{name}', snapshot_ids => ARRAY({snapshot}))"
LAST_SNAPSHOT_Q = "SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"
RELEASE_LISTS_Q = "SELECT release_sk, publication_dates, download_run_ids FROM {table} VERSION AS OF {snapshot}"


def q(spark: Any, template: str, **parts: Any) -> Any:
    """Run a statement built from one of the constants above."""
    return spark.sql(template.format(catalog=CATALOG, **parts))


def run_id(index: int) -> str:
    return f"gold_{index + 1:08x}"


VARIANTS = {9: "add", 10: "drop", 11: "retype", 12: "add_null", 13: "add_text"}


def reshaped(table: str, variant: str) -> tuple[list[str], list[tuple[Any, ...]], str]:
    """The rows of data version 2 with another column list: ``add`` appends one column to fct_visit and dim_site, ``drop`` removes fct_visit.note,
    ``retype`` turns fct_visit.flag into a string and ``add_text`` appends the column that ``add`` gives fct_visit as a string."""
    if variant == "add_null":
        names, rows, ddl = rows_for(table, 1)
        if table == "fct_visit":
            return [*names, "visit_ordinal"], [(*row, None) for row in rows], ddl + ", visit_ordinal bigint"
        return names, rows, ddl
    names, rows, ddl = rows_for(table, 2)
    if table == "fct_visit" and variant == "add":
        return [*names, "visit_ordinal"], [(*row, int(row[0][1:])) for row in rows], ddl + ", visit_ordinal bigint"
    if table == "fct_visit" and variant == "add_text":
        return [*names, "visit_ordinal"], [(*row, row[0][1:]) for row in rows], ddl + ", visit_ordinal string"
    if table == "dim_site" and variant == "add":
        return [*names, "site_tier"], [(*row, f"tier-{row[0]}") for row in rows], ddl + ", site_tier string"
    if table == "fct_visit" and variant == "drop":
        return [name for name in names if name != "note"], [(*row[:5], row[6]) for row in rows], ddl.replace("note string, ", "")
    if table == "fct_visit" and variant == "retype":
        return names, [(*row[:4], str(row[4]), *row[5:]) for row in rows], ddl.replace("flag boolean", "flag string")
    return names, rows, ddl


def rows_for(table: str, version: int) -> tuple[list[str], list[tuple[Any, ...]], str]:
    """Rows of a test table in a data version: version 2 changes, adds and removes rows against version 1, and so on.

    Versions 9 to 11 and 13 hold the rows of version 2 with a changed column list and version 12 the rows of version 1 with one more column that is null in
    every row (``VARIANTS``)."""
    if version in VARIANTS:
        return reshaped(table, VARIANTS[version])
    rows: list[tuple[Any, ...]]
    if table == "fct_visit":
        names = ["visit_key", "site_sk", "visit_date", "amount", "flag", "note", "noted_at"]
        ddl = "visit_key string, site_sk string, visit_date date, amount double, flag boolean, note string, noted_at timestamp"
        rows = []
        for i in range(20 + 5 * version):
            if version >= 2 and i % 11 == 3:
                continue
            amount = i * 1.5 + (version if version >= 2 and i % 5 == 0 else 0)
            note = None if i % 7 == 0 else f"{ROW_SENTINEL}-{i}"
            rows.append(
                (f"v{i}", f"s{i % 4}", date(2026, 1, 1) + timedelta(days=i), amount, i % 2 == 0, note, datetime(2026, 1, 1, i % 24, i % 60, tzinfo=UTC))
            )
        return names, rows, ddl
    if table == "dim_site":
        names = ["site_sk", "site_name"]
        rows = [("<unknown>", None), *((f"s{i}", f"{ROW_SENTINEL}-site-{i}") for i in range(4 + (1 if version >= 2 else 0)))]
        return names, rows, "site_sk string, site_name string"
    names = ["a_sk", "b_sk", "weight", "vintage_start"]
    rows = [(f"a{i}", f"b{i % 3}", i * 10, None if i % 3 == 0 else date(2026, 1, 1)) for i in range(6 + version)]
    return names, rows, "a_sk string, b_sk string, weight bigint, vintage_start date"


def make_export(spark: Any, plan: Plan, folder: Path, run: str, version: int) -> str:
    """Write the folder an export step leaves for a run: one Parquet file per table, the manifest and the consumer result. Returns the sealed digest."""
    sealed = publish.sha256_bytes(f"sealed build of {run} version {version}".encode())
    export = folder / "export"
    publish.remove_tree(export)
    export.mkdir(parents=True)
    tables: dict[str, Any] = {}
    for name, key in plan.tables.items():
        names, rows, ddl = rows_for(name, version)
        frame = spark.createDataFrame(rows, ddl)
        scratch = folder / f"scratch_{name}"
        frame.coalesce(1).write.mode("overwrite").parquet(str(scratch))
        part = next(scratch.glob("part-*.parquet"))
        file = export / f"{name}.parquet"
        shutil.move(str(part), str(file))
        shutil.rmtree(scratch)
        tables[name] = {
            "rows": len(rows),
            "columns": [[column, field.dataType.simpleString()] for column, field in zip(names, frame.schema.fields, strict=True)],
            "merge_key": list(key),
            "file": file.name,
            "file_sha256": publish.sha256_file(file),
            "bytes": file.stat().st_size,
        }
    manifest = {"schema": publish.SCHEMA, "run_id": run, "sealed_sha256": sealed, "in_container_sha256": sealed, "tables": tables}
    manifest_sha = publish.write_record(export / "manifest.json", manifest)
    result = {
        "schema": publish.SCHEMA,
        "run_id": run,
        "expected_sha256": sealed,
        "in_container_sha256": sealed,
        "exported": True,
        "manifest_sha256": manifest_sha,
    }
    publish.write_record(folder / "consumer_result.json", result)
    return sealed


@dataclass
class Harness:
    root: Path
    spark: Any = None
    exports: dict[str, tuple[Path, str, int]] = field(default_factory=dict)
    baselines: dict[str, Path] = field(default_factory=dict)
    r1_expected: dict[str, tuple[int, str]] = field(default_factory=dict)
    partial: Check = field(default_factory=dict)

    def begin(self) -> Check:
        """The checks of the case that starts now; a case that ends with an exception still reports the checks it recorded before it."""
        self.partial = {}
        return self.partial

    @property
    def warehouse(self) -> Path:
        return self.root / "warehouse"

    def open(self, name: str = "gold_publish_cases") -> Any:
        if self.spark is not None:
            self.spark.stop()
        self.spark = spark_session(name, self.warehouse)
        return self.spark

    def fresh(self) -> Any:
        """An empty warehouse and a new session."""
        if self.spark is not None:
            self.spark.stop()
            self.spark = None
        shutil.rmtree(self.warehouse, ignore_errors=True)
        return self.open()

    def save(self, label: str) -> None:
        """Keep a copy of the warehouse (the same path is restored, so the table locations in the metadata stay valid)."""
        if self.spark is not None:
            self.spark.stop()
            self.spark = None
        target = self.root / f"baseline_{label}"
        shutil.rmtree(target, ignore_errors=True)
        shutil.copytree(self.warehouse, target)
        self.baselines[label] = target
        self.open()

    def restore(self, label: str) -> Any:
        if self.spark is not None:
            self.spark.stop()
            self.spark = None
        shutil.rmtree(self.warehouse, ignore_errors=True)
        shutil.copytree(self.baselines[label], self.warehouse)
        return self.open()

    def export(self, index: int, version: int) -> tuple[Path, str]:
        """The export folder of run ``index`` in data version ``version``, built once."""
        run = run_id(index)
        if run not in self.exports:
            folder = self.root / "exports" / run
            sealed = make_export(self.spark, TEST_PLAN, folder, run, version)
            self.exports[run] = (folder, sealed, version)
        folder, sealed, _ = self.exports[run]
        return folder, sealed

    def context(self, index: int, version: int, faults: Faults | None = None, mode: str = MODE, work: str = "work", plan: Plan = TEST_PLAN) -> Context:
        """A context on a private copy of the run's export folder, so the records of one case never meet another's."""
        folder, sealed = self.export(index, version)
        copy = self.root / work / f"{run_id(index)}-{len(list((self.root / work).glob('*'))) if (self.root / work).exists() else 0}"
        shutil.copytree(folder, copy)
        return Context(
            self.spark,
            plan,
            run_id(index),
            mode,
            copy,
            sealed,
            FolderStore(copy / "backup"),
            faults or Faults(),
            create_namespace=True,
            accepted_result_sha256=publish.sha256_file(copy / publish.RESULT_NAME),
        )


STEP_ORDER = ("candidates", "reconcile", "backup", "commit")


def step(ctx: Context, name: str) -> dict[str, Any]:
    return {
        "candidates": publish.publish_candidates,
        "reconcile": publish.reconcile_candidates,
        "backup": publish.catalog_backup,
        "commit": publish.commit_publish,
    }[name](ctx)


def run_steps(ctx: Context, names: Sequence[str] = STEP_ORDER) -> None:
    for name in names:
        step(ctx, name)


def mains(ctx: Context) -> dict[str, int | None]:
    return {name: publish.main_head(ctx, name) for name in ctx.plan.tables}


def expected_content(ctx: Context) -> dict[str, tuple[int, str]]:
    """Rows and fingerprint of each table in this run's export, computed from the Parquet files."""
    manifest, _, export_dir = publish.verified_export(ctx)
    out = {}
    for name, item in manifest["tables"].items():
        view = publish.parquet_view(ctx, export_dir, name, item)
        out[name] = publish.fingerprint(ctx, item["columns"], view)
    return out


def content_at(ctx: Context, name: str, snapshot: int, columns: Sequence[Sequence[str]]) -> tuple[int, str]:
    return publish.fingerprint(ctx, columns, f"{ctx.fq(name)} VERSION AS OF {snapshot}")


def reader_view(ctx: Context) -> dict[str, Any]:
    """What a reader sees: the newest ``publish_runs`` row and the content of exactly the snapshots it names."""
    head = publish.published_head(ctx)
    if head is None:
        return {}
    manifest = {name: [[c.name] for c in ctx.spark.table(ctx.fq(name)).schema.fields] for name in head["snapshot_set"]}
    return {
        "run_id": head["run_id"],
        "set": dict(head["snapshot_set"]),
        "content": {name: content_at(ctx, name, int(snapshot), manifest[name]) for name, snapshot in head["snapshot_set"].items()},
    }


def all_tables(ctx: Context) -> set[str]:
    rows = q(ctx.spark, SHOW_TABLES, namespace=ctx.namespace).collect()
    return {str(row[1]) for row in rows}


def committed_baseline(h: Harness) -> dict[str, tuple[int, str]]:
    """Run 1 published on a fresh warehouse and saved as the ``r1`` baseline (built once; returns the content the export holds)."""
    if "r1" not in h.baselines:
        h.fresh()
        ctx = h.context(1, 1, work="baseline_work")
        h.r1_expected = expected_content(ctx)
        run_steps(ctx)
        h.save("r1")
    return h.r1_expected


Case = Callable[[Harness], Check]


NULL_VALUES = "SELECT * FROM VALUES {tuples} AS v(a, b, c)"


def null_position_checks(spark: Any) -> Check:
    """The fingerprint of rows that differ only in which column is null differs, and the row order does not change it."""
    columns = [["a", "string"], ["b", "string"], ["c", "string"]]

    def literal(item: Any) -> str:
        return "CAST(NULL AS STRING)" if item is None else f"'{item}'"

    def value(rows: list[tuple[Any, ...]]) -> str:
        tuples = ", ".join("(" + ", ".join(literal(item) for item in row) + ")" for row in rows)
        spark.sql(NULL_VALUES.format(tuples=tuples)).createOrReplaceTempView("null_position_rows")
        return str(spark.sql(publish.fingerprint_sql(columns, "null_position_rows")).collect()[0][1])

    singles = [value([(None, "x", "y")]), value([("x", None, "y")]), value([("x", "y", None)])]
    both = value([(None, "x", "y"), ("x", None, "y")])
    return {
        "a null in column a, b or c gives three different fingerprints": len(set(singles)) == 3,
        "the same rows in another order give the same fingerprint": both == value([("x", None, "y"), (None, "x", "y")]),
        "the fingerprint is the decimal text that the layer run accepts": all(text.lstrip("-").isdigit() and len(text.lstrip("-")) <= 38 for text in singles),
    }


def fingerprint_null_position(h: Harness) -> Check:
    """Publish cut 2: one boolean null flag per column inside the same xxhash64 call keeps a null's column in the fingerprint."""
    h.fresh()
    return null_position_checks(h.spark)


def iceberg_check(h: Harness) -> Check:
    """The local Iceberg check: a branch per table, MERGE INTO on the branch, candidate snapshots invisible on main, the fast-forward, a read-back."""
    spark = h.fresh()
    fq = f"{CATALOG}.gold_e2e.check_t"

    def refs() -> dict[str, int]:
        return {r[0]: r[2] for r in q(spark, REFS_Q, table=fq).collect()}

    def rows(source: str = "") -> list[tuple[Any, ...]]:
        return [tuple(r) for r in (q(spark, BRANCH_ROWS_Q, table=fq, branch=source) if source else q(spark, ROWS_Q, table=fq)).collect()]

    q(spark, CREATE_SPACE)
    q(spark, CREATE_CHECK, table=fq)
    refs0 = refs()
    q(spark, BRANCH_Q, table=fq, branch="first_publish")
    spark.sql("CREATE OR REPLACE TEMP VIEW first_src AS SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(k, v)")
    q(spark, MERGE_Q, table=fq, branch="first_publish", source="first_src")
    refs1 = refs()
    first_main_before = refs1.get("main")
    q(spark, FF_Q, branch="first_publish")
    first_main_after = refs().get("main")
    first_rows = rows()
    q(spark, BRANCH_Q, table=fq, branch="second_publish")
    spark.sql("CREATE OR REPLACE TEMP VIEW second_src AS SELECT * FROM VALUES (2, 'b2'), (3, 'c') AS t(k, v)")
    q(spark, MERGE_Q, table=fq, branch="second_publish", source="second_src")
    branch_rows = rows("second_publish")
    main_rows_before = rows()
    refs2 = refs()
    candidate = refs2["second_publish"]
    snapshots = {r[0] for r in q(spark, SNAP_IDS_Q, table=fq).collect()}
    main_lineage = {r[0] for r in q(spark, HISTORY_Q, table=fq).collect()}
    q(spark, FF_Q, branch="second_publish")
    main_rows_after = rows()
    main_after = refs()["main"]
    iceberg = spark._jvm.org.apache.iceberg.IcebergBuild.version()
    (h.root / "iceberg_versions.json").write_text(json.dumps({"spark": spark.version, "iceberg": str(iceberg)}) + "\n")
    return {
        "a table with no snapshot has no main snapshot before the first publish": "main" not in refs0,
        "a branch is created on a table with no snapshot": "first_publish" in refs1,
        "MERGE INTO with WHEN NOT MATCHED BY SOURCE writes on the branch of an empty table": first_main_before is None and "main" not in refs1,
        "the first fast-forward moves main from no snapshot to the branch head": first_main_after == refs1["first_publish"]
        and first_rows == [(1, "a"), (2, "b")],
        "a second branch is created on a table with a main snapshot": "second_publish" in refs2,
        "the branch holds the merged rows": branch_rows == [(2, "b2"), (3, "c")],
        "the candidate snapshot is not visible on main (rows and head unchanged)": main_rows_before == [(1, "a"), (2, "b")]
        and refs2["main"] == first_main_after
        and candidate not in main_lineage
        and candidate in snapshots,
        "the fast-forward makes main read the candidate rows": main_rows_after == [(2, "b2"), (3, "c")] and main_after == candidate,
        "Spark and Iceberg versions are recorded": str(iceberg) != "",
    }


def happy_path(h: Harness) -> Check:
    """Two publishes in order: nothing is visible before the commit; the committed set equals the exports; the earlier set stays readable."""
    h.fresh()
    checks = h.begin()
    ctx1 = h.context(1, 1)
    want1 = expected_content(ctx1)
    step(ctx1, "candidates")
    checks["after candidates: no table has a main snapshot"] = all(head is None for head in mains(ctx1).values())
    checks["after candidates: publish_runs is absent"] = not publish.table_exists(ctx1, ctx1.plan.runs_table) and publish.published_head(ctx1) is None
    for name in ("reconcile", "backup"):
        step(ctx1, name)
    checks["after reconcile and backup: still nothing on main"] = all(head is None for head in mains(ctx1).values()) and publish.published_head(ctx1) is None
    step(ctx1, "commit")
    head1 = publish.published_head(ctx1)
    candidates1 = publish.read_record(ctx1.path("candidates.json"))[0]["tables"]
    checks["publish_runs names exactly the candidate snapshot set"] = head1 is not None and head1["snapshot_set"] == {
        n: candidates1[n]["candidate_snapshot_id"] for n in candidates1
    }
    checks["main of every table is at the named snapshot"] = (
        head1 is not None and {n: int(m) for n, m in mains(ctx1).items() if m is not None} == head1["snapshot_set"]
    )
    view1 = reader_view(ctx1)
    checks["a read-back of the named snapshots equals the export (rows and fingerprint)"] = bool(view1) and view1["content"] == want1
    checks["the run's branches are removed after the commit"] = all(ctx1.branch not in publish.table_refs(ctx1, n) for n in ctx1.plan.tables)
    record = publish.read_record(ctx1.path("backup.json"))[0]
    checks["the backup was read back and its hash is the record's"] = (
        publish.sha256_bytes((ctx1.path("backup") / record["name"]).read_bytes()) == record["backup_sha256"]
    )
    ctx2 = h.context(2, 2)
    want2 = expected_content(ctx2)
    step(ctx2, "candidates")
    checks["second publish, after candidates: main heads equal the first set"] = {n: int(m) for n, m in mains(ctx2).items() if m is not None} == view1["set"]
    checks["second publish, after candidates: a reader still gets the first set with the first content"] = reader_view(ctx2) == view1
    step(ctx2, "reconcile")
    step(ctx2, "backup")
    step(ctx2, "commit")
    view2 = reader_view(ctx2)
    checks["the second commit names the second set with the second content"] = bool(view2) and view2["run_id"] == run_id(2) and view2["content"] == want2
    checks["the first set is still readable at its snapshots (time travel)"] = {
        n: content_at(ctx2, n, s, [[c.name] for c in h.spark.table(ctx2.fq(n)).schema.fields]) for n, s in view1["set"].items()
    } == view1["content"]
    checks["publish_runs holds one row per run"] = [r["run_id"] for r in publish.published_runs(ctx2)] == [run_id(1), run_id(2)]
    return checks


DICTIONARY_ROWS_Q = "SELECT position, column_name, data_type, description, short_forms, table_description FROM {table} ORDER BY position"
GLOSSARY_ROWS_Q = "SELECT short_form, meaning, publisher, publisher_name FROM {table} ORDER BY short_form"
MAIN_SNAPSHOT_Q = "SELECT snapshot_id FROM {table}.refs WHERE name = 'main'"


def dictionary_config(root: Path, short_forms: tuple[str, ...] = ("amt", "sk", "fct")) -> Path:
    """A config folder of the layer dictionaries for the test tables: two described tables, one described column each and the named short forms."""
    folder = root / "config/lakehouse"
    folder.mkdir(parents=True, exist_ok=True)
    gold = {
        "dim_site": {"description": "One row per site.", "columns": {"site_sk": "Surrogate key of the site."}},
        "fct_visit": {"description": "One row per visit.", "columns": {"amount": "The visit's amount."}},
    }
    meanings = {
        "amt": {"meaning": "amount"},
        "sk": {"meaning": "surrogate key"},
        "fct": {"meaning": "fact table", "publisher": "A publisher", "publisher_name": "Its own name"},
    }
    glossary = {"short_forms": {token: meanings[token] for token in short_forms}, "patterns": [], "open": {"zz": "nowhere"}}
    (folder / "layer_descriptions.json").write_text(json.dumps({"silver": {}, "gold": gold}))
    (folder / "glossary.json").write_text(json.dumps(glossary))
    return root


def layer_dictionaries(h: Harness) -> Check:
    """A commit is followed by the dictionaries of its tables and the glossary; a rerun replaces each in one commit; a failure leaves the publish committed."""
    h.fresh()
    checks = h.begin()
    config_root = dictionary_config(h.root / "dictionary_config")
    space = "gold_dictionary_e2e"

    def rows(name: str) -> list[tuple[Any, ...]]:
        return [(*row[:4], list(row[4]), row[5]) for row in q(h.spark, DICTIONARY_ROWS_Q, table=f"{CATALOG}.{space}.{name}").collect()]

    def snapshots(name: str) -> int:
        return int(q(h.spark, SNAP_COUNT_Q, table=f"{CATALOG}.{space}.{name}").collect()[0][0])

    def lineage_of(ctx: publish.Context) -> Any:
        return publish.read_record(ctx.path("dictionary.json"))[0].get("lineage")

    def edge(ctx: publish.Context, name: str, *, glossary: bool) -> dict[str, Any]:
        published = publish.published_head(ctx) or {}
        current = q(h.spark, MAIN_SNAPSHOT_Q, table=f"{CATALOG}.{space}.{name}").collect()[0][0]
        return {"describes": str(published["snapshot_set"][name]), "snapshot": str(current), "glossary": glossary}

    ctx = replace(h.context(1, 1, work="dictionary_work"), config_root=config_root)
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    spaces = {str(row[0]) for row in q(h.spark, SHOW_SPACES).collect()}
    checks["no dictionary exists before the publish commits"] = space not in spaces
    result = step(ctx, "commit")
    outcome = result.get("dictionaries", {})
    checks["the commit reports the dictionaries it rebuilt"] = outcome.get("status") == "ok" and set(outcome.get("tables", {})) == {
        *TEST_PLAN.tables,
        "glossary",
    }
    checks["the outcome is recorded beside the publish records"] = (
        ctx.path("dictionary.json").is_file() and publish.read_record(ctx.path("dictionary.json"))[0].get("status") == "ok"
    )
    names = {str(row[1]) for row in q(h.spark, SHOW_TABLES, namespace=space).collect()}
    checks["the dictionary namespace holds one table per published table and the glossary, and no runs table"] = names == {*TEST_PLAN.tables, "glossary"}
    checks["a dimension's dictionary has its columns in table order with type, description, short forms and table description"] = rows("dim_site") == [
        (1, "site_sk", "string", "Surrogate key of the site.", ["sk: surrogate key"], "One row per site."),
        (2, "site_name", "string", None, [], "One row per site."),
    ]
    checks["a fact's dictionary carries the Iceberg types"] = [(row[1], row[2]) for row in rows("fct_visit")] == [
        ("visit_key", "string"),
        ("site_sk", "string"),
        ("visit_date", "date"),
        ("amount", "double"),
        ("flag", "boolean"),
        ("note", "string"),
        ("noted_at", "timestamptz"),
    ]
    checks["a table the model files do not describe gets rows with null descriptions"] = [(row[1], row[2], row[3], row[5]) for row in rows("bridge_pair")] == [
        ("a_sk", "string", None, None),
        ("b_sk", "string", None, None),
        ("weight", "long", None, None),
        ("vintage_start", "date", None, None),
    ]
    checks["the glossary table lists the short forms with a meaning, and none that is open"] = [
        tuple(row) for row in q(h.spark, GLOSSARY_ROWS_Q, table=f"{CATALOG}.{space}.glossary").collect()
    ] == [("amt", "amount", None, None), ("fct", "fact table", "A publisher", "Its own name"), ("sk", "surrogate key", None, None)]
    glossary_snapshot = str(q(h.spark, MAIN_SNAPSHOT_Q, table=f"{CATALOG}.{space}.glossary").collect()[0][0])
    checks["the record names each rebuilt dictionary with the snapshot it describes, its own snapshot and that it uses the glossary table"] = lineage_of(
        ctx
    ) == {"glossary_snapshot": glossary_snapshot, "tables": {name: edge(ctx, name, glossary=True) for name in TEST_PLAN.tables}}
    ended = datetime.fromisoformat(str(publish.read_record(ctx.path("dictionary.json"))[0].get("completed_at") or "2000-01-01T00:00:00"))
    checks["the record holds the UTC time the rebuild ended"] = ended.utcoffset() == timedelta(0)
    first = {name: (rows(name), snapshots(name)) for name in TEST_PLAN.tables}
    again = step(ctx, "commit")
    checks["a rerun of the committed run reports the dictionaries again"] = (
        again.get("already_committed") is True and again.get("dictionaries", {}).get("status") == "ok"
    )
    checks["a rerun leaves the same rows"] = all(rows(name) == first[name][0] for name in TEST_PLAN.tables)
    checks["a rerun replaces each dictionary in exactly one Iceberg commit"] = all(snapshots(name) == first[name][1] + 1 for name in TEST_PLAN.tables)
    checks["a rerun records the snapshots of the replaced dictionaries"] = (lineage_of(ctx) or {}).get("tables") == {
        name: edge(ctx, name, glossary=True) for name in TEST_PLAN.tables
    }
    unused = replace(ctx, config_root=dictionary_config(h.root / "unused_glossary", ("fct",)))
    step(unused, "commit")
    checks["a dictionary with no short form of the glossary table is not recorded as using it"] = (lineage_of(unused) or {}).get("tables") == {
        name: edge(unused, name, glossary=False) for name in TEST_PLAN.tables
    }
    real_replace = layer_dictionary.replace_table

    def failing(target: str) -> Callable[..., int]:
        def replace_or_fail(spark: Any, name: str, rows: Any, schema: str) -> int:
            if name.endswith(f".{space}.{target}"):
                raise OSError(f"stand-in failure of {target}")
            return int(real_replace(spark, name, rows, schema))

        return replace_or_fail

    with mock.patch.object(layer_dictionary, "replace_table", failing("fct_visit")):
        partial_result = step(ctx, "commit")
    checks["one dictionary that fails is reported failed"] = partial_result.get("dictionaries", {}).get("tables", {}).get("fct_visit") == (
        f"failed: {space}.fct_visit: replacing the dictionary failed (OSError)"
    )
    recorded = json.dumps([partial_result, publish.read_record(ctx.path("dictionary.json"))[0]], default=str)
    checks["the text of a failed dictionary write is in neither the result nor the record"] = "stand-in failure" not in recorded
    checks["a dictionary whose rebuild failed is not in the lineage record, and the others are"] = (lineage_of(ctx) or {}).get("tables") == {
        name: edge(ctx, name, glossary=True) for name in TEST_PLAN.tables if name != "fct_visit"
    }
    with mock.patch.object(layer_dictionary, "replace_table", failing("glossary")):
        step(ctx, "commit")
    checks["a glossary table whose rebuild failed is no input of any dictionary"] = lineage_of(ctx) == {
        "glossary_snapshot": None,
        "tables": {name: edge(ctx, name, glossary=False) for name in TEST_PLAN.tables},
    }
    checks |= hung_schema_read(ctx, space, real_replace)
    checks |= unreadable_dictionary_snapshots(ctx, space)
    wider = replace(h.context(71, 9, work="dictionary_work"), config_root=config_root)
    run_steps(wider)
    checks["a column that a later publish adds is in the rebuilt dictionary"] = (8, "visit_ordinal", "long", None, [], "One row per visit.") in rows(
        "fct_visit"
    )
    checks |= superseded_retry(h, ctx, wider, space)
    broken = replace(h.context(72, 9, work="dictionary_work"), config_root=h.root / "no_config")
    run_steps(broken, ("candidates", "reconcile", "backup"))
    failed = step(broken, "commit")
    checks["a dictionary that cannot be built is reported failed with its cause"] = failed.get("dictionaries", {}).get(
        "status"
    ) == "failed" and "layer_descriptions.json" in str(failed.get("dictionaries", {}).get("reason", ""))
    checks["the failure is recorded"] = publish.read_record(broken.path("dictionary.json"))[0].get("status") == "failed"
    checks["a rebuild that failed records no lineage"] = lineage_of(broken) is None
    checks["the publish stays committed when its dictionaries fail"] = (
        failed.get("already_committed") is False
        and publish.committed_run(broken) is not None
        and publish.read_record(broken.path("commit.json"))[0]["state"] == "committed"
    )
    other = replace(
        h.context(1, 1, work="dictionary_work"),
        config_root=config_root,
        plan=replace(TEST_PLAN, namespaces={"publish_fixture": "features_e2e", "real": "features"}),
    )
    checks["a layer without dictionaries is skipped"] = publish.dictionaries_after_commit(other).get("status") == "skipped"
    return checks


def superseded_retry(h: Harness, older: publish.Context, newer: publish.Context, space: str) -> Check:
    """A rerun of the commit of a superseded run rebuilds no dictionary and writes no record, so none of the newer head's snapshots is recorded under the older
    run's ID. A head that cannot be read leaves the run's record as it is too."""

    def stored(ctx: publish.Context) -> bytes | None:
        path = ctx.path("dictionary.json")
        return path.read_bytes() if path.is_file() else None

    def versions() -> dict[str, int]:
        return {name: int(q(h.spark, SNAP_COUNT_Q, table=f"{CATALOG}.{space}.{name}").collect()[0][0]) for name in (*TEST_PLAN.tables, "glossary")}

    head = publish.published_head(older) or {}
    kept, newest, before = stored(older), stored(newer), versions()
    result = step(older, "commit")
    outcome = result.get("dictionaries", {})
    reason = str(outcome.get("reason", ""))
    checks = {
        "the newer run is at the head and the older run has its own record": head.get("run_id") == newer.run_id != older.run_id and kept is not None,
        "the retry of the older run is a committed run's retry": result.get("already_committed") is True,
        "a superseded run's dictionaries are skipped, naming the run that superseded it": outcome.get("status") == "skipped" and newer.run_id in reason,
        "a superseded run keeps the record it wrote": stored(older) == kept,
        "a superseded run rebuilds no dictionary": versions() == before,
        "a superseded run leaves the newer run's record as it is": stored(newer) == newest,
    }
    older.path("dictionary.json").unlink()
    again = publish.dictionaries_after_commit(older)
    checks["a superseded run without a record gets none"] = again.get("status") == "skipped" and stored(older) is None
    with mock.patch.object(publish, "published_head", side_effect=OSError("stand-in head failure")):
        unread = publish.dictionaries_after_commit(newer)
    checks["a head that cannot be read is reported failed by the error's class"] = unread.get("status") == "failed" and unread.get("reason") == "OSError"
    checks["a head that cannot be read leaves the record the run already has"] = stored(newer) == newest
    for bad in (None, "", "not-a-run-id"):
        with mock.patch.object(publish, "published_head", return_value={**head, "run_id": bad}):
            invalid = publish.dictionaries_after_commit(newer)
        checks[f"a newest run with run ID {bad!r} is reported failed, not superseded, and the record stays"] = (
            invalid.get("status") == "failed" and "run ID" in str(invalid.get("reason", "")) and stored(newer) == newest
        )
    return checks


def hung_schema_read(ctx: publish.Context, space: str, real_replace: Callable[..., int]) -> Check:
    """A read of a published table's schema that does not come back holds the rebuild only to its deadline, and starts no write when it does come back."""
    deadline, held = 20.0, 120.0
    first = sorted(TEST_PLAN.tables)[0]
    release = threading.Event()
    readers: list[threading.Thread] = []
    written: list[str] = []
    real_columns = publish.iceberg_columns

    def columns(context: publish.Context, name: str, snapshot: int) -> list[tuple[str, str]]:
        if name == first:
            readers.append(threading.current_thread())
            release.wait(held)
        return real_columns(context, name, snapshot)

    def recording(spark: Any, name: str, rows: Any, schema: str) -> int:
        written.append(name)
        return int(real_replace(spark, name, rows, schema))

    with (
        mock.patch.object(publish, "DICTIONARY_SECONDS", deadline),
        mock.patch.object(publish, "iceberg_columns", columns),
        mock.patch.object(layer_dictionary, "replace_table", recording),
    ):
        began = time.monotonic()
        report = publish.dictionaries_after_commit(ctx)
        spent = time.monotonic() - began
        release.set()
        for reader in readers:
            if reader is not threading.current_thread():
                reader.join(60)
    outcome = str(report.get("tables", {}).get(first, ""))
    lineage = publish.read_record(ctx.path("dictionary.json"))[0].get("lineage", {})
    return {
        "a schema read that hangs holds the rebuild only to its deadline": len(readers) == 1 and spent < held / 2,
        "the dictionary whose schema read hung is reported failed at the deadline": outcome.startswith("failed")
        and f"during reading the schema of {first}" in outcome,
        "a schema read that comes back after the deadline starts no write": f"{CATALOG}.{space}.{first}" not in written,
        "a dictionary whose schema read hung is not in the lineage record": first not in lineage.get("tables", {}),
    }


def unreadable_dictionary_snapshots(ctx: publish.Context, space: str) -> Check:
    """The rebuild of one dictionary meets a failed read of the published schema, or of the snapshot it just wrote: the report names the table, the action
    and the exception's class, and the exception's message is in no output."""
    real = publish.iceberg_table

    def unreadable(on: publish.Context, name: str) -> Any:
        if name == "fct_visit":
            raise_from_java(on.spark)
        return real(on, name)

    checks: Check = {}
    broken_refs = replace(ctx, spark=BrokenSpark(ctx.spark, "sql", f"{space}.fct_visit.refs"))
    for on, table, wanted in (
        (ctx, unreadable, "fct_visit: reading the published schema failed (NullPointerException)"),
        (broken_refs, real, f"{space}.fct_visit: reading the snapshot of main failed (NullPointerException)"),
    ):
        log = io.StringIO()
        with mock.patch.object(publish, "iceberg_table", table), contextlib.redirect_stderr(log):
            report = publish.dictionaries_after_commit(on)
        printed = log.getvalue() + json.dumps(report) + ctx.path("dictionary.json").read_text()
        checks[f"the report says: {wanted}"] = report["tables"]["fct_visit"] == f"failed: {wanted}" and COMMIT_MARKER not in printed
        checks[f"the other dictionaries are rebuilt beside: {wanted}"] = [n for n, text in report["tables"].items() if "failed" in text] == ["fct_visit"]
    return checks


class StatementLog:
    """A Spark session that keeps every statement it is asked to run and passes each on to the real session."""

    def __init__(self, spark: Any) -> None:
        self.spark = spark
        self.statements: list[str] = []

    def sql(self, text: str, *args: Any, **kwargs: Any) -> Any:
        self.statements.append(text)
        return self.spark.sql(text, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.spark, name)


def writes_of(log: StatementLog) -> list[str]:
    """The statements that write rows into a branch: each starts with MERGE or INSERT."""
    return [text for text in log.statements if text.lstrip().upper().startswith(("MERGE", "INSERT"))]


def empty_branch_inserts(h: Harness) -> Check:
    """A table that this run made takes its export by INSERT, a branch that holds rows still takes it by MERGE, and both read back equal to the export."""
    h.fresh()
    checks = h.begin()
    ctx1 = h.context(1, 1)
    want1 = expected_content(ctx1)
    log1 = StatementLog(h.spark)
    ctx1.spark = log1
    step(ctx1, "candidates")
    first = writes_of(log1)
    checks["first publish: one INSERT into the run's branch of each table"] = len(first) == len(ctx1.plan.tables) and all(
        text.lstrip().upper().startswith("INSERT INTO") and f".branch_{ctx1.branch}" in text for text in first
    )
    checks["first publish: no MERGE runs against the empty branches"] = not any("MERGE" in text.upper() for text in log1.statements)
    for name in ("reconcile", "backup", "commit"):
        step(ctx1, name)
    view1 = reader_view(ctx1)
    checks["first publish: a read-back of the committed set equals the export (rows and fingerprint)"] = bool(view1) and view1["content"] == want1
    ctx2 = h.context(2, 2)
    want2 = expected_content(ctx2)
    log2 = StatementLog(h.spark)
    ctx2.spark = log2
    step(ctx2, "candidates")
    second = writes_of(log2)
    checks["second publish: a branch that holds rows is merged, never inserted"] = bool(second) and all(
        text.lstrip().upper().startswith("MERGE INTO") for text in second
    )
    for name in ("reconcile", "backup", "commit"):
        step(ctx2, name)
    view2 = reader_view(ctx2)
    checks["second publish: a read-back of the committed set equals the export (rows and fingerprint)"] = bool(view2) and view2["content"] == want2
    return checks


def branch_isolation(h: Harness) -> Check:
    """The candidate snapshot IDs are on the run's branch only; main's head, rows and lineage do not contain them."""
    committed_baseline(h)
    h.restore("r1")
    ctx = h.context(2, 2)
    before = mains(ctx)
    rows_before = {n: q(h.spark, COUNT_Q, table=ctx.fq(n)).collect()[0][0] for n in ctx.plan.tables}
    step(ctx, "candidates")
    candidates = publish.read_record(ctx.path("candidates.json"))[0]["tables"]
    lineage = {n: {r[0] for r in q(h.spark, HISTORY_Q, table=ctx.fq(n)).collect()} for n in ctx.plan.tables}
    return {
        "main heads are unchanged": mains(ctx) == before,
        "main row counts are unchanged": {n: q(h.spark, COUNT_Q, table=ctx.fq(n)).collect()[0][0] for n in ctx.plan.tables} == rows_before,
        "a candidate ID is on the run's branch and not in main's lineage": all(
            candidates[n]["candidate_snapshot_id"] == publish.table_refs(ctx, n)[ctx.branch] and candidates[n]["candidate_snapshot_id"] not in lineage[n]
            for n in ctx.plan.tables
        ),
        "the reader's view is the first set": (reader_view(ctx) or {}).get("run_id") == run_id(1),
    }


INTERRUPTS = (
    "candidates:planned",
    "candidates:after_branch:fct_visit",
    "candidates:after_merge:dim_site",
    "candidates:after_record:bridge_pair",
    "reconcile:after_table:dim_site",
    "backup:after_write",
    "backup:before_record",
    "commit:after_ff:fct_visit",
    "commit:after_ff:dim_site",
    "commit:before_publish_runs",
    "commit:after_publish_runs",
    "commit:after_committed_snapshot_write",
    "commit:after_committed_snapshot",
)
# The points after the run row is merged: a reader already sees the new set, and the recovery snapshot is written (or half written) after them.
COMMITTED_POINTS = ("commit:after_publish_runs", "commit:after_committed_snapshot_write", "commit:after_committed_snapshot")


def interruptions(h: Harness) -> Check:
    """An interruption at each point leaves the reader's view unchanged; a rerun of all steps completes the publish once and leaves its receipt."""
    checks = h.begin()
    want1 = committed_baseline(h)
    for point in INTERRUPTS:
        spark = h.restore("r1")
        probe = h.context(1, 1, work="probe")
        view_before = reader_view(probe)
        faults = Faults(frozenset({point}))
        ctx = h.context(2, 2, faults, work=f"fault_{point.replace(':', '_')}")
        want2 = expected_content(ctx)
        raised = False
        try:
            run_steps(ctx)
        except InjectedFault:
            raised = True
        label = f"[{point}]"
        checks[f"{label} the interruption fired"] = raised
        committed_row = point in COMMITTED_POINTS
        after = reader_view(ctx)
        if committed_row:
            checks[f"{label} the commit row is the only change: it names the full set"] = (
                bool(after) and after["run_id"] == run_id(2) and after["content"] == want2
            )
        else:
            checks[f"{label} a reader still gets the first set unchanged"] = after == view_before
        if not point.startswith("commit:"):
            checks[f"{label} main heads still equal the first set"] = {n: int(m) for n, m in mains(ctx).items() if m is not None} == (view_before or {}).get(
                "set"
            )
        snapshot_path = ctx.store.root / publish.committed_name(ctx.run_id) if isinstance(ctx.store, FolderStore) else None
        snapshot_before = snapshot_path.read_bytes() if snapshot_path is not None and snapshot_path.is_file() else None
        checks[f"{label} the recovery snapshot exists only from the write that the interruption has passed"] = (snapshot_before is not None) == (
            point in COMMITTED_POINTS[1:]
        )
        resume = replace(ctx, spark=spark, faults=Faults())
        resumed_ok = True
        try:
            run_steps(resume, STEP_ORDER[STEP_ORDER.index(point.split(":")[0]) :])
        except PublishError:
            resumed_ok = False
        view = reader_view(resume)
        runs = [r["run_id"] for r in publish.published_runs(resume)]
        checks[f"{label} the resume completes and names the second set"] = (
            resumed_ok and bool(view) and view["run_id"] == run_id(2) and view["content"] == want2
        )
        checks[f"{label} publish_runs holds the second run once"] = runs == [run_id(1), run_id(2)]
        checks[f"{label} no table has the run's branch left"] = all(ctx.branch not in publish.table_refs(resume, n) for n in TEST_PLAN.tables)
        snapshot_after = snapshot_path.read_bytes() if snapshot_path is not None and snapshot_path.is_file() else None
        recovery = json.loads(snapshot_after) if snapshot_after else {}
        checks[f"{label} the resume leaves one recovery snapshot of the second set, and an existing one is not rewritten"] = (
            recovery.get("run_id") == run_id(2)
            and recovery.get("snapshot_set") == (view or {}).get("set")
            and (snapshot_before is None or snapshot_before == snapshot_after)
        )
        receipt_path = resume.path("commit.json")
        receipt = publish.read_record(receipt_path)[0] if receipt_path.is_file() else {}
        checks[f"{label} the resume leaves a commit receipt that names the second set"] = (
            receipt.get("state") == "committed" and receipt.get("run_id") == run_id(2) and receipt.get("snapshot_set") == (view or {}).get("set")
        )
    checks["the first set is still readable after every resume"] = bool(want1)
    return checks


def recovery_snapshot(h: Harness) -> Check:
    """The post-commit recovery snapshot (``catalog_committed_<run>.json``): written once after the run row, naming the committed set, and never replaced."""
    h.fresh()
    checks = h.begin()
    ctx = h.context(1, 1)
    want = expected_content(ctx)
    run_steps(ctx)
    store = ctx.store
    name = publish.committed_name(ctx.run_id)
    path = store.root / name if isinstance(store, FolderStore) else None
    document = json.loads(store.get(name)) if store is not None and path is not None and path.is_file() else {}
    view = reader_view(ctx)
    checks["the commit leaves one snapshot named for the run"] = (
        path is not None and bool(document) and sorted(p.name for p in path.parent.glob("catalog_committed_*.json")) == [name]
    )
    checks["it is a committed schema 2 snapshot of this run and namespace"] = (
        document.get("schema"),
        document.get("kind"),
        document.get("run_id"),
        document.get("namespace"),
    ) == (
        2,
        "committed",
        ctx.run_id,
        ctx.namespace,
    )
    checks["its snapshot set is the run row's set and the main of every table"] = (
        document.get("snapshot_set") == view["set"] == {n: int(m) for n, m in mains(ctx).items() if m is not None}
    )
    tables = document.get("tables", {})
    columns = {n: [[c.name] for c in h.spark.table(ctx.fq(n)).schema.fields] for n in ctx.plan.tables}
    checks["each table's main snapshot in it reads the export's rows and fingerprint"] = all(
        tables.get(n, {}).get("main_snapshot_id") == view["set"][n] and content_at(ctx, n, int(tables[n]["main_snapshot_id"]), columns[n]) == want[n]
        for n in ctx.plan.tables
    )
    checks["each table's file is its newest metadata file"] = all(
        tables.get(n, {}).get("metadata_file") == publish.metadata_file(ctx, n) for n in (*ctx.plan.tables, ctx.plan.runs_table)
    )
    checks["the runs table entry is main of publish_runs and the row digests are the run row's"] = (
        tables.get(ctx.plan.runs_table, {}).get("main_snapshot_id") == publish.main_head(ctx, ctx.plan.runs_table)
        and document.get("publish_run", {}).get("backup_sha256") == publish.read_record(ctx.path("backup.json"))[0]["backup_sha256"]
    )
    bytes_before = path.read_bytes() if path is not None else b""
    again = publish.commit_publish(ctx)
    checks["a rerun leaves the same bytes and reports it was not created"] = (
        path is not None and path.read_bytes() == bytes_before and again["recovery_snapshot"]["created"] is False
    )
    if path is not None:
        # The rule of the comparison: a stored snapshot whose JSON content equals the regenerated one passes whatever its bytes; any field that differs fails.
        path.write_bytes(bytes_before + b" \n")
        spaced = publish.commit_publish(ctx)
        checks["a stored copy with the same content after JSON parsing (extra whitespace) passes and is left alone"] = (
            spaced["recovery_snapshot"]["created"] is False and path.read_bytes() == bytes_before + b" \n"
        )
        stored = json.loads(bytes_before)
        stored["snapshot_set"][sorted(stored["snapshot_set"])[0]] += 1
        changed = publish.canonical(stored)
        path.write_bytes(changed)
        checks["a stored copy with a changed field is refused and kept"] = refuses(lambda: publish.commit_publish(ctx)) and path.read_bytes() == changed
        stored = json.loads(bytes_before)
        stored["tables"][ctx.plan.runs_table]["runs"] = {}
        without = publish.canonical(stored)
        path.write_bytes(without)
        checks["a stored ledger without this run's commit is refused and kept"] = refuses(lambda: publish.commit_publish(ctx)) and path.read_bytes() == without
        path.write_bytes(bytes_before)
    row = publish.committed_run(ctx)
    ledger_before = publish.metadata_file(ctx, ctx.plan.runs_table)
    if row is not None:
        sibling = {**row, "run_id": run_id(8)}
        ctx.spark.sql(publish.MERGE_RUN.format(table=ctx.fq(ctx.plan.runs_table), view=publish.runs_view(ctx, sibling)))
    checks["a sibling run's row advances the shared ledger and moves no table of the first run"] = (
        publish.metadata_file(ctx, ctx.plan.runs_table) != ledger_before and {n: int(m) for n, m in mains(ctx).items() if m is not None} == view["set"]
    )
    try:
        sibling_rerun = publish.commit_publish(ctx)
    except PublishError:
        sibling_rerun = {}
    checks["the first run's rerun after the sibling commit succeeds and leaves its snapshot unchanged"] = (
        sibling_rerun.get("recovery_snapshot", {}).get("created") is False and path is not None and path.read_bytes() == bytes_before
    )
    ctx2 = h.context(2, 2)
    run_steps(ctx2)
    late = publish.commit_publish(ctx)
    checks["a rerun after a later commit writes nothing for the old run"] = "main moved" in str(late["recovery_snapshot"].get("skipped")) and (
        path is None or path.read_bytes() == bytes_before
    )
    checks["the later run has its own snapshot"] = isinstance(ctx2.store, FolderStore) and (ctx2.store.root / publish.committed_name(ctx2.run_id)).is_file()
    return checks


def retry_no_double_commit(h: Harness) -> Check:
    """Every step run twice changes nothing the second time; a rerun after the commit refuses to rewrite candidates."""
    committed_baseline(h)
    spark = h.restore("r1")
    ctx = h.context(2, 2)
    step(ctx, "candidates")
    first = publish.read_record(ctx.path("candidates.json"))
    snapshots_first = {n: q(spark, SNAP_COUNT_Q, table=ctx.fq(n)).collect()[0][0] for n in TEST_PLAN.tables}
    again = step(ctx, "candidates")
    second = publish.read_record(ctx.path("candidates.json"))
    snapshots_after = {n: q(spark, SNAP_COUNT_Q, table=ctx.fq(n)).collect()[0][0] for n in TEST_PLAN.tables}
    step(ctx, "candidates")
    snapshots_third = {n: q(spark, SNAP_COUNT_Q, table=ctx.fq(n)).collect()[0][0] for n in TEST_PLAN.tables}
    checks: Check = {
        "a candidates rerun keeps the same snapshot IDs": first[0]["tables"] == second[0]["tables"] and again["step"] == "candidates",
        "a candidates rerun creates no new snapshot": snapshots_first == snapshots_after == snapshots_third,
    }
    run_steps(ctx, ("reconcile", "backup", "commit"))
    heads = mains(ctx)
    snapshots_commit = {n: q(spark, SNAP_COUNT_Q, table=ctx.fq(n)).collect()[0][0] for n in list(TEST_PLAN.tables) + [TEST_PLAN.runs_table]}
    repeated = step(ctx, "commit")
    checks["a second commit reports the run as committed"] = repeated.get("already_committed") is True
    checks["a second commit changes no main head and no snapshot count"] = (
        mains(ctx) == heads
        and {n: q(spark, SNAP_COUNT_Q, table=ctx.fq(n)).collect()[0][0] for n in list(TEST_PLAN.tables) + [TEST_PLAN.runs_table]} == snapshots_commit
    )
    checks["publish_runs holds one row for the run"] = [r["run_id"] for r in publish.published_runs(ctx)].count(run_id(2)) == 1
    refused = "already committed" in refusal_of(lambda: step(ctx, "candidates"))
    checks["candidates after the commit are refused"] = refused
    return checks


def tamper_and_order(h: Harness) -> Check:
    """A candidate that differs from the export fails the reconcile and the commit; the commit needs the reconcile and the backup records."""
    committed_baseline(h)
    checks = h.begin()
    spark = h.restore("r1")
    ctx = h.context(2, 2)
    step(ctx, "candidates")
    view_before = reader_view(ctx)
    q(spark, UPDATE_AMOUNT_Q, table=ctx.fq("fct_visit"), branch=ctx.branch)

    document, _ = publish.read_record(ctx.path("candidates.json"))
    document["tables"]["fct_visit"]["candidate_snapshot_id"] = publish.table_refs(ctx, "fct_visit")[ctx.branch]
    publish.write_record(ctx.path("candidates.json"), document)
    failed = "differs from the export" in refusal_of(lambda: step(ctx, "reconcile"))
    record = publish.read_record(ctx.path("reconcile.json"))[0]
    checks["a recorded candidate that differs from the export fails the reconcile and the record is not a pass"] = (
        failed and record["pass"] is False and record["tables"]["fct_visit"]["equal"] is False
    )
    for name in ("backup", "commit"):
        checks[f"{name} is refused on a failed reconcile"] = step_refused(ctx, name)
    checks["nothing became visible"] = reader_view(ctx) == view_before and all(
        m == (view_before["set"][n] if view_before else None) for n, m in mains(ctx).items()
    )

    spark = h.restore("r1")
    ctx = h.context(2, 2, work="order")
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    q(spark, UPDATE_SITE_Q, table=ctx.fq("dim_site"), branch=ctx.branch)
    refused = "branch head" in refusal_of(lambda: step(ctx, "commit"))
    checks["a branch changed after the reconcile is refused at the commit"] = refused and (reader_view(ctx) or {}).get("run_id") == run_id(1)
    spark = h.restore("r1")
    ctx = h.context(2, 2, work="order2")
    run_steps(ctx, ("candidates", "reconcile"))
    no_backup = refuses(lambda: step(ctx, "commit"))
    checks["the commit is refused without the backup record"] = no_backup
    run_steps(ctx, ("backup",))
    backup = publish.read_record(ctx.path("backup.json"))[0]
    publish.write_record(ctx.path("backup.json"), {**backup, "reconcile_sha256": "0" * 64})
    stale = refuses(lambda: step(ctx, "commit"))
    checks["the commit is refused when the backup record names another reconcile record"] = stale
    publish.write_record(ctx.path("backup.json"), {**backup, "read_back": False})
    unread = refuses(lambda: step(ctx, "commit"))
    checks["the commit is refused when the backup was not read back"] = unread
    checks["control: an untouched candidate passes the reconcile, the backup and the commit"] = control_commit_succeeds(h)
    return checks


def control_commit_succeeds(h: Harness) -> bool:
    """The valid-input control of the commit cases: on the first set, run 2 passes all four steps and is the published head."""
    h.restore("r1")
    ctx = h.context(2, 2, work="control_commit")
    run_steps(ctx)
    return (reader_view(ctx) or {}).get("run_id") == run_id(2)


def main_moved_refused(h: Harness) -> Check:
    """Another writer moves main of one table after the candidates; the commit moves no table and keeps the candidates."""
    committed_baseline(h)
    spark = h.restore("r1")
    ctx = h.context(2, 2)
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    view_before = reader_view(ctx)
    q(spark, INSERT_SITE_Q, table=ctx.fq("dim_site"))
    moved = mains(ctx)
    refused = "main moved" in refusal_of(lambda: step(ctx, "commit"))
    return {
        "the commit is refused with the reason": refused,
        "no table moved (main heads equal the heads after the other writer's insert)": mains(ctx) == moved,
        "publish_runs still names the first run": (reader_view(ctx) or {}).get("run_id") == run_id(1) and reader_view(ctx)["set"] == view_before["set"],
        "the candidates stay on the branches": all(ctx.branch in publish.table_refs(ctx, n) for n in TEST_PLAN.tables),
        "control: when no other writer moved main the same commit succeeds": control_commit_succeeds(h),
    }


def ref_heads(ctx: Context) -> dict[str, dict[str, tuple[str, int]]]:
    """Every ref of each table: its type (branch or tag) and its snapshot ID, by name."""
    return {n: {str(row[0]): (str(row[1]), int(row[2])) for row in q(ctx.spark, REFS_Q, table=ctx.fq(n)).collect()} for n in ctx.plan.tables}


def ref_names(ctx: Context) -> dict[str, set[str]]:
    return {n: set(refs) for n, refs in ref_heads(ctx).items()}


def candidate_set(ctx: Context) -> dict[str, int]:
    tables = publish.read_record(ctx.path("candidates.json"))[0]["tables"]
    return {n: int(tables[n]["candidate_snapshot_id"]) for n in tables}


def branch_moved_before_ff(h: Harness) -> Check:
    """The run's branch moves after the commit's checks and before the commit of one table; main still lands on the reconciled candidate. The moved branch
    is another writer's now: the commit leaves it at its head and names it, and drops the run's branch of every other table."""
    committed_baseline(h)
    checks = h.begin()
    spark = h.restore("r1")
    ctx = h.context(2, 2, work="branch_moved")
    want = expected_content(ctx)
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    candidates = candidate_set(ctx)
    refs_before = ref_names(ctx)
    moved: dict[str, int] = {}

    def move_branch() -> None:
        q(spark, UPDATE_AMOUNT_Q, table=ctx.fq("fct_visit"), branch=ctx.branch)
        moved["fct_visit"] = publish.table_refs(ctx, "fct_visit")[ctx.branch]

    ctx = replace(ctx, faults=Faults(actions={"commit:before_ff:fct_visit": move_branch}))
    result: dict[str, Any] = {}
    error = refusal_of(lambda: result.update(step(ctx, "commit")), (Exception,))
    checks["the other writer moved the run's branch after the checks"] = moved.get("fct_visit") not in (None, candidates["fct_visit"])
    checks["the commit completes"] = error == ""
    checks["main of the moved table is not at the moved head"] = mains(ctx)["fct_visit"] != moved.get("fct_visit")
    checks["main of every table is at the reconciled candidate"] = mains(ctx) == candidates
    view = reader_view(ctx)
    checks["the run's publish_runs row names the candidate set with the export's content"] = (
        view.get("run_id") == run_id(2) and view.get("set") == candidates and view.get("content") == want
    )
    checks["each other table holds main and the refs it held before, without the run's branch"] = all(
        ref_names(ctx)[n] == (refs - {ctx.branch}) | {"main"} for n, refs in refs_before.items() if n != "fct_visit"
    )
    checks["the moved branch is left at its head and the result names it"] = ref_heads(ctx)["fct_visit"].get(ctx.branch, ("", 0))[1] == moved.get(
        "fct_visit"
    ) and result.get("branches_left") == {"fct_visit": moved.get("fct_visit")}
    return checks


def main_moved_before_ff(h: Harness) -> Check:
    """Control: another writer commits to main of one table after the commit's checks and before its commit; the commit fails and main keeps that commit.

    The old fast-forward refused this too (the candidate does not descend from the other writer's snapshot), so this case does not tell the old commit from the
    new; ``rollback_before_commit`` does."""
    committed_baseline(h)
    checks = h.begin()
    spark = h.restore("r1")
    ctx = h.context(2, 2, work="main_moved_ff")
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    view_before = reader_view(ctx)
    refs_before = ref_names(ctx)
    other: dict[str, int] = {}

    def other_commit() -> None:
        q(spark, INSERT_SITE_Q, table=ctx.fq("dim_site"))
        head = publish.main_head(ctx, "dim_site")
        if head is not None:
            other["dim_site"] = head

    ctx = replace(ctx, faults=Faults(actions={"commit:before_ff:dim_site": other_commit}))
    error = refusal_of(lambda: step(ctx, "commit"), (Exception,))
    checks["the other writer committed to main after the checks"] = other.get("dim_site") not in (None, view_before["set"]["dim_site"])
    checks["the commit fails"] = error != ""
    checks["main of the table keeps the other writer's commit"] = publish.main_head(ctx, "dim_site") == other.get("dim_site")
    checks["publish_runs still names the first run"] = reader_view(ctx) == view_before
    checks["no ref was added or dropped"] = ref_names(ctx) == refs_before
    return checks


def rollback_at(h: Harness, checks: Check, point: str) -> None:
    """Run 2's commit with another writer rolling main of dim_site back to an ancestor at ``point``; the checks are labelled with the point."""
    label = point.split(":")[1]
    spark = h.restore("r1")
    ctx = h.context(2, 2, work=f"rollback_{label}")
    ancestor = publish.main_head(ctx, "dim_site")
    q(spark, INSERT_SITE_Q, table=ctx.fq("dim_site"))
    base = publish.main_head(ctx, "dim_site")
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    view_before = reader_view(ctx)
    refs_before = ref_names(ctx)
    rolled: dict[str, int | None] = {}

    def roll_back() -> None:
        q(spark, ROLLBACK_Q, namespace=ctx.namespace, name="dim_site", snapshot=ancestor)
        rolled["dim_site"] = publish.main_head(ctx, "dim_site")

    racing = replace(ctx, faults=Faults(actions={point: roll_back}))
    failure: Exception | None = None
    try:
        step(racing, "commit")
    except Exception as error:
        failure = error
    checks[f"[{label}] main had an ancestor before the other writer's insert"] = ancestor is not None and ancestor != base
    checks[f"[{label}] the other writer rolled main back to the ancestor after the checks"] = rolled.get("dim_site") == ancestor
    checks[f"[{label}] the commit fails with a publish refusal"] = isinstance(failure, PublishError)
    checks[f"[{label}] main of the table stays at the rolled-back snapshot"] = publish.main_head(ctx, "dim_site") == ancestor
    checks[f"[{label}] no publish_runs row is written: readers still get the first run"] = reader_view(ctx) == view_before
    checks[f"[{label}] no ref was added or dropped"] = ref_names(ctx) == refs_before
    if label == "before_cas":
        checks[f"[{label}] the refusal keeps the commit's own error, named and chained"] = (
            failure is not None and "CommitFailedException" in str(failure) and failure.__cause__ is not None
        )
    rerun = refusal_of(lambda: step(ctx, "commit"))
    checks[f"[{label}] a rerun refuses at its checks"] = "main moved" in rerun
    checks[f"[{label}] after the rerun main stays rolled back and no ref was added or dropped"] = (
        publish.main_head(ctx, "dim_site") == ancestor and ref_names(ctx) == refs_before
    )


def rollback_before_commit(h: Harness) -> Check:
    """Another writer rolls main of one table back to an ancestor after the commit's checks: before the table's commit starts and between the commit's
    compare and its swap. The commit fails with its own error, main stays at the rolled-back snapshot, no publish_runs row is written and no ref is added or
    dropped; a rerun refuses at its checks and changes nothing.

    The old fast-forward moved main from the ancestor to the candidate, because Iceberg checks only that main is an ancestor of the target."""
    committed_baseline(h)
    checks = h.begin()
    for point in ("commit:before_ff:dim_site", "commit:before_cas:dim_site"):
        rollback_at(h, checks, point)
    return checks


def parent_of(ctx: Context, name: str, snapshot: int) -> int | None:
    rows = q(ctx.spark, PARENT_Q, table=ctx.fq(name), snapshot=snapshot).collect()
    return None if not rows or rows[0][0] is None else int(rows[0][0])


def sibling_candidate_refused(h: Harness) -> Check:
    """Another writer resets the run's branch of one table to an ancestor A of main's B before the merge, so the candidate descends from A and not from B.
    Reconcile passes on content, but the commit refuses before any table moves: main stays at B, no publish_runs row is written and the run's branches stay.
    ``commit_main`` refuses the same swap on its own refreshed metadata.

    Before the ancestry check the compare-and-swap moved main from B to the candidate and dropped B's commit from main."""
    committed_baseline(h)
    checks = h.begin()
    checks["control: when the branch is not reset the same commit succeeds"] = control_commit_succeeds(h)
    spark = h.restore("r1")
    ctx = h.context(2, 2, work="sibling")
    ancestor = publish.main_head(ctx, "dim_site")
    q(spark, INSERT_SITE_Q, table=ctx.fq("dim_site"))
    base = publish.main_head(ctx, "dim_site")

    def reset_branch() -> None:
        q(spark, REPLACE_BRANCH_Q, table=ctx.fq("dim_site"), branch=ctx.branch, snapshot=ancestor)

    step(replace(ctx, faults=Faults(actions={"candidates:after_branch:dim_site": reset_branch})), "candidates")
    run_steps(ctx, ("reconcile", "backup"))
    candidate = candidate_set(ctx)["dim_site"]
    heads_before = mains(ctx)
    view_before = reader_view(ctx)
    refs_before = ref_heads(ctx)
    checks["main had an ancestor before the other writer's insert"] = ancestor is not None and ancestor != base
    checks["the candidate's parent is the ancestor, not main's head"] = parent_of(ctx, "dim_site", candidate) == ancestor
    checks["reconcile passed: main is unchanged and the candidate holds the export"] = publish.read_record(ctx.path("reconcile.json"))[0]["pass"] is True
    error = refusal_of(lambda: step(ctx, "commit"), (PublishError,))
    checks["the commit is refused and names the table and the ancestry"] = "dim_site" in error and "ancestor" in error
    checks["no table's main moved"] = mains(ctx) == heads_before
    checks["no publish_runs row is written: readers still get the first run"] = reader_view(ctx) == view_before
    checks["no ref was added, dropped or moved"] = ref_heads(ctx) == refs_before
    direct = refusal_of(lambda: publish.commit_main(ctx, "dim_site", base, candidate), (PublishError,))
    checks["commit_main alone refuses the swap from main's head to the sibling candidate"] = "ancestor" in direct
    checks["after both refusals main of the table is still at its head"] = publish.main_head(ctx, "dim_site") == base
    return checks


def swap_applied_branch_moved(h: Harness) -> Check:
    """The catalog applies the swap of one table but the commit reports a failure (a lost response), and another writer then moves that table's run branch.
    A rerun accepts the table whose main already equals its verified candidate, moves the rest and writes one publish_runs row; it leaves the moved branch at
    its head and names it in the result.

    Before the fix the rerun refused because the moved branch head differed from the candidate, although main was already at the candidate."""
    committed_baseline(h)
    checks = h.begin()
    spark = h.restore("r1")
    ctx = h.context(2, 2, work="swap_applied")
    want = expected_content(ctx)
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    candidates = candidate_set(ctx)
    moved: dict[str, int] = {}

    def move_branch() -> None:
        q(spark, UPDATE_SITE_Q, table=ctx.fq("dim_site"), branch=ctx.branch)
        moved["dim_site"] = publish.table_refs(ctx, "dim_site")[ctx.branch]

    point = "commit:after_ff:dim_site"
    lost = replace(ctx, faults=Faults(points=frozenset({point}), actions={point: move_branch}))
    failure = refusal_of(lambda: step(lost, "commit"), (InjectedFault,))
    checks["the first commit swapped main of the table and then reported a failure"] = failure == point and mains(ctx)["dim_site"] == candidates["dim_site"]
    checks["the other writer moved the run's branch of the table off the candidate"] = moved.get("dim_site") not in (None, candidates["dim_site"])
    checks["no publish_runs row after the failed commit"] = (reader_view(ctx) or {}).get("run_id") == run_id(1)
    result: dict[str, Any] = {}
    rerun = refusal_of(lambda: result.update(step(ctx, "commit")), (Exception,))
    checks["the rerun completes"] = rerun == ""
    checks["main of every table is at the reconciled candidate"] = mains(ctx) == candidates
    view = reader_view(ctx)
    checks["one publish_runs row of the run names the candidate set with the export's content"] = (
        [r["run_id"] for r in publish.published_runs(ctx)].count(run_id(2)) == 1
        and view.get("run_id") == run_id(2)
        and view.get("set") == candidates
        and view.get("content") == want
    )
    refs = ref_heads(ctx)
    checks["the moved branch is left at its head"] = refs["dim_site"].get(ctx.branch, ("", 0))[1] == moved.get("dim_site")
    checks["the result names the branch it left"] = result.get("branches_left") == {"dim_site": moved.get("dim_site")}
    checks["the other tables' run branches are dropped"] = all(ctx.branch not in refs[n] for n in ctx.plan.tables if n != "dim_site")
    return checks


class FailingOperations:
    """Table operations whose refresh is the real one and whose commit raises a real Java exception whose message carries ``COMMIT_MARKER``, as a REST
    response body would."""

    def __init__(self, spark: Any, real: Any) -> None:
        self.spark = spark
        self.real = real

    def refresh(self) -> Any:
        return self.real.refresh()

    def commit(self, base: Any, updated: Any) -> None:
        self.spark._jvm.java.util.Objects.requireNonNull(None, f"409 Conflict: {{'message': '{COMMIT_MARKER}'}}")


def commit_error_text(h: Harness) -> Check:
    """A commit of main that fails with an exception whose message carries a response body: the refusal names the table and the exception's class only, the
    message stays out of it and the exception stays chained. Main does not move and no publish_runs row is written."""
    committed_baseline(h)
    checks = h.begin()
    h.restore("r1")
    ctx = h.context(2, 2, work="commit_error")
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    heads_before = mains(ctx)
    view_before = reader_view(ctx)
    real = publish.iceberg_table

    def failing(ctx: Context, name: str) -> Any:
        table = real(ctx, name)
        return SimpleNamespace(operations=lambda: FailingOperations(ctx.spark, table.operations()))

    failure: Exception | None = None
    publish.iceberg_table = failing
    try:
        step(ctx, "commit")
    except Exception as error:
        failure = error
    finally:
        publish.iceberg_table = real
    text = str(failure)
    cause = failure.__cause__ if failure is not None else None
    checks["the commit fails with a publish refusal"] = isinstance(failure, PublishError)
    checks["the chained exception carries the marker"] = cause is not None and COMMIT_MARKER in str(cause)
    checks["the refusal text does not carry the marker"] = COMMIT_MARKER not in text
    checks["the refusal names the table and the exception's class"] = "bridge_pair" in text and "NullPointerException" in text
    checks["the refusal names the class without its package"] = "java.lang" not in text
    checks["no table's main moved"] = mains(ctx) == heads_before
    checks["no publish_runs row is written"] = reader_view(ctx) == view_before
    return checks


class RefreshFailingOperations:
    """Table operations whose refresh raises a real Java exception whose message carries ``COMMIT_MARKER``, as a catalog load error body would."""

    def __init__(self, spark: Any) -> None:
        self.spark = spark

    def refresh(self) -> Any:
        self.spark._jvm.java.util.Objects.requireNonNull(None, f"500 Server Error: {{'message': '{COMMIT_MARKER}'}}")

    def commit(self, base: Any, updated: Any) -> None:
        raise AssertionError("no commit is reached when the metadata read fails")


def metadata_read_error_text(h: Harness) -> Check:
    """A metadata read in the commit path fails with an exception whose message carries a response body: the refusal names the table and the exception's
    class only, the message stays out of it and the exception stays chained. Main does not move and no publish_runs row is written.

    Before the fix the ancestry check's refresh let the raw exception, with its message, reach the command line."""
    committed_baseline(h)
    checks = h.begin()
    h.restore("r1")
    ctx = h.context(2, 2, work="read_error")
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    heads_before = mains(ctx)
    view_before = reader_view(ctx)
    real = publish.iceberg_table

    def failing(ctx: Context, name: str) -> Any:
        return SimpleNamespace(operations=lambda: RefreshFailingOperations(ctx.spark))

    failure: Exception | None = None
    publish.iceberg_table = failing
    try:
        step(ctx, "commit")
    except Exception as error:
        failure = error
    finally:
        publish.iceberg_table = real
    text = str(failure)
    cause = failure.__cause__ if failure is not None else None
    checks["the commit fails with a publish refusal"] = isinstance(failure, PublishError)
    checks["the chained exception carries the marker"] = cause is not None and COMMIT_MARKER in str(cause)
    checks["the refusal text does not carry the marker"] = COMMIT_MARKER not in text
    checks["the refusal names a table and the exception's class"] = any(n in text for n in TEST_PLAN.tables) and "NullPointerException" in text
    checks["the refusal names the class without its package"] = "java.lang" not in text
    checks["no table's main moved"] = mains(ctx) == heads_before
    checks["no publish_runs row is written"] = reader_view(ctx) == view_before
    return checks


class RecordingOperations:
    """Table operations that pass every call to the real ones and keep the base and updated metadata of each commit."""

    def __init__(self, real: Any, commits: list[tuple[Any, Any]]) -> None:
        self.real = real
        self.commits = commits

    def refresh(self) -> Any:
        return self.real.refresh()

    def commit(self, base: Any, updated: Any) -> None:
        self.commits.append((base, updated))
        self.real.commit(base, updated)


def asserts_branch_at(ctx: Context, base: Any, updated: Any, branch: str, snapshot: int) -> bool:
    """True when the commit removes ``branch`` and the requirements a REST catalog checks for it include that ``branch`` is still at ``snapshot``."""
    requirements = ctx.spark._jvm.org.apache.iceberg.UpdateRequirements.forUpdateTable(base, updated.changes())
    asserted = [
        (str(r.refName()), None if r.snapshotId() is None else int(r.snapshotId()))
        for r in requirements
        if str(r.getClass().getSimpleName()) == "AssertRefSnapshotID"
    ]
    return base.ref(branch) is not None and updated.ref(branch) is None and (branch, snapshot) in asserted


def branch_moved_before_drop(h: Harness) -> Check:
    """Another writer moves the run's branch of one table after the commit's clean-up read it at the candidate and before its removal. The removal fails
    and the branch survives at the other writer's head, named in the result; every other table's branch is removed by a catalog commit that requires the
    branch to be still at the candidate (the REST requirement ``assert-ref-snapshot-id``), and a rerun names the branch it left.

    Before the fix the clean-up dropped the branch by name (``DROP BRANCH``), so the other writer's snapshot was lost and the result named nothing."""
    committed_baseline(h)
    checks = h.begin()
    spark = h.restore("r1")
    ctx = h.context(2, 2, work="drop_race")
    want = expected_content(ctx)
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    candidates = candidate_set(ctx)
    moved: dict[str, int] = {}

    def move_branch() -> None:
        q(spark, UPDATE_AMOUNT_Q, table=ctx.fq("fct_visit"), branch=ctx.branch)
        moved["fct_visit"] = publish.table_refs(ctx, "fct_visit")[ctx.branch]

    real = publish.iceberg_table
    commits: dict[str, list[tuple[Any, Any]]] = {n: [] for n in TEST_PLAN.tables}

    def recording(ctx: Context, name: str) -> Any:
        table = real(ctx, name)
        return SimpleNamespace(operations=lambda: RecordingOperations(table.operations(), commits[name]))

    racing = replace(ctx, faults=Faults(actions={"commit:before_drop:fct_visit": move_branch}))
    result: dict[str, Any] = {}
    publish.iceberg_table = recording
    try:
        error = refusal_of(lambda: result.update(step(racing, "commit")), (Exception,))
    finally:
        publish.iceberg_table = real
    refs = ref_heads(ctx)
    checks["the other writer moved the run's branch before its removal"] = moved.get("fct_visit") not in (None, candidates["fct_visit"])
    checks["the commit completes"] = error == ""
    checks["main of every table is at the reconciled candidate"] = mains(ctx) == candidates
    view = reader_view(ctx)
    checks["the run's publish_runs row names the candidate set with the export's content"] = (
        view.get("run_id") == run_id(2) and view.get("set") == candidates and view.get("content") == want
    )
    checks["the moved branch survives at the other writer's head"] = refs["fct_visit"].get(ctx.branch, ("", 0))[1] == moved.get("fct_visit")
    checks["the result names the branch it left"] = result.get("branches_left") == {"fct_visit": moved.get("fct_visit")}
    checks["the other tables' run branches are removed"] = all(ctx.branch not in refs[n] for n in ctx.plan.tables if n != "fct_visit")
    checks["each removal is a catalog commit that requires the branch at the candidate"] = all(
        any(asserts_branch_at(ctx, base, updated, ctx.branch, candidates[n]) for base, updated in commits[n]) for n in ctx.plan.tables if n != "fct_visit"
    )
    again: dict[str, Any] = {}
    rerun = refusal_of(lambda: again.update(step(ctx, "commit")), (Exception,))
    checks["a rerun reports the run as committed, names the branch it left and changes no ref"] = (
        rerun == "" and again.get("already_committed") is True and again.get("branches_left") == result.get("branches_left") and ref_heads(ctx) == refs
    )
    return checks


def raise_from_java(spark: Any) -> None:
    """Raise a real Java exception whose message carries ``COMMIT_MARKER``, as a catalog error body would."""
    spark._jvm.java.util.Objects.requireNonNull(None, f"503 Service Unavailable: {{'message': '{COMMIT_MARKER}'}}")


class BrokenSpark:
    """A Spark session on which one kind of call fails: a ``call`` (``sql``, ``table``, ``createDataFrame``, ``parquet`` or ``tableExists``) whose first
    argument holds ``part`` raises a real Java exception with ``COMMIT_MARKER`` in its message, after the first ``passing`` of them. Every other call goes to
    the real session, except ``stop``: the session outlives a command line step that runs on it."""

    def __init__(self, real: Any, call: str = "", part: str = "", passing: int = 0) -> None:
        self.real = real
        self.call = call
        self.part = part
        self.passing = passing
        self.read = SimpleNamespace(parquet=self.breakable("parquet", real.read.parquet))
        self.catalog = SimpleNamespace(tableExists=self.breakable("tableExists", real.catalog.tableExists))

    def breakable(self, call: str, real: Callable[..., Any]) -> Callable[..., Any]:
        def run(first: Any, *args: Any, **kwargs: Any) -> Any:
            if call == self.call and self.part in str(first):
                self.passing -= 1
                if self.passing < 0:
                    raise_from_java(self.real)
            return real(first, *args, **kwargs)

        return run

    def __getattr__(self, name: str) -> Any:
        found = getattr(self.real, name)
        return self.breakable(name, found) if name == self.call else found

    def stop(self) -> None:
        return None


def refs_read_error_text(h: Harness) -> Check:
    """A read of a table's refs in the commit path (``main_head``, ``table_refs``) fails with an exception whose message carries a response body: the
    refusal names the table and the exception's class only, the message stays out of it and the exception stays chained. Main does not move and no
    publish_runs row is written."""
    committed_baseline(h)
    checks = h.begin()
    h.restore("r1")
    ctx = h.context(2, 2, work="refs_error")
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    heads_before = mains(ctx)
    view_before = reader_view(ctx)
    failure: Exception | None = None
    try:
        step(replace(ctx, spark=BrokenSpark(ctx.spark, "sql", ".refs")), "commit")
    except Exception as error:
        failure = error
    text = str(failure)
    cause = failure.__cause__ if failure is not None else None
    checks["the commit fails with a publish refusal"] = isinstance(failure, PublishError)
    checks["the chained exception carries the marker"] = cause is not None and COMMIT_MARKER in str(cause)
    checks["the refusal text does not carry the marker"] = COMMIT_MARKER not in text
    checks["the refusal names a table and the exception's class"] = any(n in text for n in TEST_PLAN.tables) and "NullPointerException" in text
    checks["no table's main moved"] = mains(ctx) == heads_before
    checks["no publish_runs row is written"] = reader_view(ctx) == view_before
    return checks


class BrokenMetadata:
    """Refreshed table metadata on which the method ``lookup`` raises a real Java exception with ``COMMIT_MARKER`` in its message, after the first ``passing``
    calls that ``calls`` counts over several refreshes. Every other attribute is the real metadata's."""

    def __init__(self, spark: Any, real: Any, lookup: str, passing: int = 0, calls: list[str] | None = None) -> None:
        self.spark = spark
        self.real = real
        self.lookup = lookup
        self.passing = passing
        self.calls = [] if calls is None else calls

    def __getattr__(self, name: str) -> Any:
        found = getattr(self.real, name)
        if name != self.lookup:
            return found

        def run(*args: Any) -> Any:
            self.calls.append(name)
            if len(self.calls) > self.passing:
                raise_from_java(self.spark)
            return found(*args)

        return run


class CleanupFailingOperations:
    """Table operations that pass every call to the real ones until ``state["failing"]`` is set; from then on the commit raises a real Java exception whose
    message carries ``COMMIT_MARKER``, and so does the refresh, or (with ``state["refresh_passes"]``) the ``ref`` lookup of the refreshed metadata."""

    def __init__(self, spark: Any, real: Any, state: dict[str, bool]) -> None:
        self.spark = spark
        self.real = real
        self.state = state

    def refresh(self) -> Any:
        if self.state["failing"] and self.state.get("refresh_passes"):
            return BrokenMetadata(self.spark, self.real.refresh(), "ref")
        if self.state["failing"]:
            self.spark._jvm.java.util.Objects.requireNonNull(None, f"500 Server Error: {{'message': '{COMMIT_MARKER}'}}")
        return self.real.refresh()

    def commit(self, base: Any, updated: Any) -> None:
        if self.state["failing"]:
            self.spark._jvm.java.util.Objects.requireNonNull(None, f"409 Conflict: {{'message': '{COMMIT_MARKER}'}}")
        self.real.commit(base, updated)


class OperationsProxy:
    """A table whose ``operations()`` are ``CleanupFailingOperations``; every other attribute is the real table's."""

    def __init__(self, spark: Any, table: Any, state: dict[str, bool]) -> None:
        self.spark = spark
        self.table = table
        self.state = state

    def __getattr__(self, name: str) -> Any:
        return getattr(self.table, name)

    def operations(self) -> Any:
        return CleanupFailingOperations(self.spark, self.table.operations(), self.state)


def branch_cleanup_read_error(h: Harness) -> Check:
    """After every main moved, the conditional removal of one table's run branch fails and the read of that branch that follows fails too. Main is right, so
    the commit still writes the run's publish_runs row and its receipt, and names the table whose branch it could not clean up, without the response body.
    A rerun names the branch that was left."""
    return cleanup_lookup_failure(h, "cleanup_error", refresh_passes=False)


def branch_cleanup_ref_error(h: Harness) -> Check:
    """As ``branch_cleanup_read_error``, but the refresh after the failed removal passes and the lookup of the branch in the
    refreshed metadata fails. The commit still writes the row and names the table among the branches whose clean-up is unknown."""
    return cleanup_lookup_failure(h, "cleanup_ref_error", refresh_passes=True)


def branch_cleanup_first_lookup_error(h: Harness) -> Check:
    """The lookup of one table's run branch fails before its removal is tried. Every main is right by then, so the commit writes the row and names the table
    among the branches whose clean-up is unknown."""
    return cleanup_lookup_failure(h, "cleanup_first_lookup", refresh_passes=True, point="commit:after_ff:fct_visit")


def cleanup_lookup_failure(h: Harness, work: str, *, refresh_passes: bool, point: str = "commit:before_drop:fct_visit") -> Check:
    committed_baseline(h)
    checks = h.begin()
    h.restore("r1")
    ctx = h.context(2, 2, work=work)
    want = expected_content(ctx)
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    candidates = candidate_set(ctx)
    state = {"failing": False, "refresh_passes": refresh_passes}
    real = publish.iceberg_table

    def failing(ctx: Context, name: str) -> Any:
        table = real(ctx, name)
        return OperationsProxy(ctx.spark, table, state) if name == "fct_visit" else table

    racing = replace(ctx, faults=Faults(actions={point: lambda: state.update(failing=True)}))
    result: dict[str, Any] = {}
    publish.iceberg_table = failing
    try:
        error = refusal_of(lambda: result.update(step(racing, "commit")), (Exception,))
    finally:
        publish.iceberg_table = real
        state["failing"] = False
    checks["the commit completes"] = error == ""
    checks["main of every table is at the reconciled candidate"] = mains(ctx) == candidates
    view = reader_view(ctx)
    checks["the run's publish_runs row names the candidate set with the export's content"] = (
        view.get("run_id") == run_id(2) and view.get("set") == candidates and view.get("content") == want
    )
    checks["the commit receipt is written"] = ctx.path("commit.json").is_file()
    unknown = result.get("branches_unknown", {})
    checks["the result names the table whose branch clean-up failed"] = isinstance(unknown, dict) and set(unknown) == {"fct_visit"}
    checks["the result does not carry the marker"] = COMMIT_MARKER not in json.dumps(result)
    refs = ref_heads(ctx)
    checks["the other tables' run branches are removed"] = all(ctx.branch not in refs[n] for n in ctx.plan.tables if n != "fct_visit")
    again: dict[str, Any] = {}
    rerun = refusal_of(lambda: again.update(step(ctx, "commit")), (Exception,))
    checks["a rerun reports the run as committed and names the branch left at the candidate"] = (
        rerun == "" and again.get("already_committed") is True and again.get("branches_left") == {"fct_visit": candidates["fct_visit"]}
    )
    return checks


def branch_moved_after_recovery(h: Harness) -> Check:
    """A committed run left its moved branch of one table; another writer then moves that branch again, which writes a new metadata file of the table while
    main stays at the committed snapshot. A rerun of the commit reports the run as committed and names the branch at its new head, and keeps the stored
    recovery snapshot unchanged."""
    committed_baseline(h)
    checks = h.begin()
    spark = h.restore("r1")
    ctx = h.context(2, 2, work="moved_after_recovery")
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    candidates = candidate_set(ctx)

    def move_branch() -> None:
        q(spark, UPDATE_AMOUNT_Q, table=ctx.fq("fct_visit"), branch=ctx.branch)

    racing = replace(ctx, faults=Faults(actions={"commit:before_drop:fct_visit": move_branch}))
    first = refusal_of(lambda: step(racing, "commit"), (Exception,))
    stored = ctx.store.get(publish.committed_name(ctx.run_id)) if ctx.store is not None else None
    file_before = publish.metadata_file(ctx, "fct_visit")
    move_branch()
    moved = publish.table_refs(ctx, "fct_visit").get(ctx.branch)
    checks["the first commit completes and leaves the moved branch"] = first == "" and stored is not None
    checks["the second move writes a new metadata file and leaves main at the candidate"] = (
        publish.metadata_file(ctx, "fct_visit") != file_before and mains(ctx) == candidates
    )
    again: dict[str, Any] = {}
    rerun = refusal_of(lambda: again.update(step(ctx, "commit")), (Exception,))
    checks["a rerun reports the run as committed"] = rerun == "" and again.get("already_committed") is True
    checks["the rerun names the branch at its new head"] = again.get("branches_left") == {"fct_visit": moved}
    checks["the stored recovery snapshot is unchanged"] = ctx.store is not None and ctx.store.get(publish.committed_name(ctx.run_id)) == stored
    checks["main of every table is still at the candidate"] = mains(ctx) == candidates
    return checks


def foreign_refs_survive(h: Harness) -> Check:
    """Another writer's branch and tag whose names are the run's branch, an underscore and 16 hex digits survive a commit, and the commit adds no ref: each
    table ends with main and the refs it held before, without the run's branch. A rerun changes no ref."""
    committed_baseline(h)
    checks = h.begin()
    spark = h.restore("r1")
    ctx = h.context(2, 2, work="foreign_refs")
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    candidates = candidate_set(ctx)
    lookalike = f"{ctx.branch}_{'a1' * 8}"
    q(spark, BRANCH_Q, table=ctx.fq("dim_site"), branch=lookalike)
    q(spark, TAG_Q, table=ctx.fq("fct_visit"), tag=lookalike)
    before = ref_heads(ctx)
    checks["the other writer's branch and tag are in place before the commit"] = (
        before["dim_site"].get(lookalike, ("", 0))[0] == "BRANCH" and before["fct_visit"].get(lookalike, ("", 0))[0] == "TAG"
    )
    error = refusal_of(lambda: step(ctx, "commit"), (Exception,))
    after = ref_heads(ctx)
    checks["the commit completes"] = error == ""
    checks["main of every table is at the reconciled candidate"] = mains(ctx) == candidates
    checks["the other writer's branch survives at its snapshot"] = after["dim_site"].get(lookalike) == before["dim_site"][lookalike]
    checks["the other writer's tag survives at its snapshot"] = after["fct_visit"].get(lookalike) == before["fct_visit"][lookalike]
    checks["each table holds main and the refs it held before, without the run's branch"] = {n: set(refs) for n, refs in after.items()} == {
        n: (set(refs) - {ctx.branch}) | {"main"} for n, refs in before.items()
    }
    again: dict[str, Any] = {}
    rerun = refusal_of(lambda: again.update(step(ctx, "commit")), (Exception,))
    checks["a rerun reports the run as committed and changes no ref"] = rerun == "" and again.get("already_committed") is True and ref_heads(ctx) == after
    return checks


def export_and_consumer(h: Harness) -> Check:
    """A changed export file, a consumer result for another digest or a missing export writes nothing to the catalog."""
    checks = h.begin()
    h.fresh()
    flipped = h.context(3, 1, work="flip")
    file = flipped.path("export") / "fct_visit.parquet"
    data = bytearray(file.read_bytes())
    data[len(data) // 2] ^= 0xFF
    file.write_bytes(bytes(data))
    refused = "changed after the consumer wrote it" in refusal_of(lambda: step(flipped, "candidates"))
    checks["an export file changed after the consumer wrote it is refused"] = refused
    forged = h.context(3, 1, work="forged")
    result = publish.read_record(forged.path("consumer_result.json"))[0]
    rewrite_result(forged, in_container_sha256="1" * 64)
    refused = "rejected" in refusal_of(lambda: step(bound(forged), "candidates"))
    checks["a consumer result for another digest is refused"] = refused
    rejected = h.context(3, 1, work="rejected")
    publish.remove_tree(rejected.path("export"))
    publish.write_record(rejected.path("consumer_result.json"), {**result, "exported": False, "manifest_sha256": None, "in_container_sha256": "2" * 64})
    refused = refuses(lambda: step(bound(rejected), "candidates"))
    checks["a rejected consumer result with no export is refused"] = refused
    other_run = h.context(3, 1, work="other_run")
    wrong = replace(other_run, run_id=run_id(4), store=None)
    refused = refuses(lambda: step(wrong, "candidates"))
    checks["an export of another run is refused"] = refused
    checks["no table, namespace content or branch was written by any refusal"] = (
        not h.warehouse.exists() or not any((h.warehouse / "gold_e2e").glob("*")) if (h.warehouse / "gold_e2e").exists() else True
    )
    h.fresh()
    untouched = h.context(3, 1, work="untouched")
    checks["control: an untouched export is accepted by the candidates step"] = not step_refused(untouched, "candidates")
    good = {"run_id": run_id(3), "in_container_sha256": "a" * 64, "expected_sha256": "a" * 64, "exported": True, "manifest_sha256": "b" * 64}
    accept_ok = not refuses(lambda: publish.accept_consumer(good, {"sha256": "a" * 64}, run_id(3)))
    checks["the one acceptance rule accepts a result that matches completion"] = accept_ok
    for label, variant, completion in (
        ("a digest mismatch with completion", good, {"sha256": "c" * 64}),
        ("an in-container digest that differs", {**good, "in_container_sha256": "c" * 64}, {"sha256": "a" * 64}),
        ("an expected digest that differs", {**good, "expected_sha256": "c" * 64}, {"sha256": "a" * 64}),
        ("another run's result", {**good, "run_id": run_id(4)}, {"sha256": "a" * 64}),
        ("a non-export", {**good, "exported": False, "manifest_sha256": None}, {"sha256": "a" * 64}),
        ("a record with no digest", good, {}),
    ):
        checks[f"the one acceptance rule rejects {label}"] = rule_rejects(variant, completion)
    return checks


def namespace_guard(h: Harness) -> Check:
    """A publish writes only the contract's tables in its mode's namespace; anything else is refused before a statement runs."""
    h.fresh()
    checks = h.begin()
    ctx = h.context(1, 1, work="guard")
    for name in ("not_in_contract", "x; DROP TABLE y", "`quoted`"):
        checks[f"a table named {name!r} is refused"] = fq_refused(ctx, name)
    refused = refuses(lambda: Context(h.spark, TEST_PLAN, run_id(1), "root", ctx.publish_dir, ctx.sealed_sha256))
    checks["an unknown mode is refused"] = refused
    refused = refuses(lambda: Context(h.spark, TEST_PLAN, "run1", MODE, ctx.publish_dir, ctx.sealed_sha256))
    checks["a run ID outside the pattern is refused"] = refused
    real = h.context(1, 1, mode="real", work="guard_real")
    run_steps(real)
    spaces = {str(r[0]) for r in q(h.spark, SHOW_SPACES).collect()}
    checks["a real-mode publish writes the gold namespace only"] = (
        "gold" in spaces and "gold_e2e" not in spaces and all_tables(real) == set(TEST_PLAN.tables) | {TEST_PLAN.runs_table}
    )
    fixture = h.context(2, 2, work="guard_fixture")
    run_steps(fixture)
    checks["a publish_fixture publish writes gold_e2e and leaves gold as it was"] = (
        "gold_e2e" in {str(r[0]) for r in q(h.spark, SHOW_SPACES).collect()}
        and (reader_view(real) or {}).get("run_id") == run_id(1)
        and (reader_view(fixture) or {}).get("run_id") == run_id(2)
    )
    names = [call for call in ctx.faults.hits]
    checks["a context built without a writer namespace creates none"] = not names
    no_namespace = replace(
        ctx,
        plan=Plan({**TEST_PLAN.tables}, {"publish_fixture": "absent_ns", "real": "gold"}, "publish_", "publish_runs", None, 2, 7, 7),
        run_id=run_id(3),
        create_namespace=False,
    )
    refused = "does not exist" in refusal_of(lambda: publish.ensure_namespace(no_namespace))
    checks["the writer never creates a namespace (create_namespace is off by default)"] = refused
    return checks


# The task definition names the data key beside the bucket. This one is synthetic: no account and no key has these numbers.
KEY_ENVIRONMENT = {data_key.VARIABLE: "arn:aws:kms:us-west-2:" + "1" * 12 + ":key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"}


def backup_store(h: Harness) -> Check:
    """A repeatable name, a read back that must match, a prefix that must lie under lakehouse/ and no store means no backup."""
    committed_baseline(h)
    spark = h.restore("r1")
    ctx = h.context(2, 2)
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    first = publish.read_record(ctx.path("backup.json"))[0]
    run_steps(ctx, ("backup",))
    second = publish.read_record(ctx.path("backup.json"))[0]

    class Fake:
        def __init__(self) -> None:
            self.objects: dict[tuple[str, str], bytes] = {}
            self.corrupt = False

        def put_object(self, Bucket: str, Key: str, Body: bytes, **encryption: Any) -> None:
            if encryption != data_key.put_arguments(KEY_ENVIRONMENT):
                raise AssertionError(f"a backup does not name the data key: {encryption}")
            self.objects[(Bucket, Key)] = b"corrupt" if self.corrupt else Body

        def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
            class Body:
                def __init__(self, data: bytes) -> None:
                    self.data = data

                def read(self) -> bytes:
                    return self.data

            return {"Body": Body(self.objects[(Bucket, Key)])}

    fake = Fake()
    store = publish.S3Store(fake, "bucket", "lakehouse/catalog_backup/")
    ctx.store = store
    with mock.patch.dict(os.environ, KEY_ENVIRONMENT):
        run_steps(ctx, ("backup",))
    key = ("bucket", "lakehouse/catalog_backup/" + publish.backup_name(ctx.run_id))
    fake.corrupt = True
    with mock.patch.dict(os.environ, KEY_ENVIRONMENT):
        corrupt_refused = "read back differs" in refusal_of(lambda: run_steps(ctx, ("backup",)))
    prefixes = []
    for prefix in ("other/", "lakehouse/../x/", "lakehouse/nofolder"):
        try:
            publish.S3Store(fake, "bucket", prefix)
            prefixes.append(False)
        except PublishError:
            prefixes.append(True)
    ctx.store = None
    no_store = refuses(lambda: run_steps(ctx, ("backup",)))
    stats = {"objects": len(fake.objects)}
    del stats
    return {
        "the backup name derives from the run ID and repeats": first["name"] == second["name"] == f"catalog_backup_{ctx.run_id}.json",
        "the same catalog state gives the same bytes": first["backup_sha256"] == second["backup_sha256"],
        "an S3 store writes under the contract prefix and reads back": key in fake.objects,
        "a read back that differs is refused": corrupt_refused,
        "a prefix outside lakehouse/ or without a folder is refused": all(prefixes),
        "no store means no backup": no_store,
        "the backup holds ids, paths and names but no row value": ROW_SENTINEL not in (ctx.path("backup") / first["name"]).read_text(),
        "the session is still open": spark is not None,
    }


def maintenance_cases(h: Harness) -> Check:
    """Snapshot expiry and orphan removal keep every registered or reserved set, the newest sets and any candidate in flight."""
    checks = h.begin()
    h.fresh()
    views: dict[int, dict[str, Any]] = {}
    contexts: dict[int, Context] = {}
    for index, version in ((1, 1), (2, 2), (3, 3), (4, 4)):
        ctx = h.context(index, version, work="maint")
        run_steps(ctx)
        contexts[index] = ctx
        views[index] = reader_view(ctx) or {}
    h.save("four")
    protected_path = h.root / "protected.json"
    future = datetime.now(UTC) + timedelta(days=8)

    def columns_of(ctx: Context, name: str) -> list[list[str]]:
        return [[c.name] for c in h.spark.table(ctx.fq(name)).schema.fields]

    def readable(ctx: Context, index: int) -> bool:
        live = replace(ctx, spark=h.spark)
        try:
            return all(content_at(live, n, s, columns_of(live, n)) == views[index]["content"][n] for n, s in views[index]["set"].items())
        except Exception:
            return False

    def snapshot_ids(ctx: Context, name: str) -> set[int]:
        return {int(r[0]) for r in q(h.spark, SNAP_IDS_Q, table=ctx.fq(name)).collect()}

    ctx = contexts[4]

    def run_maintenance(hooks: maintenance.Hooks | None = None) -> dict[str, Any]:
        """Maintenance on the current session (the harness starts a new session at every restore)."""
        maint = Context(h.spark, TEST_PLAN, run_id(9), MODE, h.root / "maint_out", "", needs_sealed=False)
        return maintenance.maintain(maint, lambda: maintenance.load_protected(protected_path), now=future, orphan_now=datetime.now(UTC), hooks=hooks)

    protected_path.write_text(json.dumps(protected_doc([{"kind": "registration", "id": "reg1", "run_id": run_id(1)}])))
    result = run_maintenance()
    checks["the registered set is readable at its snapshots after the expiry"] = readable(ctx, 1)
    checks["the newest two sets are readable"] = readable(ctx, 3) and readable(ctx, 4)
    checks["the unprotected old set is expired (its snapshots are gone)"] = not readable(ctx, 2) and set(views[2]["set"].values()).isdisjoint(
        snapshot_ids(ctx, "fct_visit")
    )
    checks["the report names the kept runs"] = result["kept_runs"] == sorted([run_id(1), run_id(3), run_id(4)]) and sum(result["expired"].values()) > 0

    h.restore("four")
    ctx = h.context(1, 1, work="maint_after")
    protected_path.write_text(json.dumps(protected_doc([{"kind": "registration", "id": "reg2", "run_id": run_id(2)}])))
    run_maintenance()
    checks["a set registered before the run is kept"] = readable(ctx, 2)
    checks["the unreserved oldest set is expired in the same run"] = not readable(ctx, 1)

    h.restore("four")
    runs = publish.published_runs(replace(ctx, spark=h.spark))
    since = parse_committed(runs[1]["committed_at"]) + timedelta(seconds=maintenance.MARGIN_SECONDS + 1)
    protected_path.write_text(json.dumps(protected_doc([{"kind": "pending", "id": "pend1", "since": since.isoformat()}])))
    run_maintenance()
    checks["a pending reservation keeps the set that was newest then and the later sets"] = readable(ctx, 2) and readable(ctx, 3) and readable(ctx, 4)
    checks["a pending reservation does not keep older sets"] = not readable(ctx, 1)

    h.restore("four")
    protected_path.write_text(json.dumps(protected_doc([{"kind": "registration", "id": "reg9", "run_id": run_id(8)}])))
    stopped = "not a committed set" in refusal_of(lambda: run_maintenance())
    checks["a registration naming an unknown run stops maintenance"] = stopped and readable(ctx, 1) and readable(ctx, 2)
    protected_path.write_text("{ not json")
    malformed = refuses(lambda: maintenance.load_protected(protected_path))
    checks["a malformed protected file stops maintenance"] = malformed

    h.restore("four")
    ctx5 = h.context(5, 5, work="maint_flight")
    run_steps(ctx5, ("candidates", "reconcile", "backup"))
    stray = h.warehouse / "gold_e2e" / "fct_visit" / "data" / "stray-planted-file.parquet"
    stray.write_bytes(b"not referenced")
    old = time.time() - 10 * 86400
    os.utime(stray, (old, old))
    protected_path.write_text(json.dumps(protected_doc([])))
    result = run_maintenance()
    checks["the planted orphan file is removed"] = not stray.exists() and result["orphans_removed"]["fct_visit"] >= 1
    committed = True
    try:
        step(ctx5, "commit")
    except PublishError:
        committed = False
    view5 = reader_view(ctx5)
    checks["the candidate in flight survived maintenance and commits with the reconciled content"] = committed and bool(view5) and view5["run_id"] == run_id(5)
    refused = False
    short = Context(h.spark, replace(TEST_PLAN, orphan_after_days=0), run_id(9), MODE, h.root / "maint_short", "", needs_sealed=False)
    protected_path.write_text(json.dumps(protected_doc([])))
    try:
        maintenance.maintain(short, lambda: maintenance.load_protected(protected_path))
    except PublishError as error:
        refused = "orphan-file cutoff" in str(error)
    checks["a cutoff newer than one day is refused for orphan removal"] = refused

    synthetic = [
        {"run_id": run_id(i), "committed_at": (datetime(2026, 10, 1, tzinfo=UTC) + timedelta(hours=3 * i)).isoformat(), "snapshot_set": {"fct_visit": 100 + i}}
        for i in range(6)
    ]
    pending = maintenance.Protected((maintenance.Item("pending", "p", since=datetime(2026, 10, 1, 7, tzinfo=UTC)),))
    checks["a pending reservation at hour 7 keeps the run that was newest then (hour 6) and all later"] = maintenance.kept_runs(synthetic, pending, 1) == {
        run_id(i) for i in range(2, 6)
    }
    none = maintenance.Protected()
    checks["with no reservation the newest retain_sets runs stay"] = maintenance.kept_runs(synthetic, none, 2) == {run_id(4), run_id(5)}
    checks["orphan removal lists through the table file IO, which has no Hadoop s3 filesystem on the Spark image"] = (
        "prefix_listing => true" in maintenance.ORPHANS
    )
    return checks


def binding_exists() -> bool:
    """True when a context can carry the digest of the consumer result that the launcher accepted."""
    return "accepted_result_sha256" in {item.name for item in fields(Context)}


def bound(ctx: Context) -> Context:
    """The context a step gets from the launcher: it carries the digest of the consumer result as the file is now."""
    return replace(ctx, accepted_result_sha256=publish.sha256_file(ctx.path("consumer_result.json")))


def rewrite_result(ctx: Context, **changes: Any) -> None:
    """Change fields of the run's consumer result in place."""
    result = publish.read_record(ctx.path("consumer_result.json"))[0]
    publish.write_record(ctx.path("consumer_result.json"), {**result, **changes})


def refuses(action: Callable[[], Any]) -> bool:
    """True when the action raises a publish refusal; any other exception is a defect, not a refusal, and counts as no refusal."""
    try:
        action()
    except PublishError:
        return True
    except Exception:
        return False
    return False


def refusal_of(action: Callable[[], Any], kinds: tuple[type[Exception], ...] = (PublishError,)) -> str:
    """The message of the refusal of one of these kinds an action raises; empty when it raises nothing; a marker for anything else (a defect)."""
    try:
        action()
    except kinds as error:
        return str(error)
    except Exception as error:
        return f"unexpected {type(error).__name__}"
    return ""


def fq_refused(ctx: Context, name: str) -> bool:
    """True when the context refuses to name the table."""
    return refuses(lambda: ctx.fq(name))


def rule_rejects(result: dict[str, Any], completion: dict[str, Any]) -> bool:
    """True when the one acceptance rule rejects the result for run 3."""
    return refuses(lambda: publish.accept_consumer(result, completion, run_id(3)))


def step_refused(ctx: Context, name: str) -> bool:
    """True when the step raises a publish refusal."""
    return refuses(lambda: step(ctx, name))


REJECTED_RESULTS: dict[str, dict[str, Any]] = {
    "an expected digest that is not the sealed build's": {"expected_sha256": "b" * 64},
    "a digest computed in the container that is not the sealed build's": {"in_container_sha256": "c" * 64},
    "another run's identity": {"run_id": run_id(8)},
    "a consumer that did not export": {"exported": False},
}


def rejected_result_commit(h: Harness) -> Check:
    """A consumer result that the acceptance rule rejects reaches no step, also with the export files in place."""
    committed_baseline(h)
    checks = h.begin()
    h.restore("r1")
    control = bound(h.context(2, 2, work="accept_control"))
    run_steps(control)
    checks["control: a result that the rule accepts is published by all four steps"] = (reader_view(control) or {}).get("run_id") == run_id(2)
    for index, (label, change) in enumerate(REJECTED_RESULTS.items()):
        h.restore("r1")
        probe = h.context(1, 1, work=f"accept_probe_{index}")
        view_before, heads_before = reader_view(probe), mains(probe)
        ctx = h.context(2, 2, work=f"accept_rejected_{index}")
        rewrite_result(ctx, **change)
        ctx = bound(ctx)
        outcomes = {name: step_refused(ctx, name) for name in STEP_ORDER}
        for name, refused in outcomes.items():
            checks[f"[{label}] the {name} step is refused"] = refused
        checks[f"[{label}] no table moved and the reader's view is unchanged"] = mains(ctx) == heads_before and reader_view(ctx) == view_before
        checks[f"[{label}] the run has no branch on any table"] = all(ctx.branch not in publish.table_refs(ctx, n) for n in ctx.plan.tables)
        checks[f"[{label}] publish_runs holds no row for the run"] = run_id(2) not in [r["run_id"] for r in publish.published_runs(ctx)]

    h.restore("r1")
    ctx = bound(h.context(2, 2, work="accept_late"))
    run_steps(ctx, ("candidates", "reconcile", "backup"))
    view_before, heads_before = reader_view(ctx), mains(ctx)
    rewrite_result(ctx, expected_sha256="b" * 64)
    late = bound(ctx)
    checks["[late rejection] the commit is refused after a valid backup"] = step_refused(late, "commit")
    checks["[late rejection] no main moved and the publish_runs write did not happen"] = (
        mains(late) == heads_before and reader_view(late) == view_before and run_id(2) not in [r["run_id"] for r in publish.published_runs(late)]
    )
    checks["[late rejection] the candidates stay on their branches"] = all(late.branch in publish.table_refs(late, n) for n in late.plan.tables)
    rewrite_result(ctx, expected_sha256=late.sealed_sha256)
    again = bound(ctx)
    checks["control: the same commit succeeds with the accepted result restored"] = not refuses(lambda: step(again, "commit")) and (
        reader_view(again) or {}
    ).get("run_id") == run_id(2)

    checks["a context carries the digest of the accepted result"] = binding_exists()
    h.restore("r1")
    ctx = h.context(2, 2, work="accept_swap")
    rewrite_result(ctx, reused=True)
    checks["a result that differs from the accepted one is refused even when the rule accepts it"] = step_refused(ctx, "candidates")
    return checks


def protected_doc(entries: list[dict[str, Any]], run: str | None = None, **changes: Any) -> dict[str, Any]:
    """The document the launcher registry writes under its maintenance fence for the maintenance run ``run``."""
    fence = {"run_id": run or run_id(9), "attempt_id": "at-0123456789ab", "taken_at": datetime.now(UTC).isoformat()}
    return {"schema": 1, "fence": fence, "items": entries, **changes}


def maintenance_protection(h: Harness) -> Check:
    """The protection file is a bound, closed document; any other shape, an absent file or a change during the run stops maintenance."""
    checks = h.begin()
    h.fresh()
    for index, version in ((1, 1), (2, 2), (3, 3), (4, 4)):
        run_steps(h.context(index, version, work="protect"))
    h.save("four")
    folder = h.root / "protection"
    folder.mkdir(exist_ok=True)
    future = datetime.now(UTC) + timedelta(days=8)
    registration = {"kind": "registration", "id": "reg1", "run_id": run_id(1)}

    def maint() -> Context:
        """The maintenance context on the session that is open now (a restore opens a new session)."""
        return Context(h.spark, TEST_PLAN, run_id(9), MODE, h.root / "maint_out", "", needs_sealed=False)

    def write(label: str, document: Any) -> Path:
        path = folder / f"{label}.json"
        path.write_text(document if isinstance(document, str) else json.dumps(document))
        return path

    def survivors() -> int:
        """How many of the four committed sets still have all their snapshots."""
        live = {int(r[0]) for n in TEST_PLAN.tables for r in q(h.spark, SNAP_IDS_Q, table=maint().fq(n)).collect()}
        sets = [r["snapshot_set"] for r in publish.published_runs(maint())]
        return sum(set(s.values()) <= live for s in sets)

    def run_refused(path: Path | None) -> bool:
        return refuses(lambda: run(path))

    def run(path: Path | None, hooks: maintenance.Hooks | None = None) -> dict[str, Any]:
        source = (lambda: maintenance.load_protected(path)) if path is not None else (lambda: maintenance.load_protected(None))
        return maintenance.maintain(maint(), source, now=future, orphan_now=datetime.now(UTC), hooks=hooks)

    result = run(write("valid", protected_doc([registration])))
    checks["control: a valid document is read; the registered set and the newest two stay, the other set goes"] = (
        result["kept_runs"] == sorted([run_id(1), run_id(3), run_id(4)]) and survivors() == 3
    )
    h.restore("four")
    result = run(write("valid_empty", protected_doc([])))
    checks["control: a valid document with no item is read; the newest sets stay and the older ones go"] = (
        result["kept_runs"] == sorted([run_id(3), run_id(4)]) and survivors() == 2
    )
    bad = {
        "an empty object": {},
        "a document with the list under another name": {"schema": 1, "fence": protected_doc([])["fence"], "item": [registration]},
        "a list that is not a list": protected_doc([], items="none"),
        "no schema": {key: value for key, value in protected_doc([registration]).items() if key != "schema"},
        "another schema": protected_doc([registration], schema=2),
        "no fence": {key: value for key, value in protected_doc([registration]).items() if key != "fence"},
        "a fence of another maintenance run": protected_doc([registration], run=run_id(8)),
        "a fence without a run": protected_doc([registration], fence={"attempt_id": "at-0123456789ab"}),
        "an item with a field it does not define": protected_doc([{**registration, "note": "x"}]),
        "an item without an id": protected_doc([{"kind": "registration", "run_id": run_id(1)}]),
        "a registration that also carries a time": protected_doc([{**registration, "since": "2026-10-01T00:00:00+00:00"}]),
        "a pending reservation that names a run": protected_doc([{"kind": "pending", "id": "p1", "since": "2026-10-01T00:00:00+00:00", "run_id": run_id(1)}]),
        "a pending reservation with a time that is not a time": protected_doc([{"kind": "pending", "id": "p1", "since": "yesterday"}]),
        "an item of another kind": protected_doc([{"kind": "other", "id": "x"}]),
        "an extra field at the top": protected_doc([registration], extra=1),
        "text that is not JSON": "{ not json",
        "a list at the top": [registration],
    }
    for label, document in bad.items():
        h.restore("four")
        path = write("bad", document)
        refused = run_refused(path)
        checks[f"{label} stops maintenance before any expiry"] = refused and survivors() == 4
    h.restore("four")
    checks["no named file stops maintenance"] = refuses(lambda: run(None)) and survivors() == 4
    h.restore("four")
    checks["a missing file stops maintenance"] = refuses(lambda: run(folder / "absent.json")) and survivors() == 4

    try:
        maintenance.main(["--run", run_id(9), "--mode", MODE])
        parsed = True
    except SystemExit:
        parsed = False
    except Exception:
        parsed = True
    checks["the maintenance command refuses to start without --protected"] = not parsed

    def parses(arguments: list[str]) -> bool:
        try:
            maintenance.main(arguments)
        except SystemExit:
            return False
        except Exception:
            return True
        return True

    checks["the chain rule refuses a protected file beside it"] = not parses(
        ["--run", run_id(9), "--mode", MODE, "--protection", "chain", "--protected", str(folder / "valid.json")]
    )
    checks["an unknown protection source is refused"] = not parses(["--run", run_id(9), "--mode", MODE, "--protection", "none"])

    def run_chain(bound_to: str) -> dict[str, Any]:
        return maintenance.maintain(maint(), maintenance.chain_protection(bound_to), now=future, orphan_now=datetime.now(UTC))

    h.restore("four")
    result = run_chain(run_id(9))
    checks["the chain rule reads no reader record: the newest sets stay and the older ones go"] = (
        result["kept_runs"] == sorted([run_id(3), run_id(4)]) and result["protection"] == "chain" and survivors() == 2
    )
    h.restore("four")
    checks["a chain source bound to another run stops maintenance before any expiry"] = refuses(lambda: run_chain(run_id(8))) and survivors() == 4
    checks["the chain source holds no item and no fence attempt"] = maintenance.chain_protection(run_id(9))() == maintenance.Protected(
        (), run_id(9), None, "chain"
    )

    def run_chain_with(models: tuple[maintenance.Item, ...]) -> dict[str, Any]:
        return maintenance.maintain(maint(), maintenance.chain_protection(run_id(9), models), now=future, orphan_now=datetime.now(UTC))

    behind_a_model = (maintenance.Item("registration", "model clabsi_v1", run_id=run_id(1)),)
    h.restore("four")
    result = run_chain_with(behind_a_model)
    checks["the chain rule keeps the gold run behind a trained model with the newest sets, and the other old set goes"] = (
        result["kept_runs"] == sorted([run_id(1), run_id(3), run_id(4)]) and result["model_runs_expired"] == [] and survivors() == 3
    )
    h.restore("four")
    checks["a model run that names no committed set stops maintenance before any expiry"] = (
        refuses(lambda: run_chain_with((maintenance.Item("registration", "model typo", run_id=run_id(8)),))) and survivors() == 4
    )
    h.restore("four")
    run_chain(run_id(9))
    result = run_chain_with(behind_a_model)
    checks["a model run listed after its snapshots expired is reported, not hidden, and maintenance goes on"] = (
        result["model_runs_expired"] == [run_id(1)] and survivors() == 2
    )

    models_file = write("model_runs_valid", {"schema": 1, "runs": [{"run_id": run_id(1), "model": "clabsi version 1"}]})
    checks["the model runs file names each run as a registration of its model"] = maintenance.load_model_runs(models_file) == (
        maintenance.Item("registration", "model clabsi version 1", run_id=run_id(1)),
    )
    checks["an empty model runs file is a valid list"] = maintenance.load_model_runs(write("model_runs_empty", {"schema": 1, "runs": []})) == ()
    bad_files = {
        "no file": folder / "model_runs_absent.json",
        "text that is not JSON": write("model_runs_text", "{ not json"),
        "another schema": write("model_runs_schema", {"schema": 2, "runs": []}),
        "a field it does not define": write("model_runs_extra", {"schema": 1, "runs": [], "note": "x"}),
        "an entry with another field": write("model_runs_entry", {"schema": 1, "runs": [{"run_id": run_id(1), "model": "m", "since": "x"}]}),
        "a run that is not a stored run ID": write("model_runs_form", {"schema": 1, "runs": [{"run_id": "not a run", "model": "m"}]}),
        "the same run twice": write("model_runs_twice", {"schema": 1, "runs": [{"run_id": run_id(1), "model": "a"}, {"run_id": run_id(1), "model": "b"}]}),
        "a model that is not text": write("model_runs_model", {"schema": 1, "runs": [{"run_id": run_id(1), "model": 7}]}),
    }
    for label, path in bad_files.items():
        checks[f"a model runs file with {label} is refused"] = refuses(partial(maintenance.load_model_runs, path))
    checks["the model runs file the project commits is valid"] = isinstance(maintenance.load_model_runs(), tuple)

    h.restore("four")
    path = write("moving", protected_doc([]))

    def register_late() -> None:
        write("moving", protected_doc([{"kind": "registration", "id": "reg2", "run_id": run_id(2)}]))

    hooks = maintenance.Hooks(after_plan=register_late)
    stopped = refuses(lambda: run(path, hooks))
    checks["a document that changed after the first read stops maintenance"] = stopped and hooks.log == ["after_plan"]
    checks["the sets that the plan would have expired are all still there when the document changed"] = survivors() == 4
    return checks


def parse_committed(text: str) -> datetime:
    return maintenance.parse_time(text)


def reader_discovery(h: Harness) -> Check:
    """A reader reads publish_runs first and then only the named snapshots, also while a newer publish writes its candidates. The Glue mirror reads a row that
    another Spark session committed after its first read (``live_runs``), although the catalog of its own session keeps the table it loaded."""
    committed_baseline(h)
    spark = h.restore("r1")
    ctx = h.context(2, 2)
    head = publish.published_head(ctx) or {"snapshot_set": {}}
    step(ctx, "candidates")
    while_writing = publish.published_head(ctx)
    view = reader_view(ctx)
    live = {n: int(m) for n, m in mains(ctx).items() if m is not None}
    before = [row["run_id"] for row in publish.live_runs(ctx)]
    run_steps(replace(ctx, spark=spark.newSession()), STEP_ORDER[1:])
    after = [row["run_id"] for row in publish.live_runs(ctx)]
    refusal = ""
    try:
        publish.live_runs(replace(ctx, spark=BrokenSpark(ctx.spark, "sql", "REFRESH TABLE")))
    except PublishError as error:
        refusal = str(error)
    return {
        "a failed refresh of the ledger is refused by the table, the action and the exception's class": refusal
        == "publish_runs: refreshing the publish runs failed (NullPointerException)",
        "a row that another session committed is in the next read of the ledger": bool(before) and after == [*before, ctx.run_id],
        "the head row does not change while candidates are written": bool(head["snapshot_set"]) and while_writing == head,
        "the named snapshots read the first publish's content": bool(view) and view["set"] == head["snapshot_set"],
        "the head's snapshots equal main for every table before the commit": live == head["snapshot_set"],
        "a table read at a named snapshot is the table as it was published": q(
            spark, COUNT_AT_Q, table=ctx.fq("fct_visit"), snapshot=head["snapshot_set"]["fct_visit"]
        ).collect()[0][0]
        == len(rows_for("fct_visit", 1)[1]),
    }


def contract_plan(h: Harness) -> Check:
    """The contract's publish entry names every gold table with a merge key and the two namespaces."""
    plan = publish.load_plan()
    return {
        "71 tables with a non-empty key": len(plan.tables) == 71 and all(plan.tables.values()),
        "46 facts, 21 dimensions and 4 bridges": sum(n.startswith("fct_") for n in plan.tables) == 46
        and sum(n.startswith("dim_") for n in plan.tables) == 21
        and sum(n.startswith("bridge_") for n in plan.tables) == 4,
        "the namespaces are gold and gold_e2e": dict(plan.namespaces) == {"publish_fixture": "gold_e2e", "real": "gold"},
        "the backup prefix is the owner's folder under lakehouse/": plan.backup_prefix == "lakehouse/catalog_backups/",
        "the session catalog name is the one the module uses": CATALOG == publish.CATALOG,
    }


RELEASE_LIST_TYPES = {"publication_dates": "array<date>", "download_run_ids": "array<string>"}


def release_lists(index: int) -> tuple[list[date] | None, list[str] | None]:
    """The lists the publish fixture plants in row ``k<index>`` of ``dim_release``: a null list, an empty list, one element and two elements in turn."""
    if index % 4 == 0:
        return None, None
    if index % 4 == 1:
        return [], []
    dates = [date(2026, 1, 1) + timedelta(days=index), date(2026, 2, 1)]
    runs = [f"run-{index}", "run-x"]
    return dates[: index % 4 - 1], runs[: index % 4 - 1]


def release_list_checks(ctx: Context, manifest: dict[str, Any], export_dir: Path, snapshot: int) -> Check:
    """The ``dim_release`` list columns after the whole path: the Spark types of the Parquet file and of the Iceberg table and, per key, the exact list."""
    item = manifest["tables"]["dim_release"]
    exported = {
        field.name: field.dataType.simpleString() for field in ctx.spark.table(publish.parquet_view(ctx, export_dir, "dim_release", item)).schema.fields
    }
    table = {field.name: field.dataType.simpleString() for field in ctx.spark.table(ctx.fq("dim_release")).schema.fields}
    rows = q(ctx.spark, RELEASE_LISTS_Q, table=ctx.fq("dim_release"), snapshot=snapshot).collect()
    found = {str(row[0]): (row[1], row[2]) for row in rows}
    dates = [pair[0] for pair in found.values()]
    return {
        "dim_release list columns read as array<date> and array<string> from the exported Parquet file": all(
            exported.get(name) == kind for name, kind in RELEASE_LIST_TYPES.items()
        ),
        "dim_release list columns are array<date> and array<string> in the Iceberg table": all(
            table.get(name) == kind for name, kind in RELEASE_LIST_TYPES.items()
        ),
        "dim_release holds every planted list exactly": len(found) == len(rows) == int(item["rows"]) > 0
        and all(pair == release_lists(int(key[1:])) for key, pair in found.items()),
        "dim_release holds a null, an empty and a populated list": any(d is None for d in dates) and any(d == [] for d in dates) and any(d for d in dates),
    }


def readback(h: Harness) -> Check:
    """The multi-process publish (one container per step) left a catalog that reads back as the export says. Needs ``inputs.json``."""
    inputs = json.loads((REPORT_ROOT / STAMP / "inputs.json").read_text())["multi"]
    warehouse = Path(inputs["warehouse"])
    publish_dir = Path(inputs["publish_dir"])
    if h.spark is not None:
        h.spark.stop()
    h.spark = spark_session("gold_publish_readback", warehouse)
    plan = publish.load_plan()
    accepted = publish.sha256_file(publish_dir / publish.RESULT_NAME)
    ctx = Context(h.spark, plan, inputs["run_id"], MODE, publish_dir, inputs["sealed_sha256"], create_namespace=False, accepted_result_sha256=accepted)
    manifest, _, export_dir = publish.verified_export(ctx)
    head = publish.published_head(ctx)
    checks: Check = {"publish_runs has a head row for the run": head is not None and head["run_id"] == ctx.run_id}
    if head is None:
        return checks
    equal = 0
    for name, item in manifest["tables"].items():
        view = publish.parquet_view(ctx, export_dir, name, item)
        wanted = publish.fingerprint(ctx, item["columns"], view)
        found = content_at(ctx, name, int(head["snapshot_set"][name]), item["columns"])
        equal += found == wanted and found[0] == int(item["rows"])
    checks["every table at the named snapshot equals the export (rows and fingerprint)"] = equal == len(manifest["tables"]) == 71
    checks.update(release_list_checks(ctx, manifest, export_dir, int(head["snapshot_set"]["dim_release"])))
    checks["main of every table is at the named snapshot"] = {n: m for n, m in mains(ctx).items()} == head["snapshot_set"]
    checks["no run branch is left"] = all(ctx.branch not in publish.table_refs(ctx, n) for n in plan.tables)
    checks["the record chain is complete"] = all(
        (publish_dir / f).is_file() for f in ("consumer_result.json", "candidates.json", "reconcile.json", "backup.json", "commit.json")
    )
    return checks


def schema_evolution(h: Harness) -> Check:
    """A publish whose export has more columns than the committed table adds them before the fingerprint; a removed or retyped column is refused by name."""
    committed_baseline(h)
    checks = h.begin()
    spark = h.restore("r1")

    def columns(ctx: Context, name: str) -> list[str]:
        return [field.name for field in spark.table(ctx.fq(name)).schema.fields]

    ctx = h.context(7, 9, work="evolve")
    want = expected_content(ctx)
    before = {n: columns(ctx, n) for n in ctx.plan.tables}
    first_set = reader_view(ctx)["set"]
    planned = plan_state(ctx)["tables"]
    checks["the dry-run plan names the new columns, reports the table as changed and reads no error"] = (
        "error" not in planned["fct_visit"]
        and planned["fct_visit"]["same"] is False
        and planned["fct_visit"]["new_columns"] == ["visit_ordinal"]
        and planned["bridge_pair"]["new_columns"] == []
    )
    checks["the dry-run plan left every table as it was"] = {n: columns(ctx, n) for n in ctx.plan.tables} == before
    step(ctx, "candidates")
    after = {n: columns(ctx, n) for n in ctx.plan.tables}
    checks["candidates add the new columns of fct_visit and dim_site to the existing tables"] = after["fct_visit"] == [
        *before["fct_visit"],
        "visit_ordinal",
    ] and after["dim_site"] == [*before["dim_site"], "site_tier"]
    checks["a table whose export adds no column keeps its columns"] = after["bridge_pair"] == before["bridge_pair"]
    checks["main of every table is still at the first set after the candidates"] = {n: int(m) for n, m in mains(ctx).items() if m is not None} == first_set
    snapshots = {n: q(spark, SNAP_COUNT_Q, table=ctx.fq(n)).collect()[0][0] for n in ctx.plan.tables}
    step(ctx, "candidates")
    checks["a candidates rerun adds no column and no snapshot"] = {n: columns(ctx, n) for n in ctx.plan.tables} == after and {
        n: q(spark, SNAP_COUNT_Q, table=ctx.fq(n)).collect()[0][0] for n in ctx.plan.tables
    } == snapshots
    run_steps(ctx, ("reconcile", "backup", "commit"))
    view = reader_view(ctx)
    checks["the committed set equals the export with the new columns (rows and fingerprint)"] = (
        bool(view) and view["run_id"] == run_id(7) and view["content"] == want
    )
    first = publish.published_runs(ctx)[0]
    old_columns = [[name] for name in before["fct_visit"]]
    checks["the first set still reads at its snapshot with its old columns"] = (
        content_at(ctx, "fct_visit", int(first["snapshot_set"]["fct_visit"]), old_columns) == h.r1_expected["fct_visit"]
    )
    for index, (variant, version, table, column) in enumerate((("a removed column", 10, "fct_visit", "note"), ("a retyped column", 11, "fct_visit", "flag"))):
        spark = h.restore("r1")
        refused = h.context(8 + index, version, work=f"evolve_{version}")
        columns_before = columns(refused, table)
        message = refusal_of(partial(step, refused, "candidates"))
        checks[f"{variant} is refused and the message names the table and the column"] = table in message and column in message
        checks[f"{variant} changes no column, creates no branch and moves no main"] = (
            columns(refused, table) == columns_before
            and all(refused.branch not in publish.table_refs(refused, n) for n in refused.plan.tables)
            and {n: int(m) for n, m in mains(refused).items() if m is not None} == first_set
        )
    return checks


def added_column_all_null(h: Harness) -> Check:
    """An export that adds a column which is null in every row, over rows equal to the committed ones, never publishes a snapshot without the column: candidates
    refuses by table and column, or the committed ID reads the column; a rerun gives the same outcome and creates no snapshot."""
    committed_baseline(h)
    checks = h.begin()
    spark = h.restore("r1")
    ctx = h.context(12, 12, work="added_null")
    first_set = {n: int(m) for n, m in mains(ctx).items() if m is not None}
    message = refusal_of(partial(step, ctx, "candidates"))
    snapshots = {n: q(spark, SNAP_COUNT_Q, table=ctx.fq(n)).collect()[0][0] for n in ctx.plan.tables}
    again = refusal_of(partial(step, ctx, "candidates"))
    checks["a rerun gives the same outcome and creates no snapshot"] = (bool(again) == bool(message)) and snapshots == {
        n: q(spark, SNAP_COUNT_Q, table=ctx.fq(n)).collect()[0][0] for n in ctx.plan.tables
    }
    checks["main of every table is still at the first set after the candidates"] = {n: int(m) for n, m in mains(ctx).items() if m is not None} == first_set
    if message:
        checks["candidates refuse and the message names the table and the column"] = (
            "fct_visit" in message and "visit_ordinal" in message and "no snapshot" in message
        )
        checks["the refused run is not complete"] = publish.read_record(ctx.path("candidates.json"))[0]["complete"] is False
        return checks
    run_steps(ctx, ("reconcile", "backup", "commit"))
    committed = int((publish.published_head(ctx) or {})["snapshot_set"]["fct_visit"])
    nulls = q(spark, NULL_ORDINAL_AT_Q, table=ctx.fq("fct_visit"), snapshot=committed).collect()
    checks["the committed ID reads the new column, null in every row"] = nulls[0][0] == len(rows_for("fct_visit", 1)[1])
    return checks


def column_state(ctx: Context) -> dict[str, tuple[int, dict[int, tuple[str, str]]]]:
    """The current schema ID and the Iceberg fields of every table of the plan that exists."""
    return {
        name: (int(publish.iceberg_table(ctx, name).schema().schemaId()), publish.table_fields(ctx, name))
        for name in ctx.plan.tables
        if publish.table_exists(ctx, name)
    }


def live_names(ctx: Context, name: str) -> list[str]:
    return [field for field, _ in publish.table_fields(ctx, name).values()]


def committed_names(ctx: Context, name: str) -> list[str]:
    """The column names in the schema of the snapshot that the newest ``publish_runs`` row names."""
    head = publish.published_head(ctx) or {}
    return [field for field, _ in publish.table_fields(ctx, name, int(head["snapshot_set"][name])).values()]


def snapshot_counts(ctx: Context) -> dict[str, int]:
    return {n: int(q(ctx.spark, SNAP_COUNT_Q, table=ctx.fq(n)).collect()[0][0]) for n in ctx.plan.tables}


def stops_at(ctx: Context, point: str, names: Sequence[str] = ("candidates",)) -> bool:
    """Run the steps with an interruption at the point; True when it fired."""
    try:
        run_steps(replace(ctx, faults=Faults(frozenset({point}))), names)
    except InjectedFault:
        return True
    return False


def commits(ctx: Context, names: Sequence[str] = STEP_ORDER) -> bool:
    """Run the steps; True when the newest row is this run's and its snapshots hold exactly the export."""
    run_steps(ctx, names)
    head = publish.published_head(ctx) or {}
    manifest = publish.verified_export(ctx)[0]["tables"]
    return head.get("run_id") == ctx.run_id and expected_content(ctx) == {
        name: content_at(ctx, name, int(head["snapshot_set"][name]), item["columns"]) for name, item in manifest.items()
    }


def refused_unchanged(ctx: Context, checks: Check, label: str, parts: Sequence[str], absent: Sequence[str] = ()) -> None:
    """The candidates step is refused with every part in its message and none of ``absent``, and changes no column, branch or main."""
    before, heads = column_state(ctx), mains(ctx)
    message = refusal_of(partial(step, ctx, "candidates"))
    checks[f"{label}: refused by name"] = all(part in message for part in parts) and not any(part in message for part in absent)
    checks[f"{label}: no column, branch or main changes"] = (
        column_state(ctx) == before and mains(ctx) == heads and all(ctx.branch not in publish.table_refs(ctx, n) for n in before)
    )


def leftover_column_dropped(h: Harness) -> Check:
    """A column that a stopped publish added, before or after the write to its branch, is dropped by the next export without it, and a later export publishes
    it again."""
    committed_baseline(h)
    checks = h.begin()
    for point, table, column in (
        ("candidates:after_branch:fct_visit", "fct_visit", "visit_ordinal"),
        ("candidates:after_merge:dim_site", "dim_site", "site_tier"),
    ):
        h.restore("r1")
        label = f"[{point}]"
        stopped = h.context(20, 9, work="leftover_stopped")
        first, heads = column_state(stopped), mains(stopped)
        checks[f"{label} the stopped publish leaves its column in the live schema"] = stops_at(stopped, point) and column in live_names(stopped, table)
        without = h.context(21, 2, work="leftover_without")
        log = io.StringIO()
        with contextlib.redirect_stderr(log):
            step(without, "candidates")
        checks[f"{label} every table is back at its earlier schema ID and fields"] = column_state(without) == first
        checks[f"{label} main of every table is unchanged after the candidates"] = mains(without) == heads
        checks[f"{label} the log names the table and the dropped column"] = any(
            table in line and column in line and "dropped" in line for line in log.getvalue().splitlines()
        )
        checks[f"{label} the export without the column commits"] = commits(without, STEP_ORDER[1:])
        checks[f"{label} the committed snapshot holds no field of the column"] = column not in committed_names(without, table)
        if table == "dim_site":
            branch_head = publish.table_refs(stopped, table)[stopped.branch]
            columns = publish.verified_export(stopped)[0]["tables"][table]["columns"]
            checks[f"{label} the stopped run's branch snapshot still reads with the column"] = (
                content_at(stopped, table, branch_head, columns) == expected_content(stopped)[table]
            )
            message = refusal_of(partial(step, stopped, "candidates"))
            checks[f"{label} the stopped run's own rerun is refused: its branch holds the column as another field"] = (
                table in message and column in message and "replaced by another field" in message
            )
        checks[f"{label} a later export with the column publishes it"] = commits(h.context(22, 9, work="leftover_again"))
        checks[f"{label} the later committed snapshot holds the column"] = column in committed_names(stopped, table)
    return checks


def leftover_after_refusal(h: Harness) -> Check:
    """A publish that added a column is refused at reconcile because another writer moved main of another table; the next export without the column commits."""
    committed_baseline(h)
    checks = h.begin()
    spark = h.restore("r1")
    refused = h.context(12, 12, work="refused")
    step(refused, "candidates")
    q(spark, INSERT_SITE_Q, table=refused.fq("dim_site"))
    checks["reconcile refuses because main moved"] = "main moved" in refusal_of(partial(step, refused, "reconcile"))
    checks["the refused publish leaves its column in the live schema"] = "visit_ordinal" in live_names(refused, "fct_visit")
    without = h.context(21, 2, work="after_refused")
    checks["the next export without the column commits"] = commits(without)
    checks["the live and the committed schema hold no field of the column"] = not {"visit_ordinal"} & {
        *live_names(without, "fct_visit"),
        *committed_names(without, "fct_visit"),
    }
    return checks


def leftover_column_rerun(h: Harness) -> Check:
    """A rerun of the run that added a column finds it: it drops nothing, adds nothing and writes no second snapshot, wherever the first attempt stopped."""
    committed_baseline(h)
    checks = h.begin()
    for point in ("candidates:after_branch:fct_visit", "candidates:after_merge:dim_site", "candidates:after_record:fct_visit"):
        h.restore("r1")
        label = f"[{point}]"
        ctx = h.context(20, 9, work="rerun_same")
        first_counts = snapshot_counts(ctx)
        fired = stops_at(ctx, point)
        table = point.rsplit(":", 1)[-1]
        left = column_state(ctx)[table]
        rerun = replace(ctx, faults=Faults())
        step(rerun, "candidates")
        checks[f"{label} the rerun keeps the column's field and drops nothing"] = (
            fired and column_state(rerun)[table] == left and not any("after_drop" in hit for hit in rerun.faults.hits)
        )
        state, counts = column_state(rerun), snapshot_counts(rerun)
        checks[f"{label} the run wrote one snapshot per changed table"] = counts == {name: count + 1 for name, count in first_counts.items()}
        step(rerun, "candidates")
        checks[f"{label} a second rerun changes no column and no snapshot"] = column_state(rerun) == state and snapshot_counts(rerun) == counts
        checks[f"{label} the run commits its export"] = commits(rerun, STEP_ORDER[1:])
    return checks


def leftover_beside_committed(h: Harness) -> Check:
    """An export that lacks a leftover column and a committed one is refused by the committed name only, before any table changes."""
    committed_baseline(h)
    checks = h.begin()
    h.restore("r1")
    fired = stops_at(h.context(20, 9, work="beside_stopped"), "candidates:after_branch:fct_visit")
    ctx = h.context(23, 10, work="beside")
    checks["both tables hold a leftover column"] = fired and "visit_ordinal" in live_names(ctx, "fct_visit") and "site_tier" in live_names(ctx, "dim_site")
    refused_unchanged(ctx, checks, "a committed and a leftover column", ("fct_visit", "removes column note"), ("visit_ordinal", "site_tier"))
    return checks


def leftover_column_retyped(h: Harness) -> Check:
    """A leftover column that the next export holds with another type is dropped and added with that type; a stop between the two ends in the same state."""
    committed_baseline(h)
    checks = h.begin()
    states = []
    for stop in (False, True):
        h.restore("r1")
        fired = stops_at(h.context(20, 9, work="retype_stopped"), "candidates:after_branch:fct_visit")
        ctx = h.context(24, 13, work="retype")
        if stop:
            checks["the stop after the drop leaves the table without the column"] = (
                fired and stops_at(ctx, "candidates:after_drop:fct_visit") and "visit_ordinal" not in live_names(ctx, "fct_visit")
            )
        ctx = replace(ctx, faults=Faults())
        step(ctx, "candidates")
        states.append(column_state(ctx))
        checks[f"stop {stop}: the drop runs only where the column is still there"] = ("candidates:after_drop:fct_visit" in ctx.faults.hits) is not stop
        checks[f"stop {stop}: the live column has the export's type"] = ("visit_ordinal", "string") in publish.table_fields(ctx, "fct_visit").values()
        checks[f"stop {stop}: the export commits"] = commits(ctx, STEP_ORDER[1:])
    checks["the rerun after the stop ends in the state of an uninterrupted run"] = states[0] == states[1]
    return checks


def dropped_column_commit(h: Harness) -> Check:
    """A run that finished its checks holds a column that a later run then dropped: its commit is refused as a whole before any main moves, so a later export
    without the column removes no committed one. A run whose columns are all live commits, and its retry counts as done."""
    committed_baseline(h)
    checks = h.begin()
    for dropped in (("dim_site",), ("fct_visit",), ("dim_site", "fct_visit")):
        h.restore("r1")
        label = f"[dropped from {' and '.join(dropped)}]"
        older = h.context(20, 9, work="older_run")
        run_steps(older, STEP_ORDER[:3])
        columns = {"dim_site": "site_tier", "fct_visit": "visit_ordinal"}
        for table in dropped:
            drop_leftover(h.context(21, 2, work="later_run"), table)
        heads, state, counts, row = mains(older), column_state(older), snapshot_counts(older), publish.published_head(older)
        message = refusal_of(partial(step, older, "commit"))
        checks[f"{label} the commit is refused by table and column and asks for a new run ID"] = (
            dropped[0] in message and columns[dropped[0]] in message and "new run ID" in message
        )
        checks[f"{label} no main, column, snapshot or run row changes"] = (heads, state, counts, row) == (
            mains(older),
            column_state(older),
            snapshot_counts(older),
            publish.published_head(older),
        )
        checks[f"{label} a new run with the columns commits"] = commits(h.context(22, 9, work="older_again"))
    h.restore("r1")
    older = h.context(20, 9, work="older_whole")
    run_steps(older, STEP_ORDER[:3])
    step(h.context(21, 2, work="later_whole"), "candidates")
    checks["after a later run's own candidates step the commit is refused"] = "new run ID" in refusal_of(partial(step, older, "commit"))
    checks["a new run without the columns commits, and no committed set ever held them"] = commits(h.context(21, 2, work="later_again")) and all(
        column not in committed_names(older, table) for table, column in (("dim_site", "site_tier"), ("fct_visit", "visit_ordinal"))
    )
    h.restore("r1")
    done = h.context(20, 9, work="finished")
    checks["a run whose columns are all live commits"] = commits(done)
    heads, state = mains(done), column_state(done)
    checks["its retry counts as done and changes no main and no column"] = step(done, "commit").get("already_committed") is True and (heads, state) == (
        mains(done),
        column_state(done),
    )
    h.fresh()
    first = h.context(20, 9, work="first_whole")
    checks["a first publish of new tables commits"] = commits(first)
    same = h.context(22, 9, work="unchanged_schema")
    checks["a commit that stopped with an unchanged schema goes on when it is retried"] = stops_at(same, "commit:after_ff:bridge_pair", STEP_ORDER) and commits(
        same, ("commit",)
    )
    return checks


def dropped_column_reconcile(h: Harness) -> Check:
    """A later run dropped a column of this run's candidate before the reconcile: the step is refused by table and column, whether it scans the snapshot or
    takes the fingerprint that a rerun after a stop recorded, and it stores no record."""
    committed_baseline(h)
    checks = h.begin()
    for recorded in (False, True):
        for table, column in (("dim_site", "site_tier"), ("fct_visit", "visit_ordinal")):
            h.restore("r1")
            label = f"[{table}, fingerprint {'recorded' if recorded else 'scanned'}]"
            older = h.context(20, 9, work="reconcile_older")
            if recorded:
                stops_at(older, f"candidates:after_merge:{table}")
            step(older, "candidates")
            entry = json.loads(older.path("candidates.json").read_text())["tables"][table]
            checks[f"{label} the record is of the wanted kind"] = (entry.get("fingerprinted_snapshot_id") == entry["candidate_snapshot_id"]) is recorded
            drop_leftover(h.context(21, 2, work="reconcile_later"), table)
            state, heads = column_state(older), mains(older)
            message = refusal_of(partial(step, older, "reconcile"))
            checks[f"{label} the refusal names the table and the column and asks for a new run ID"] = all(
                part in message for part in (table, column, "new run ID")
            )
            checks[f"{label} nothing is stored and no column or main changes"] = (
                not older.path("reconcile.json").exists() and column_state(older) == state and mains(older) == heads
            )
    return checks


def dropped_column_partial_commit(h: Harness) -> Check:
    """A commit that stopped after it moved some mains cannot go on once a later run dropped a column of a table that still has to move. A new run that keeps
    every column on main commits, and readers see the last whole set until then."""
    committed_baseline(h)
    checks = h.begin()
    h.restore("r1")
    older = h.context(20, 9, work="partial_older")
    before = mains(older)
    fired = stops_at(older, "commit:after_ff:dim_site", STEP_ORDER)
    moved, row = mains(older), publish.published_head(older)
    checks["the stopped commit moved dim_site and not fct_visit"] = (
        fired and moved["dim_site"] != before["dim_site"] and moved["fct_visit"] == before["fct_visit"]
    )
    drop_leftover(h.context(21, 2, work="partial_later"), "fct_visit")
    message = refusal_of(partial(step, older, "commit"))
    checks["the retry is refused by table and column"] = all(part in message for part in ("fct_visit", "visit_ordinal", "new run ID"))
    checks["the retry moves no main and the newest row stays"] = mains(older) == moved and publish.published_head(older) == row
    lacking = refusal_of(partial(step, h.context(23, 2, work="partial_lacking"), "candidates"))
    checks["a new run without the column on main is refused"] = "dim_site" in lacking and "removes column site_tier" in lacking
    checks["a new run that keeps the columns commits"] = commits(h.context(22, 9, work="partial_again"))
    return checks


def leftover_error_text(h: Harness) -> Check:
    """A drop, an add or a read of the newest row that fails with a message from Spark or the catalog: the refusal names the table and the exception's class
    only, the exception stays chained, and no line says that a column was dropped."""
    committed_baseline(h)
    checks = h.begin()
    broken = {
        "DROP_COLUMNS": ("dim_site", (21, 2), f"`{COMMIT_MARKER}`"),
        "ADD_COLUMNS": ("fct_visit", (24, 13), f"`other` `{COMMIT_MARKER}`"),
        "SELECT_HEAD": ("publish_runs", (21, 2), f"`{COMMIT_MARKER}`"),
    }
    for constant, (table, export, extra) in broken.items():
        h.restore("r1")
        fired = stops_at(h.context(20, 9, work="error_stopped"), "candidates:after_branch:fct_visit")
        ctx = h.context(*export, work="error_text")
        real, failure, log = getattr(publish, constant), None, io.StringIO()
        setattr(publish, constant, real.replace("{columns}", f"{{columns}}, {extra}"))
        try:
            with contextlib.redirect_stderr(log):
                step(ctx, "candidates")
        except Exception as error:
            failure = error
        finally:
            setattr(publish, constant, real)
        text, cause = str(failure), failure.__cause__ if failure is not None else None
        checks[f"[{constant}] the step ends with a publish refusal"] = fired and isinstance(failure, PublishError)
        checks[f"[{constant}] the chained exception carries the marker"] = cause is not None and COMMIT_MARKER in str(cause)
        checks[f"[{constant}] the refusal names the table and the exception's class and not the marker"] = (
            table in text and "Exception" in text and COMMIT_MARKER not in text
        )
        if constant != "ADD_COLUMNS":
            checks[f"[{constant}] no line says that a column was dropped"] = "dropped" not in log.getvalue()
    return checks


class Broken(NamedTuple):
    """One statement of a publish step that fails: the call of ``BrokenSpark`` that breaks it (``metadata``: the method ``part`` of the refreshed metadata of
    ``table``, after ``passing`` calls that pass) and the table and the action that the refusal names."""

    step: str
    call: str
    part: str
    table: str
    action: str
    passing: int = 0


NAMESPACE = f"namespace {TEST_PLAN.namespaces[MODE]}"
FCT = f"{CATALOG}.{TEST_PLAN.namespaces[MODE]}.fct_visit"
RUNS = f"{CATALOG}.{TEST_PLAN.namespaces[MODE]}.publish_runs"
# Each list follows the order of the publish: a statement that failed is passed by the next run of the step, which stops at the next one. ``candidates``,
# ``reconcile``, ``backup`` and ``commit`` complete after the last entry of the step.
BROKEN_FIRST_PUBLISH = (
    Broken("candidates", "sql", "DESCRIBE NAMESPACE", NAMESPACE, "checking that the namespace exists"),
    Broken("candidates", "sql", "CREATE NAMESPACE", NAMESPACE, "creating the namespace"),
    Broken("candidates", "tableExists", "publish_runs", "publish_runs", "checking that the table exists"),
    Broken("candidates", "parquet", "fct_visit", "fct_visit", "reading the exported file"),
    Broken("candidates", "table", "export_fct_visit", "fct_visit", "creating the table"),
    Broken("candidates", "sql", f"CREATE TABLE IF NOT EXISTS {FCT}", "fct_visit", "creating the table"),
    Broken("candidates", "sql", f"{FCT}.refs", "fct_visit", "reading the table refs"),
    Broken("candidates", "sql", f"{FCT} CREATE BRANCH", "fct_visit", "creating the run branch"),
    Broken("candidates", "table", FCT, "fct_visit", "reading the columns"),
    Broken("candidates", "sql", "AS fp FROM export_fct_visit", "fct_visit", "fingerprinting the export"),
    Broken("candidates", "metadata", "schema", "fct_visit", "reading the table schema"),
    Broken("candidates", "sql", f"{FCT} VERSION AS OF", "fct_visit", "fingerprinting the branch head"),
    Broken("candidates", "sql", f"INSERT INTO {FCT}.branch_", "fct_visit", "writing the export to the run branch"),
    Broken("reconcile", "metadata", "snapshot", "fct_visit", "reading the table schema"),
    Broken("reconcile", "sql", f"{FCT} VERSION AS OF", "fct_visit", "fingerprinting the candidate snapshot"),
    Broken("backup", "sql", f"{FCT}.metadata_log_entries", "fct_visit", "reading the metadata file"),
    Broken("backup", "sql", f"{FCT}.snapshots", "fct_visit", "reading the snapshots"),
    Broken("commit", "metadata", "ref", "fct_visit", "preparing the commit of main"),
    Broken("commit", "sql", f"CREATE TABLE IF NOT EXISTS {RUNS}", "publish_runs", "creating the table"),
    Broken("commit", "createDataFrame", run_id(80), "publish_runs", "writing the row of this run"),
    Broken("commit", "table", RUNS, "publish_runs", "reading the row of this run"),
    Broken("commit", "sql", "WHERE run_id = ", "publish_runs", "reading the row of this run"),
    Broken("commit", "table", RUNS, "publish_runs", "reading the columns", 1),
    Broken("commit", "sql", f"MERGE INTO {RUNS}", "publish_runs", "writing the row of this run"),
    Broken("commit", "sql", "ORDER BY committed_at ASC", "publish_runs", "reading the publish runs"),
)
BROKEN_NEXT_PUBLISH = (
    Broken("candidates", "sql", f"ALTER TABLE {FCT} ADD COLUMNS", "fct_visit", "adding column visit_ordinal"),
    Broken("candidates", "sql", f"MERGE INTO {FCT}.branch_", "fct_visit", "writing the export to the run branch"),
    Broken("commit", "metadata", "snapshot", "fct_visit", "reading the ancestors of the candidate", 1),
    Broken("commit", "metadata", "snapshot", "fct_visit", "preparing the commit of main", 2),
)

BROKEN_OLD_RUNS_TABLE = (Broken("commit", "sql", f"ALTER TABLE {RUNS} ADD COLUMNS", "publish_runs", "adding the missing columns"),)


@contextlib.contextmanager
def broken(ctx: Context, statement: Broken) -> Iterator[Context]:
    """The context on a session (or on table metadata) where the one statement fails."""
    if statement.call != "metadata":
        yield replace(ctx, spark=BrokenSpark(ctx.spark, statement.call, statement.part, statement.passing))
        return
    real = publish.iceberg_table
    calls: list[str] = []

    def table(on: Context, name: str) -> Any:
        found = real(on, name)
        if name != statement.table:
            return found
        operations = found.operations()

        def refresh() -> BrokenMetadata:
            return BrokenMetadata(ctx.spark, operations.refresh(), statement.part, statement.passing, calls)

        return SimpleNamespace(operations=lambda: SimpleNamespace(refresh=refresh, commit=operations.commit))

    with mock.patch.object(publish, "iceberg_table", table):
        yield replace(ctx, spark=BrokenSpark(ctx.spark))


def command_line(ctx: Context, name: str) -> tuple[int, str]:
    """One step through the command line on the context's session: its exit code and everything it printed, the traceback of an exception that left it
    included."""
    output = io.StringIO()
    arguments = [name, "--run", ctx.run_id, "--mode", ctx.mode, "--sealed-sha256", ctx.sealed_sha256, "--publish-dir", str(ctx.publish_dir)]
    with (
        mock.patch("scripts.lakehouse.session.spark_session", lambda *_: ctx.spark),
        mock.patch.object(publish, "load_plan", lambda: ctx.plan),
        mock.patch.object(publish, "build_store", lambda plan, local: ctx.store),
        contextlib.redirect_stdout(output),
        contextlib.redirect_stderr(output),
    ):
        try:
            code = publish.main([*arguments, "--accepted-result-sha256", ctx.accepted_result_sha256, "--local-warehouse", str(ctx.publish_dir)])
        except Exception:
            code = 1
            traceback.print_exc()
    return code, output.getvalue()


def refused_statements(ctx: Context, statements: Sequence[Broken], checks: Check) -> None:
    """Break each statement in turn, then complete the steps of the publish. The function of the step shows the refusal and its cause, and the command line
    shows what is printed."""
    for name in STEP_ORDER:
        for statement in (item for item in statements if item.step == name):
            label = f"[{ctx.run_id} {name}: {statement.table}: {statement.action}, {statement.call} {statement.part}]"
            failure: Exception | None = None
            with broken(ctx, statement) as failing:
                try:
                    step(failing, name)
                except Exception as error:
                    failure = error
            wanted = f"{statement.table}: {statement.action} failed (NullPointerException)"
            checks[f"{label} the refusal is the table, the action and the exception's class"] = isinstance(failure, PublishError) and str(failure) == wanted
            checks[f"{label} the exception stays chained"] = failure is not None and COMMIT_MARKER in str(failure.__cause__)
            with broken(ctx, statement) as failing:
                code, printed = command_line(failing, name)
            checks[f"{label} the command line exits 1 and prints the refusal without the message"] = (
                code == 1 and f"gold publish: {wanted}\n" in printed and COMMIT_MARKER not in printed
            )
        code, printed = command_line(replace(ctx, spark=BrokenSpark(ctx.spark)), name)
        checks[f"[{ctx.run_id}] the {name} step completes once every statement works"] = code == 0 and json.loads(printed.splitlines()[-1])["step"] == name


def statement_error_text(h: Harness) -> Check:
    """Every statement of a publish that can fail in Spark or in the catalog, one at a time: the refusal names the table, the action and the exception's
    class, the exception stays chained and its message is in no output of the command line. The interrupted publish then completes, so a refused statement
    leaves nothing that a rerun cannot pass."""
    h.fresh()
    checks = h.begin()
    first = h.context(80, 1, work="statement_first")
    refused_statements(first, BROKEN_FIRST_PUBLISH, checks)
    following = h.context(81, 9, work="statement_next")
    refused_statements(following, BROKEN_NEXT_PUBLISH, checks)
    following.sql(publish.DROP_COLUMNS, table=RUNS, columns="base_run")
    last = h.context(82, 9, work="statement_last")
    refused_statements(last, BROKEN_OLD_RUNS_TABLE, checks)
    view = reader_view(last)
    checks["the publishes commit the three runs once each"] = [row["run_id"] for row in publish.published_runs(last)] == [run_id(80), run_id(81), run_id(82)]
    checks["a reader finds the content of the last export"] = view.get("run_id") == run_id(82) and view.get("content") == expected_content(last)
    return checks


def drop_leftover(ctx: Context, name: str) -> None:
    """Run the candidates step's column change of one table for the context's export."""
    manifest, _, export_dir = publish.verified_export(ctx)
    publish.evolve_columns(ctx, name, publish.parquet_view(ctx, export_dir, name, manifest["tables"][name]))


def leftover_first_publish(h: Harness) -> Check:
    """A first publish that stopped leaves tables without main; the next export goes on with fewer columns, and also when it holds none of a table's columns."""
    checks = h.begin()
    h.fresh()
    fired = stops_at(h.context(20, 9, work="first_stopped"), "candidates:after_merge:fct_visit")
    ctx = h.context(23, 10, work="first_fewer")
    checks["the stopped first publish leaves no main and no row"] = fired and set(mains(ctx).values()) == {None} and publish.published_head(ctx) is None
    checks["the next export with fewer columns commits"] = commits(ctx)
    checks["the live schemas hold exactly the export's columns"] = {name: live_names(ctx, name) for name in ctx.plan.tables} == {
        name: [column for column, _ in item["columns"]] for name, item in publish.verified_export(ctx)[0]["tables"].items()
    }
    h.fresh()
    ctx = h.context(21, 2, work="first_replaced")
    publish.ensure_namespace(ctx)
    ctx.sql(publish.CREATE_TABLE, table=ctx.fq("dim_site"), columns="`old_name` string")
    checks["an export that holds none of the columns of a table without main commits"] = commits(ctx)
    checks["that table holds exactly the export's columns"] = live_names(ctx, "dim_site") == ["site_sk", "site_name"]
    return checks


def column_on_main_only(h: Harness) -> Check:
    """A column that a stopped commit put on main, before its ``publish_runs`` row, is a committed column: an export without it is refused."""
    committed_baseline(h)
    checks = h.begin()
    h.restore("r1")
    stopped = h.context(20, 9, work="main_only_stopped")
    fired = stops_at(stopped, "commit:after_ff:dim_site", STEP_ORDER)
    checks["main holds the column and the newest row does not"] = (
        fired
        and "site_tier" in [name for name, _ in publish.table_fields(stopped, "dim_site", mains(stopped)["dim_site"]).values()]
        and "site_tier" not in committed_names(stopped, "dim_site")
    )
    refused_unchanged(h.context(21, 2, work="main_only"), checks, "a column on main only", ("dim_site", "removes column site_tier"))
    return checks


def column_in_newest_row(h: Harness) -> Check:
    """A column of the newest row's snapshot is committed although main was rolled back; when the table no longer holds that snapshot, nothing is dropped."""
    committed_baseline(h)
    checks = h.begin()
    spark = h.restore("r1")
    published = h.context(20, 9, work="row_only_published")
    first = {name: int(head) for name, head in mains(published).items() if head is not None}
    checks["the set with the column commits"] = commits(published)
    named = int((publish.published_head(published) or {})["snapshot_set"]["dim_site"])
    q(spark, ROLLBACK_Q, namespace=published.namespace, name="dim_site", snapshot=first["dim_site"])
    ctx = h.context(21, 2, work="row_only")
    checks["main is back at the set without the column"] = mains(ctx)["dim_site"] == first["dim_site"]
    refused_unchanged(ctx, checks, "a column in the newest row only", ("dim_site", "removes column site_tier"))
    q(spark, EXPIRE_Q, namespace=ctx.namespace, name="dim_site", snapshot=named)
    held = {int(row[0]) for row in q(spark, SNAP_IDS_Q, table=ctx.fq("dim_site")).collect()}
    checks["the table no longer holds the snapshot that the row names"] = named not in held
    refused_unchanged(ctx, checks, "the row's snapshot is gone", ("dim_site", f"publish_runs names snapshot {named}", "no column is dropped"))
    return checks


def renamed_committed_column(h: Harness) -> Check:
    """A committed column that the live schema holds under another name keeps its field ID, so an export without that name is refused."""
    committed_baseline(h)
    checks = h.begin()
    spark = h.restore("r1")
    ctx = h.context(21, 2, work="renamed")
    q(spark, RENAME_Q, table=ctx.fq("fct_visit"), old="note", new="remark")
    checks["the live schema holds the committed field under the new name"] = "remark" in live_names(ctx, "fct_visit")
    refused_unchanged(ctx, checks, "a renamed committed column", ("fct_visit", "removes column remark"))
    return checks


def leftover_dry_run(h: Harness) -> Check:
    """The dry-run plan over leftover columns reads no error, changes nothing and names the columns that the publish would drop."""
    committed_baseline(h)
    checks = h.begin()
    h.restore("r1")
    fired = stops_at(h.context(20, 9, work="dry_stopped"), "candidates:after_branch:fct_visit")
    ctx = h.context(21, 2, work="dry_without")
    before = column_state(ctx)
    planned = plan_state(ctx)["tables"]
    checks["the plan reads no error and names the leftover column of each table"] = fired and {
        name: item.get("stale_columns", item.get("error")) for name, item in planned.items()
    } == {"fct_visit": ["visit_ordinal"], "dim_site": ["site_tier"], "bridge_pair": []}
    retyped = plan_state(h.context(24, 13, work="dry_retyped"))["tables"]["fct_visit"]
    checks["a retyped leftover column is named as dropped and as new, and the table as changed"] = (
        retyped.get("stale_columns"),
        retyped.get("new_columns"),
        retyped.get("same"),
    ) == (["visit_ordinal"], ["visit_ordinal"], False)
    kept = plan_state(h.context(22, 9, work="dry_with"))["tables"]
    checks["an export with the columns plans no drop and no add"] = all(item.get("stale_columns") == [] == item.get("new_columns") for item in kept.values())
    checks["the plans changed no column and no branch"] = column_state(ctx) == before and all(
        ctx.branch not in publish.table_refs(ctx, name) for name in ctx.plan.tables
    )
    return checks


def base_pin_and_extract(h: Harness) -> Check:
    """A model set pins the domain matrices of the newest committed base run in the features namespace and exports exactly those snapshots."""
    from scripts.features import features_input, features_publish

    spark = h.fresh()
    checks = h.begin()
    plan = features_publish.publish_plan(MODE)
    domain = features_input.base_tables()
    folder = h.root / "base_pin"
    folder.mkdir()
    ctx = Context(spark, plan, "gold_0000a001", MODE, folder, "", create_namespace=True, needs_sealed=False)
    publish.ensure_namespace(ctx)
    publish.ensure_runs_table(ctx)
    rows = {name: [(f"s{index}", float(index)) for index in range(3)] for name in domain}
    snapshots: dict[str, int] = {}
    for name in domain:
        spark.sql(f"CREATE TABLE {ctx.fq(name)} (spine_key string, v double) USING iceberg TBLPROPERTIES ('format-version' = '2')")
        spark.createDataFrame(rows[name], "spine_key string, v double").createOrReplaceTempView("base_rows")
        q(spark, BASE_INSERT, table=ctx.fq(name))
        snapshots[name] = int(q(spark, LAST_SNAPSHOT_Q, table=ctx.fq(name)).collect()[0][0])
    inputs = features_input.BASE_INPUTS_TABLE
    spark.sql(f"CREATE TABLE {ctx.fq(inputs)} (feature_schema_sha256 string) USING iceberg TBLPROPERTIES ('format-version' = '2')")
    q(spark, INPUTS_INSERT, table=ctx.fq(inputs), digest="d" * 64)
    snapshots[inputs] = int(q(spark, LAST_SNAPSHOT_Q, table=ctx.fq(inputs)).collect()[0][0])

    def commit(run: str, names: list[str], hour: int, at: dict[str, int] | None = None, base: str | None = None) -> None:
        row = {
            "run_id": run,
            "mode": MODE,
            "committed_at": datetime(2026, 11, 9, hour, tzinfo=UTC).isoformat(),
            "sealed_sha256": "a" * 64,
            "export_manifest_sha256": "b" * 64,
            "backup_name": "catalog_backup_x.json",
            "backup_sha256": "c" * 64,
            "snapshot_set": {name: (at or snapshots).get(name, 1) for name in names},
            "base_run": base,
        }
        view = publish.runs_view(ctx, row)
        spark.sql(publish.MERGE_RUN.format(table=ctx.fq(plan.runs_table), view=view))

    every = sorted(plan.tables)
    base_run = "features_0000b001"
    commit(base_run, every, 1)
    commit("gold_0000c001", ["feature_matrix_m1"], 3, base=base_run)
    pin_path = folder / features_input.BASE_PIN_NAME
    record = features_input.pin_base(ctx, pin_path, base_run)
    checks["the pin names the six domain matrices at the snapshots of the base run, read from the real catalog"] = record["snapshot_set"] == {
        n: snapshots[n] for n in domain
    }
    # Every matrix moves on after the pin: a newer snapshot whose values are all shifted by 1000, published by a newer base run. An extract that read the
    # current tables instead of the pinned snapshots would return the shifted values, which the exact row check below refuses.
    advanced: dict[str, int] = {}
    for name in domain:
        q(spark, ADVANCE_Q, table=ctx.fq(name))
        advanced[name] = int(q(spark, LAST_SNAPSHOT_Q, table=ctx.fq(name)).collect()[0][0])
    checks["every matrix has a newer snapshot than its pinned one"] = all(advanced[n] != snapshots[n] for n in domain)
    q(spark, INPUTS_ADVANCE, table=ctx.fq(inputs), digest="e" * 64)
    advanced[inputs] = int(q(spark, LAST_SNAPSHOT_Q, table=ctx.fq(inputs)).collect()[0][0])
    commit("gold_0000b002", every, 5, advanced)
    checks["a retry after a newer base run was committed returns the same pin"] = features_input.pin_base(ctx, pin_path, base_run) == record
    older = refusal_of(lambda: features_input.pin_base(ctx, folder / "second.json", base_run))
    checks["an older base run is refused for a new pin and both runs are named"] = "gold_0000b002" in older and base_run in older
    pin_sha = publish.sha256_file(pin_path)
    first = features_input.extract(ctx, folder, pin_sha, base=True)
    manifest = publish.read_record(folder / features_input.BASE_INPUT_NAME / "manifest.json")[0]
    extracted = {
        name: sorted((str(row[0]), float(row[1])) for row in spark.read.parquet(str(folder / features_input.BASE_INPUT_NAME / name)).collect())
        for name in domain
    }
    checks["the extract writes one Parquet table per domain matrix at its pinned snapshot"] = set(manifest["snapshot_set"]) == set(domain) and all(
        len(list((folder / features_input.BASE_INPUT_NAME / name).glob("*.parquet"))) >= 1 for name in domain
    )
    checks["each extracted matrix holds exactly its pinned rows, none of the newer snapshot's shifted values"] = all(
        extracted[name] == sorted(rows[name]) for name in domain
    )
    checks["the manifest names the feature schema that the pinned base run recorded, not the newer run's"] = manifest["feature_schema_sha256"] == "d" * 64
    again = features_input.extract(ctx, folder, pin_sha, base=True)
    checks["a repeated extract leaves the same manifest"] = again["snapshot_set"] == first["snapshot_set"] and again["pins_sha256"] == first["pins_sha256"]
    checks["an extract with another pin digest is refused"] = "changed after launcher acceptance" in refusal_of(
        lambda: features_input.extract(ctx, folder, "0" * 64, base=True), (PipelineError,)
    )
    return checks


CASES: dict[str, Case] = {
    "iceberg_check": iceberg_check,
    "happy_path": happy_path,
    "layer_dictionaries": layer_dictionaries,
    "empty_branch_inserts": empty_branch_inserts,
    "branch_isolation": branch_isolation,
    "interruptions": interruptions,
    "recovery_snapshot": recovery_snapshot,
    "retry_no_double_commit": retry_no_double_commit,
    "tamper_and_order": tamper_and_order,
    "main_moved_refused": main_moved_refused,
    "branch_moved_before_ff": branch_moved_before_ff,
    "main_moved_before_ff": main_moved_before_ff,
    "rollback_before_commit": rollback_before_commit,
    "sibling_candidate_refused": sibling_candidate_refused,
    "swap_applied_branch_moved": swap_applied_branch_moved,
    "commit_error_text": commit_error_text,
    "metadata_read_error_text": metadata_read_error_text,
    "branch_moved_before_drop": branch_moved_before_drop,
    "refs_read_error_text": refs_read_error_text,
    "branch_cleanup_read_error": branch_cleanup_read_error,
    "branch_cleanup_ref_error": branch_cleanup_ref_error,
    "branch_cleanup_first_lookup_error": branch_cleanup_first_lookup_error,
    "branch_moved_after_recovery": branch_moved_after_recovery,
    "foreign_refs_survive": foreign_refs_survive,
    "export_and_consumer": export_and_consumer,
    "rejected_result_commit": rejected_result_commit,
    "namespace_guard": namespace_guard,
    "backup_store": backup_store,
    "maintenance": maintenance_cases,
    "maintenance_protection": maintenance_protection,
    "reader_discovery": reader_discovery,
    "contract_plan": contract_plan,
    "schema_evolution": schema_evolution,
    "added_column_all_null": added_column_all_null,
    "leftover_column_dropped": leftover_column_dropped,
    "leftover_after_refusal": leftover_after_refusal,
    "leftover_column_rerun": leftover_column_rerun,
    "leftover_beside_committed": leftover_beside_committed,
    "leftover_column_retyped": leftover_column_retyped,
    "dropped_column_commit": dropped_column_commit,
    "dropped_column_reconcile": dropped_column_reconcile,
    "dropped_column_partial_commit": dropped_column_partial_commit,
    "leftover_error_text": leftover_error_text,
    "statement_error_text": statement_error_text,
    "leftover_first_publish": leftover_first_publish,
    "column_on_main_only": column_on_main_only,
    "column_in_newest_row": column_in_newest_row,
    "renamed_committed_column": renamed_committed_column,
    "leftover_dry_run": leftover_dry_run,
    "base_pin_and_extract": base_pin_and_extract,
    "fingerprint_null_position": fingerprint_null_position,
    "readback": readback,
}
STAMP = ""


def main(argv: Sequence[str] | None = None) -> int:
    global STAMP
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--case", action="extend", nargs="+", default=[], choices=sorted(CASES))
    parser.add_argument("--stamp", default=datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ"))
    args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    STAMP = args.stamp
    out = REPORT_ROOT / STAMP
    out.mkdir(parents=True, exist_ok=True)
    results = []
    with tempfile.TemporaryDirectory(prefix="gp") as scratch:
        h = Harness(Path(scratch))
        for name in args.case or [n for n in CASES if n != "readback"]:
            error = ""
            checks: Check = {}
            h.partial = {}
            try:
                checks = CASES[name](h)
            except Exception as exc:
                checks = dict(h.partial)
                error = f"{type(exc).__name__}: {str(exc)[:300]}\n{traceback.format_exc()[-1200:]}"
            status = "pass" if checks and all(checks.values()) and not error else "fail"
            results.append({"case": name, "status": status, "checks": checks, "error": error})
            sys.stdout.write(f"{'ok' if status == 'pass' else 'FAIL':<5} {name}\n")
            for check, ok in checks.items():
                if not ok:
                    sys.stdout.write(f"      failed: {check}\n")
            if error:
                sys.stdout.write(f"      error: {error.splitlines()[0]}\n")
        if h.spark is not None:
            h.spark.stop()
        versions = scratch + "/iceberg_versions.json"
        if Path(versions).is_file():
            shutil.copy2(versions, out / "iceberg_versions.json")
    (out / f"cases_{'_'.join(args.case) if args.case else 'all'}.json").write_text(json.dumps(results, indent=2) + "\n")
    return 0 if all(r["status"] == "pass" for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
