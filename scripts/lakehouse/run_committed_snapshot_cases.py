"""Cases of the post-commit recovery snapshot that every publish writes, on a stand-in Spark session and stores (no Spark, Docker, AWS or Polaris).

Run from the repository root: ``.venv/bin/python -m scripts.lakehouse.run_committed_snapshot_cases``. The functions under test are the ones ``commit_publish``
calls (``committed_document``, ``write_committed_snapshot`` and ``ensure_committed_snapshot`` of ``scripts.lakehouse.gold_publish``) and the stores
(``FolderStore`` and ``S3Store``). The stand-in session answers the four statements those functions send (table existence, refs, metadata log and the run
row) from a dictionary, so each case sets the catalog state exactly: ``main`` of each table, the newest metadata file and the ``publish_runs`` rows. The cases
show what is written, when it is refused and that the snapshot is the one ``catalog_restore`` reads and resolves to the committed set. The order inside
``commit_publish`` (compare-and-swap commit of main, run row, snapshot, ``commit.json``) needs Spark: ``run_gold_publish_cases`` covers it (its
``recovery_snapshot`` case).
"""

from __future__ import annotations

import ast
import hashlib
import json
import os
import sys
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import data_key
from scripts.infrastructure.postgres_backup_fakes import STAND_IN_DATA_KEY, StandInS3
from scripts.lakehouse import catalog_restore
from scripts.lakehouse import gold_publish as publish
from scripts.lakehouse.gold_publish import Context, FolderStore, Plan, PublishError, S3Store
from scripts.lakehouse.run_catalog_restore_e2e import ACCESS, BUCKET, MAIN, StandInPolaris

REPO_ROOT = Path(__file__).resolve().parents[2]
OUTPUT = REPO_ROOT / "data" / "e2e" / "committed_snapshot"
RUN = "gold_aaaaaaaa"
OTHER_RUN = "gold_bbbbbbbb"
SHA = "a" * 64
PLAN = Plan(
    tables={"fct_visit": ("visit_key",), "dim_site": ("site_sk",)},
    namespaces={"publish_fixture": "gold_fixture", "real": "gold"},
    branch_prefix="run_",
    runs_table="publish_runs",
    backup_prefix="lakehouse/catalog_backups/",
    retain_sets=2,
    expire_after_days=7,
    orphan_after_days=3,
)
SNAPSHOT_SET = {"fct_visit": 1101, "dim_site": 1202}
RUNS_MAIN = 9001


class Rows(list[Any]):
    def collect(self) -> list[Any]:
        return list(self)


class StandInSpark:
    """The catalog as a dictionary: ``tables`` maps a table to its refs and newest metadata file, ``runs`` holds the publish_runs rows."""

    def __init__(self) -> None:
        self.tables: dict[str, dict[str, Any]] = {}
        self.runs: list[tuple[Any, ...]] = []
        self.catalog = SimpleNamespace(tableExists=lambda fq: fq in self.tables)

    def table(self, fq: str) -> Any:
        return SimpleNamespace(schema=SimpleNamespace(fields=[SimpleNamespace(name=name) for name, _ in publish.RUNS_COLUMNS]))

    def sql(self, text: str) -> Rows:
        source = text.split(" FROM ", 1)[1]
        if source.endswith(".refs"):
            return Rows((name, "BRANCH", snapshot) for name, snapshot in self.tables[source.removesuffix(".refs")]["refs"].items())
        if ".metadata_log_entries" in source:
            found = self.tables[source.split(".metadata_log_entries")[0]].get("file")
            return Rows([(found,)] if found else [])
        if " ORDER BY committed_at ASC" in source:
            return Rows(sorted(self.runs, key=lambda row: (row[2], row[0])))
        if " WHERE run_id = " in source:
            run = source.split("run_id = '", 1)[1].rstrip("'")
            return Rows(row for row in self.runs if row[0] == run)
        raise AssertionError(f"the stand-in does not know: {text}")


def metadata_file(namespace: str, table: str, sequence: int) -> str:
    name = hashlib.sha256(f"{namespace}.{table}.{sequence}".encode()).hexdigest()
    uuid = f"{name[:8]}-{name[8:12]}-{name[12:16]}-{name[16:20]}-{name[20:32]}"
    found = f"s3://{BUCKET}/lakehouse/{namespace}/{table}/metadata/{sequence:05d}-{uuid}.metadata.json"
    return found


def committed_catalog(run: str = RUN, snapshot_set: dict[str, int] | None = None) -> StandInSpark:
    """A catalog right after the commit of ``run``: main of each table is its snapshot, the branch is dropped and the run's row is merged."""
    spark = StandInSpark()
    wanted = snapshot_set or SNAPSHOT_SET
    for index, (name, snapshot) in enumerate(sorted(wanted.items()), start=5):
        spark.tables[f"hai_lakehouse.gold.{name}"] = {"refs": {"main": snapshot}, "file": metadata_file("gold", name, index)}
    spark.tables["hai_lakehouse.gold.publish_runs"] = {"refs": {"main": RUNS_MAIN}, "file": metadata_file("gold", "publish_runs", 11)}
    spark.runs = [
        (run, "real", datetime(2026, 11, 17, 12, tzinfo=UTC), SHA, "b" * 64, f"catalog_backup_{run}.json", "c" * 64, json.dumps(wanted, sort_keys=True), None)
    ]
    return spark


def context(spark: StandInSpark, store: Any, run: str = RUN) -> Context:
    return Context(spark, PLAN, run, "real", Path(tempfile.mkdtemp(prefix="committed_publish_")), SHA, store, accepted_result_sha256="d" * 64)


def new_store() -> FolderStore:
    return FolderStore(Path(tempfile.mkdtemp(prefix="committed_store_")))


def refused(action: Callable[[], Any]) -> str | None:
    try:
        action()
    except PublishError as error:
        return str(error)
    return None


def write_snapshot(spark: StandInSpark, store: Any) -> Any:
    return publish.write_committed_snapshot(context(spark, store), SNAPSHOT_SET)


def ensure_snapshot(spark: StandInSpark, store: Any) -> Any:
    return publish.ensure_committed_snapshot(context(spark, store), SNAPSHOT_SET)


def listing(store: FolderStore) -> list[str]:
    return sorted(path.name for path in store.root.iterdir() if path.is_file() and not path.name.endswith(".tmp")) if store.root.exists() else []


def case_writes_the_snapshot_once_from_the_committed_state() -> dict[str, bool]:
    store = new_store()
    ctx = context(committed_catalog(), store)
    result = publish.write_committed_snapshot(ctx, SNAPSHOT_SET)
    document = json.loads(store.get(publish.committed_name(RUN)))
    return {
        "one object named for the run is created": listing(store) == [f"catalog_committed_{RUN}.json"] and result["created"] is True,
        "it is a committed schema 2 snapshot of this run and namespace": (document["schema"], document["kind"], document["run_id"], document["namespace"])
        == (2, "committed", RUN, "gold"),
        "it holds the snapshot set and the main snapshot of each table": document["snapshot_set"] == SNAPSHOT_SET
        and {name: document["tables"][name]["main_snapshot_id"] for name in SNAPSHOT_SET} == SNAPSHOT_SET,
        "it holds the newest metadata file of each table and of the runs table": document["tables"]["fct_visit"]["metadata_file"]
        == metadata_file("gold", "fct_visit", 6)
        and document["tables"]["publish_runs"]
        == {"metadata_file": metadata_file("gold", "publish_runs", 11), "main_snapshot_id": RUNS_MAIN, "runs": {RUN: SNAPSHOT_SET}},
        "it names the run row's digests and no time": set(document["publish_run"]) == {"sealed_sha256", "export_manifest_sha256", "backup_sha256"}
        and "committed_at" not in json.dumps(document),
        "the result names the snapshot's digest": result["snapshot_sha256"] == hashlib.sha256(store.get(publish.committed_name(RUN))).hexdigest(),
    }


def case_it_refuses_a_table_whose_main_is_not_the_committed_snapshot() -> dict[str, bool]:
    store = new_store()
    spark = committed_catalog()
    spark.tables["hai_lakehouse.gold.dim_site"]["refs"] = {"main": 1, "run_aaaaaaaa": 1202}
    message = refused(lambda: publish.write_committed_snapshot(context(spark, store), SNAPSHOT_SET))
    return {
        "the step stops and names the table": message is not None and "dim_site" in message and "main" in message,
        "nothing is written": listing(store) == [],
    }


def case_it_refuses_when_the_run_row_is_missing_or_names_another_set() -> dict[str, bool]:
    checks = {}
    missing = committed_catalog()
    missing.runs = []
    other = committed_catalog()
    other.runs = [(*other.runs[0][:7], json.dumps({"fct_visit": 1, "dim_site": 2}), None)]
    for name, spark in (("no row", missing), ("a row with another set", other)):
        store = new_store()
        message = refused(partial(write_snapshot, spark, store))
        checks[f"{name}: refused, nothing written"] = message is not None and "publish_runs row" in message and listing(store) == []
    return checks


def case_it_refuses_a_table_without_a_metadata_file() -> dict[str, bool]:
    store = new_store()
    spark = committed_catalog()
    spark.tables["hai_lakehouse.gold.fct_visit"]["file"] = None
    message = refused(lambda: publish.write_committed_snapshot(context(spark, store), SNAPSHOT_SET))
    return {"refused": message is not None and "metadata file" in message, "nothing is written": listing(store) == []}


def case_an_identical_rerun_leaves_the_snapshot_alone() -> dict[str, bool]:
    store = new_store()
    ctx = context(committed_catalog(), store)
    publish.write_committed_snapshot(ctx, SNAPSHOT_SET)
    path = store.root / publish.committed_name(RUN)
    before = (path.read_bytes(), path.stat().st_mtime_ns, path.stat().st_ino)
    again = publish.ensure_committed_snapshot(ctx, SNAPSHOT_SET)
    return {
        "the rerun reports it was not created": again.get("created") is False and "skipped" not in again,
        "the object is the same file with the same bytes": (path.read_bytes(), path.stat().st_mtime_ns, path.stat().st_ino) == before,
        "no other object appeared": listing(store) == [path.name],
    }


def case_a_different_snapshot_of_the_run_is_refused_and_kept() -> dict[str, bool]:
    store = new_store()
    first = context(committed_catalog(), store)
    publish.write_committed_snapshot(first, SNAPSHOT_SET)
    path = store.root / publish.committed_name(RUN)
    kept = path.read_bytes()
    moved = committed_catalog()
    moved.tables["hai_lakehouse.gold.fct_visit"]["file"] = metadata_file("gold", "fct_visit", 99)
    message = refused(lambda: publish.ensure_committed_snapshot(context(moved, store), SNAPSHOT_SET))
    return {
        "the rerun stops and says it never replaces": message is not None and "never replaced" in message,
        "the existing snapshot is unchanged": path.read_bytes() == kept,
    }


def case_a_rerun_of_a_run_after_a_sibling_commit_leaves_its_snapshot_unchanged() -> dict[str, bool]:
    """Two model-set runs share the publish_runs ledger: the second commit advances the ledger's metadata file and main but moves no table of the first."""
    store = new_store()
    spark = committed_catalog()
    first = context(spark, store)
    publish.write_committed_snapshot(first, SNAPSHOT_SET)
    path = store.root / publish.committed_name(RUN)
    before = (path.read_bytes(), path.stat().st_ino)
    sibling = {"fct_visit": 1101, "dim_site": 1202}
    spark.tables["hai_lakehouse.gold.publish_runs"] = {"refs": {"main": RUNS_MAIN + 1}, "file": metadata_file("gold", "publish_runs", 12)}
    spark.runs.append(
        (OTHER_RUN, "real", datetime(2026, 11, 17, 18, tzinfo=UTC), SHA, "b" * 64, f"catalog_backup_{OTHER_RUN}.json", "c" * 64, json.dumps(sibling), None)
    )
    answer = publish.ensure_committed_snapshot(first, SNAPSHOT_SET)
    return {
        "the rerun succeeds and reports the snapshot was not created": answer.get("created") is False and "skipped" not in answer,
        "the stored snapshot is the same file with the same bytes": (path.read_bytes(), path.stat().st_ino) == before,
        "no other object appeared": listing(store) == [path.name],
    }


def case_a_sibling_commit_does_not_excuse_a_different_table_state() -> dict[str, bool]:
    store = new_store()
    spark = committed_catalog()
    publish.write_committed_snapshot(context(spark, store), SNAPSHOT_SET)
    path = store.root / publish.committed_name(RUN)
    kept = path.read_bytes()
    spark.tables["hai_lakehouse.gold.publish_runs"] = {"refs": {"main": RUNS_MAIN + 1}, "file": metadata_file("gold", "publish_runs", 12)}
    spark.tables["hai_lakehouse.gold.dim_site"]["file"] = metadata_file("gold", "dim_site", 77)
    message = refused(lambda: publish.ensure_committed_snapshot(context(spark, store), SNAPSHOT_SET))
    return {
        "a changed table of the run is still refused": message is not None and "never replaced" in message,
        "the stored snapshot is unchanged": path.read_bytes() == kept,
    }


def case_a_rerun_accepts_a_new_metadata_file_only_where_its_run_branch_is_left() -> dict[str, bool]:
    """The commit left the run branch of fct_visit and another writer moved it: fct_visit has a new metadata file while main stays at the committed
    snapshot. The rerun accepts that and keeps the stored snapshot. A new metadata file of dim_site, whose run branch is gone, is still refused."""
    store = new_store()
    spark = committed_catalog()
    branch = publish.branch_name(PLAN.branch_prefix, RUN)
    spark.tables["hai_lakehouse.gold.fct_visit"]["refs"][branch] = SNAPSHOT_SET["fct_visit"]
    publish.write_committed_snapshot(context(spark, store), SNAPSHOT_SET)
    path = store.root / publish.committed_name(RUN)
    kept = path.read_bytes()
    spark.tables["hai_lakehouse.gold.fct_visit"]["refs"][branch] = 4242
    spark.tables["hai_lakehouse.gold.fct_visit"]["file"] = metadata_file("gold", "fct_visit", 99)
    answer: dict[str, Any] = {}
    message = refused(lambda: answer.update(ensure_snapshot(spark, store)))
    accepted = message is None and answer.get("created") is False and path.read_bytes() == kept
    spark.tables["hai_lakehouse.gold.dim_site"]["file"] = metadata_file("gold", "dim_site", 77)
    other = refused(partial(ensure_snapshot, spark, store))
    return {
        "a new metadata file of a table whose run branch is left is accepted and the snapshot kept": accepted,
        "a new metadata file of a table without its run branch is still refused": other is not None and "never replaced" in other,
        "the stored snapshot is unchanged": path.read_bytes() == kept,
    }


def case_a_stored_snapshot_of_another_shape_is_refused_even_when_only_the_ledger_differs() -> dict[str, bool]:
    store = new_store()
    spark = committed_catalog()
    publish.write_committed_snapshot(context(spark, store), SNAPSHOT_SET)
    path = store.root / publish.committed_name(RUN)
    stored = json.loads(path.read_bytes())
    stored["tables"].pop("publish_runs")
    path.write_bytes(publish.canonical(stored))
    kept = path.read_bytes()
    message = refused(lambda: publish.ensure_committed_snapshot(context(spark, store), SNAPSHOT_SET))
    return {
        "a snapshot without a ledger entry is refused": message is not None and "never replaced" in message,
        "it is not rewritten": path.read_bytes() == kept,
    }


def ledger_runs(path: Path) -> dict[str, Any]:
    return dict(json.loads(path.read_bytes())["tables"]["publish_runs"].get("runs", {}))


def case_the_snapshot_records_the_committed_runs_of_the_ledger() -> dict[str, bool]:
    store = new_store()
    spark = committed_catalog()
    spark.runs.append(
        (OTHER_RUN, "real", datetime(2026, 11, 17, 18, tzinfo=UTC), SHA, "b" * 64, "x", "c" * 64, json.dumps({"fct_visit": 1, "dim_site": 2}), None)
    )
    publish.write_committed_snapshot(context(spark, store), SNAPSHOT_SET)
    runs = ledger_runs(store.root / publish.committed_name(RUN))
    return {"the ledger entry holds each committed run with its snapshot set": runs == {RUN: SNAPSHOT_SET, OTHER_RUN: {"fct_visit": 1, "dim_site": 2}}}


def case_a_stored_ledger_without_this_runs_commit_is_refused() -> dict[str, bool]:
    checks = {}
    for name, runs in (
        ("another run only", {OTHER_RUN: SNAPSHOT_SET}),
        ("this run with another snapshot set", {RUN: {"fct_visit": 1, "dim_site": 2}}),
        ("no runs at all", {}),
    ):
        store = new_store()
        spark = committed_catalog()
        publish.write_committed_snapshot(context(spark, store), SNAPSHOT_SET)
        path = store.root / publish.committed_name(RUN)
        stored = json.loads(path.read_bytes())
        stored["tables"]["publish_runs"]["runs"] = runs
        path.write_bytes(publish.canonical(stored))
        kept = path.read_bytes()
        spark.tables["hai_lakehouse.gold.publish_runs"] = {"refs": {"main": RUNS_MAIN + 1}, "file": metadata_file("gold", "publish_runs", 12)}
        message = refused(partial(ensure_snapshot, spark, store))
        checks[f"{name}: refused and kept"] = message is not None and "never replaced" in message and path.read_bytes() == kept
    return checks


def case_a_stored_ledger_with_this_run_and_other_runs_is_accepted() -> dict[str, bool]:
    store = new_store()
    spark = committed_catalog()
    publish.write_committed_snapshot(context(spark, store), SNAPSHOT_SET)
    path = store.root / publish.committed_name(RUN)
    stored = json.loads(path.read_bytes())
    stored["tables"]["publish_runs"]["runs"] = {RUN: SNAPSHOT_SET, OTHER_RUN: {"fct_visit": 5, "dim_site": 6}}
    path.write_bytes(publish.canonical(stored))
    kept = path.read_bytes()
    answer = publish.ensure_committed_snapshot(context(spark, store), SNAPSHOT_SET)
    return {"the rerun succeeds": answer.get("created") is False, "the stored snapshot is unchanged": path.read_bytes() == kept}


def case_equal_content_after_parsing_passes_and_a_field_change_fails() -> dict[str, bool]:
    store = new_store()
    spark = committed_catalog()
    ctx = context(spark, store)
    publish.write_committed_snapshot(ctx, SNAPSHOT_SET)
    path = store.root / publish.committed_name(RUN)
    original = path.read_bytes()
    path.write_bytes(original + b" \n")
    spaced = publish.ensure_committed_snapshot(ctx, SNAPSHOT_SET)
    kept_spaced = path.read_bytes() == original + b" \n"
    path.write_bytes(json.dumps(json.loads(original), indent=4).encode())
    reindented = publish.ensure_committed_snapshot(ctx, SNAPSHOT_SET)
    stored = json.loads(original)
    stored["snapshot_set"]["fct_visit"] += 1
    path.write_bytes(publish.canonical(stored))
    message = refused(lambda: publish.ensure_committed_snapshot(ctx, SNAPSHOT_SET))
    return {
        "a whitespace-only difference passes and the file is left alone": spaced.get("created") is False and kept_spaced,
        "a re-indented copy of the same content passes": reindented.get("created") is False,
        "a changed field is refused": message is not None and "never replaced" in message,
    }


def case_a_rerun_after_a_later_commit_writes_nothing() -> dict[str, bool]:
    store = new_store()
    later = committed_catalog(OTHER_RUN, {"fct_visit": 2101, "dim_site": 2202})
    ctx = context(later, store, run=RUN)
    answer = publish.ensure_committed_snapshot(ctx, SNAPSHOT_SET)
    return {"it reports that main moved": "main moved" in str(answer.get("skipped")), "nothing is written": listing(store) == []}


def case_a_rerun_after_an_interruption_writes_the_missing_snapshot() -> dict[str, bool]:
    store = new_store()
    answer = publish.ensure_committed_snapshot(context(committed_catalog(), store), SNAPSHOT_SET)
    return {"the snapshot is created by the rerun": answer.get("created") is True and listing(store) == [f"catalog_committed_{RUN}.json"]}


def case_the_stores_create_an_object_only_once() -> dict[str, bool]:
    folder = new_store()
    first, second = folder.put_new("one.json", b"first"), folder.put_new("one.json", b"second")
    client = StandInS3()
    s3 = S3Store(client, BUCKET, "lakehouse/silver/catalog_backups/")
    failing = StandInS3()
    failing.put_error = ConnectionError("lost")
    # The task definition names the bucket and the data key together.
    with mock.patch.dict(os.environ, {data_key.VARIABLE: STAND_IN_DATA_KEY}):
        created, repeated = s3.put_new("catalog_committed_x.json", b"first"), s3.put_new("catalog_committed_x.json", b"second")
        try:
            S3Store(failing, BUCKET, "lakehouse/silver/catalog_backups/").put_new("x.json", b"1")
            raised = False
        except ConnectionError:
            raised = True
    keyless = StandInS3()
    with mock.patch.dict(os.environ):
        os.environ.pop(data_key.VARIABLE, None)
        try:
            S3Store(keyless, BUCKET, "lakehouse/silver/catalog_backups/").put_new("x.json", b"1")
            refusal = ""
        except data_key.DataKeyError as error:
            refusal = str(error)
    return {
        "a folder creates once and keeps the first bytes": (first, second) == (True, False)
        and folder.get("one.json") == b"first"
        and listing(folder) == ["one.json"],
        "S3 creates once with a conditional write and keeps the first bytes": (created, repeated) == (True, False)
        and client.objects["lakehouse/silver/catalog_backups/catalog_committed_x.json"] == b"first"
        and all(put["if_none_match"] == "*" and put["key_id"] == STAND_IN_DATA_KEY for put in client.puts),
        "a write without the data key is refused by name and sent nowhere": data_key.VARIABLE in refusal and not keyless.puts,
        "any other S3 failure is raised, not read as 'exists'": raised,
    }


# The steps that get the backup store in each publish module: silver's carry step backs up and commits too.
STORE_STEPS = {
    "scripts/lakehouse/gold_publish.py": ("backup", "commit"),
    "scripts/lakehouse/silver_publish.py": ("backup", "commit", "carry"),
    "scripts/features/features_publish.py": ("backup", "commit"),
}


def case_the_commit_step_gets_a_backup_store_in_all_three_publish_modules() -> dict[str, bool]:
    checks = {}
    for path, steps in STORE_STEPS.items():
        tree = ast.parse((REPO_ROOT / path).read_text(encoding="utf-8"))
        calls = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.IfExp) and isinstance(node.body, ast.Call) and getattr(node.body.func, "id", "") == "build_store"
        ]
        checks[f"{path}: the store is built for {', '.join(steps)}"] = bool(calls) and all(
            isinstance(call.test, ast.Compare) and isinstance(call.test.ops[0], ast.In) and ast.literal_eval(call.test.comparators[0]) == steps
            for call in calls
        )
    return checks


class Adapter:
    """A folder store seen as the bucket folders ``catalog_restore`` lists."""

    def __init__(self, store: FolderStore, prefix: str) -> None:
        self.store, self.prefix = store, prefix

    def names(self, prefix: str) -> list[str]:
        return [self.prefix + name for name in listing(self.store)] if prefix == self.prefix else []

    def read(self, key: str) -> bytes:
        return self.store.get(key.removeprefix(self.prefix))


def case_catalog_restore_reads_the_snapshot_and_a_reader_sees_the_committed_set() -> dict[str, bool]:
    store = new_store()
    spark = committed_catalog()
    publish.write_committed_snapshot(context(spark, store), SNAPSHOT_SET)
    for entry in json.loads(store.get(publish.committed_name(RUN)))["tables"].values():
        MAIN[entry["metadata_file"]] = entry["main_snapshot_id"]
    items = catalog_restore.read_items(Adapter(store, "lakehouse/catalog_backups/"), BUCKET)
    polaris = StandInPolaris(("gold",))
    rows = catalog_restore.restore_items(polaris, ACCESS, items, apply=True, deadline=100.0, clock=lambda: 0.0)
    resolved = {
        name: catalog_restore.main_of(polaris("GET", f"/api/catalog/v1/hai_lakehouse/namespaces/gold/tables/{name}", ACCESS)[1])
        for name in (*SNAPSHOT_SET, "publish_runs")
    }
    return {
        "the restore reads exactly the tables of the snapshot": sorted(item.table for item in items) == ["dim_site", "fct_visit", "publish_runs"],
        "every table is registered": {row["outcome"] for row in rows} == {"registered"},
        "every table resolves to its committed main snapshot": resolved == {**SNAPSHOT_SET, "publish_runs": RUNS_MAIN},
    }


CASES: dict[str, Callable[[], dict[str, bool]]] = {
    function.__name__.removeprefix("case_"): function
    for function in (
        case_a_different_snapshot_of_the_run_is_refused_and_kept,
        case_a_rerun_after_a_later_commit_writes_nothing,
        case_a_rerun_after_an_interruption_writes_the_missing_snapshot,
        case_a_rerun_accepts_a_new_metadata_file_only_where_its_run_branch_is_left,
        case_a_rerun_of_a_run_after_a_sibling_commit_leaves_its_snapshot_unchanged,
        case_a_sibling_commit_does_not_excuse_a_different_table_state,
        case_a_stored_ledger_with_this_run_and_other_runs_is_accepted,
        case_a_stored_ledger_without_this_runs_commit_is_refused,
        case_a_stored_snapshot_of_another_shape_is_refused_even_when_only_the_ledger_differs,
        case_an_identical_rerun_leaves_the_snapshot_alone,
        case_catalog_restore_reads_the_snapshot_and_a_reader_sees_the_committed_set,
        case_equal_content_after_parsing_passes_and_a_field_change_fails,
        case_it_refuses_a_table_whose_main_is_not_the_committed_snapshot,
        case_it_refuses_a_table_without_a_metadata_file,
        case_it_refuses_when_the_run_row_is_missing_or_names_another_set,
        case_the_commit_step_gets_a_backup_store_in_all_three_publish_modules,
        case_the_snapshot_records_the_committed_runs_of_the_ledger,
        case_the_stores_create_an_object_only_once,
        case_writes_the_snapshot_once_from_the_committed_state,
    )
}
if len(CASES) != sum(name.startswith("case_") for name in globals()):
    raise SystemExit("a case_ function is missing from CASES")
CASE_ERRORS = (AssertionError, LookupError, OSError, TypeError, ValueError, AttributeError, NameError, ImportError, PublishError, catalog_restore.RestoreError)


def main() -> int:
    """Run every case, save the outcomes and return 1 when any check failed."""
    results: dict[str, dict[str, bool]] = {}
    for name, function in CASES.items():
        try:
            results[name] = function()
        except CASE_ERRORS as error:
            results[name] = {f"the case ended with {type(error).__name__}: {error}": False}
    passed = all(all(checks.values()) for checks in results.values())
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    OUTPUT.mkdir(parents=True, exist_ok=True)
    (OUTPUT / f"report_{stamp}.json").write_text(json.dumps({"run_at_utc": stamp, "results": results, "passed": passed}, indent=2, sort_keys=True) + "\n")
    for name, checks in results.items():
        failed = [check for check, ok in checks.items() if not ok]
        sys.stdout.write(f"{'PASS' if not failed else 'FAIL'} {name}{': ' + '; '.join(failed) if failed else ''}\n")
    sys.stdout.write(f"{sum(all(checks.values()) for checks in results.values())} of {len(results)} cases passed\n")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
