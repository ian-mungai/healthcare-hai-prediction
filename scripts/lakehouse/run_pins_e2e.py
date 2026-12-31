"""Check the pin step in a throwaway Iceberg catalog with synthetic tables; never the project's catalog or S3.

Run ``.venv/bin/python -m scripts.lakehouse.catalog job pins_e2e``; it runs inside the Spark container. Reports stay in
data/e2e/pins/. Failure modes 890 to 892 are in plans/wave1_20261011/gate/pins_failure_modes.md.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import shutil
import sys
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest import mock

from orchestration import run_manifest
from scripts.lakehouse import manifest_source, pins

REPORT_ROOT = Path("data/e2e/pins")
NAMESPACE = "pins_check"
# Synthetic tables in the throwaway catalog; the names are constants of this file.
CREATE_SQL = "CREATE TABLE {catalog}.{namespace}.{table} (id INT) USING iceberg"
INSERT_SQL = "INSERT INTO {catalog}.{namespace}.{table} VALUES ({value})"
SNAPSHOT_SQL = "SELECT * FROM {catalog}.{namespace}.{table} VERSION AS OF {snapshot}"


def refused(action: Callable[[], object], reason: str) -> bool:
    """A call that must raise PinError with its intended reason."""
    try:
        action()
    except pins.PinError as error:
        return reason in str(error)
    return False


class RivalPublishes(Path):
    """A pins path whose existence check passes, after which a rival writer publishes its own pins first [904]."""

    def exists(self, *, follow_symlinks: bool = True) -> bool:
        absent = not super().exists(follow_symlinks=follow_symlinks)
        if absent and self.name == "pins.json":
            self.parent.mkdir(parents=True, exist_ok=True)
            super().write_text('{"first": "1"}\n')
        return not absent


def rival_keeps_its_pin(path: Path) -> bool:
    """A writer that loses the race after its check is refused, the rival's pin stays and no temporary file is left [904]."""
    racing = RivalPublishes(path)
    lost = refused(lambda: pins.write_once(racing, {"first": "2"}), "a run is pinned once")
    leftovers = [item.name for item in path.parent.iterdir() if item.name.endswith(".tmp")]
    return lost and pins.read_pins(path) == {"first": "1"} and not leftovers


def scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """Pin synthetic data and metadata tables and reject moved or absent snapshots."""
    from scripts.lakehouse.session import CATALOG

    sql = spark.sql
    sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NAMESPACE}")
    for table in ("first", "second", "file_metadata", "stored_copies", "column_map", "file_periods", "file_preambles", "empty"):
        sql(CREATE_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table=table))
    sql(INSERT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="first", value=1))
    sql(INSERT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="second", value=2))
    sql(INSERT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="file_metadata", value=1))
    sql(INSERT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="stored_copies", value=1))
    sql(INSERT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="column_map", value=1))
    sql(INSERT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="file_periods", value=1))
    sql(INSERT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="file_preambles", value=1))
    tables = ["column_map", "file_metadata", "file_periods", "file_preambles", "first", "second", "stored_copies"]
    path = root / "runs" / "silver_0a1b2c3d" / "pins.json"
    pinned = pins.current_snapshots(spark, CATALOG, NAMESPACE, tables)
    pins.write_once(path, pinned)
    written = pins.read_pins(path)
    results = {
        "pin writes every table with a numeric snapshot": sorted(written) == tables and all(value.isdigit() for value in written.values()),
        "verify passes while nothing moved": pins.differences(written, pins.current_snapshots(spark, CATALOG, NAMESPACE, tables)) == [],
        "a run is pinned once": refused(lambda: pins.write_once(path, pinned), "a run is pinned once"),
    }
    results["a writer that loses the race keeps the first pin"] = rival_keeps_its_pin(root / "runs" / "silver_1a2b3c4d" / "pins.json")
    sql(INSERT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="first", value=3))
    moved = pins.differences(written, pins.current_snapshots(spark, CATALOG, NAMESPACE, tables))
    results["verify names the table that moved"] = len(moved) == 1 and moved[0].startswith("first: ")
    sql(INSERT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="file_metadata", value=2))
    moved_metadata = pins.differences(written, pins.current_snapshots(spark, CATALOG, NAMESPACE, tables))
    results["verify refuses moved backing metadata"] = any(change.startswith("file_metadata: ") for change in moved_metadata)
    sql(INSERT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="stored_copies", value=2))
    moved_copies = pins.differences(written, pins.current_snapshots(spark, CATALOG, NAMESPACE, tables))
    results["verify refuses moved stored copies, the counts silver reads"] = any(change.startswith("stored_copies: ") for change in moved_copies)
    results["verify refuses moved column labels and preambles, which the silver tests read"] = moved_tests(spark, written, tables)
    results |= schema_scenarios(spark)
    results["a missing table stops the pin"] = refused(lambda: pins.current_snapshots(spark, CATALOG, NAMESPACE, ["first", "absent"]), "absent cannot be read")
    results["a table with no snapshot stops the pin"] = refused(
        lambda: pins.current_snapshots(spark, CATALOG, NAMESPACE, ["empty"]), "empty has no current snapshot"
    )
    bad = root / "bad.json"
    bad.write_text('{"first": "not-a-number"}')
    results["a malformed pins file is refused"] = refused(lambda: pins.read_pins(bad), "must be a non-empty JSON object")
    results["a malformed run ID is refused"] = refused(lambda: pins.run_path("run_a"), "is not of the form")
    results["the committed table map names only plain identifiers"] = len(manifest_source.mapped_tables()) > 0
    return results | source_scenarios(spark, root) | main_scenarios(spark, root)


MAIN_RUN, LAYER_RUN = "silver_5a5a5a5a", "silver_6b6b6b6b"
SILVER_SETTINGS = {
    "backup_prefix": "lakehouse/silver/catalog_backups/",
    "branch_prefix": "silver_publish_",
    "maintenance": {"expire_after_days": 7, "orphan_after_days": 7, "retain_sets": 3},
    "namespaces": {"publish_fixture": "silver_e2e", "real": "silver"},
    "runs_table": "publish_runs",
    "tables": {"silver_one": {"merge_key": ["one_key"]}},
}


def synthetic_manifest() -> run_manifest.RunManifest:
    """A run manifest of synthetic declarations: the bronze map names ``first``, ``second`` and ``never_declared``, the silver sources declare ``first`` and
    ``second``, and the pin policy is that of the pin code in this image."""
    sources = "sources:\n  - name: bronze\n    tables:\n      - name: first\n      - name: second\n"
    gold = json.dumps({"publish": {"tables": ["gold_one"]}})
    return run_manifest.build(
        revision="a" * 40,
        bronze_map=json.dumps({"tables": [{"table": name} for name in ("first", "second", "never_declared")]}),
        sources=sources,
        contracts={"silver": json.dumps({"publish": SILVER_SETTINGS}), "gold": gold, "features": gold},
        pins_code=Path(pins.__file__).read_text(),
    )


def entered(spark: Any, root: Path, argv: list[str]) -> tuple[int, dict[str, Any]]:
    """Run ``pins.main`` as its container runs it, over the throwaway catalog: the session module hands it this Spark session (which it may not stop) and the
    run folders are under ``root``. Returns the exit code and the printed line."""
    session = sys.modules["scripts.lakehouse.session"]
    shared = type("Shared", (), {"sql": staticmethod(spark.sql), "stop": staticmethod(lambda: None)})()
    printed = io.StringIO()
    with (
        mock.patch.object(session, "spark_session", lambda *_a, **_k: shared),
        mock.patch.object(session, "job_memory", lambda: "1g"),
        mock.patch.object(pins, "RUNS", root / "runs"),
        contextlib.redirect_stdout(printed),
    ):
        code = pins.main(argv)
    lines = printed.getvalue().strip().splitlines()
    return code, json.loads(lines[-1]) if lines else {}


def main_scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """The pin writer entered at ``pins.main``, as the launcher's ``pin_read`` (the manifest in the run folder) and a layer job's pin phase (``--manifest``
    names the manifest of the staged code) run it: the exact table set of the manifest and the digests it prints, a verify that passes, and a verify that
    refuses after one loader table's snapshot moved."""
    from scripts.lakehouse.session import CATALOG

    manifest = synthetic_manifest()
    data = manifest.to_bytes()
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.bronze")
    for index, table in enumerate(manifest.pin_tables):
        spark.sql(CREATE_SQL.format(catalog=CATALOG, namespace="bronze", table=table))
        spark.sql(INSERT_SQL.format(catalog=CATALOG, namespace="bronze", table=table, value=index))
    (root / "runs" / MAIN_RUN).mkdir(parents=True)
    (root / "runs" / MAIN_RUN / run_manifest.MANIFEST_NAME).write_bytes(data)
    staged = root / "code" / run_manifest.MANIFEST_NAME
    staged.parent.mkdir()
    staged.write_bytes(data)
    results: dict[str, bool] = {}
    for form, run, argv in (
        ("the run folder", MAIN_RUN, ["pin", "--run", MAIN_RUN]),
        ("--manifest", LAYER_RUN, ["pin", "--run", LAYER_RUN, "--manifest", str(staged)]),
    ):
        code, printed = entered(spark, root, argv)
        written = root / "runs" / run / "pins.json"
        exact = code == 0 and written.is_file() and sorted(json.loads(written.read_text())) == list(manifest.pin_tables)
        digests = printed.get("sha256") == hashlib.sha256(written.read_bytes()).hexdigest() if written.is_file() else False
        results[f"pins.main with the manifest in {form} pins exactly the manifest's tables"] = exact and "never_declared" not in written.read_text()
        results[f"pins.main with the manifest in {form} prints the pins digest and the manifest digest"] = (
            digests and printed.get("manifest_sha256") == run_manifest.digest(data) and printed.get("pinned") == len(manifest.pin_tables)
        )
    results["the layer job's form writes no manifest into its run folder"] = not (root / "runs" / LAYER_RUN / run_manifest.MANIFEST_NAME).exists()
    code, printed = entered(spark, root, ["verify", "--run", MAIN_RUN])
    results["pins.main verify passes while no pinned table moved"] = code == 0 and printed.get("changed") == []
    spark.sql(INSERT_SQL.format(catalog=CATALOG, namespace="bronze", table="stored_copies", value=99))
    code, printed = entered(spark, root, ["verify", "--run", MAIN_RUN])
    changed = printed.get("changed", [])
    results["pins.main verify refuses after one loader table's snapshot moved, naming only that table"] = (
        code == 1 and len(changed) == 1 and changed[0].startswith("stored_copies: ")
    )
    code, printed = entered(spark, root, ["verify", "--run", LAYER_RUN, "--manifest", str(staged)])
    results["pins.main verify of the layer job's form refuses the same move"] = code == 1 and any(
        item.startswith("stored_copies: ") for item in printed.get("changed", [])
    )
    return results


def moved_tests(spark: Any, written: dict[str, str], tables: list[str]) -> bool:
    """A move of the column labels or of the file preambles after the pin is a difference, one table each."""
    from scripts.lakehouse.session import CATALOG

    found = []
    for table in ("column_map", "file_preambles"):
        spark.sql(INSERT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table=table, value=2))
        changed = pins.differences(written, pins.current_snapshots(spark, CATALOG, NAMESPACE, tables))
        found.append(any(change.startswith(f"{table}: ") for change in changed))
    return all(found)


def schema_scenarios(spark: Any) -> dict[str, bool]:
    """A column added after the pin changes the table's schema and not its main snapshot, so the pin cannot see it and a read must name the snapshot: the
    columns of the pinned snapshot are those of the pin, and the table as it is now has one more."""
    from scripts.lakehouse.session import CATALOG

    table = f"{CATALOG}.{NAMESPACE}.late_column"
    spark.sql(CREATE_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="late_column"))
    spark.sql(INSERT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="late_column", value=1))
    pinned = pins.current_snapshots(spark, CATALOG, NAMESPACE, ["late_column"])
    before = spark.table(table).columns
    spark.sql(f"ALTER TABLE {table} ADD COLUMNS (added_after_the_pin STRING)")
    now = pins.current_snapshots(spark, CATALOG, NAMESPACE, ["late_column"])
    at_pin = spark.sql(SNAPSHOT_SQL.format(catalog=CATALOG, namespace=NAMESPACE, table="late_column", snapshot=pinned["late_column"])).columns
    return {
        "a column added after the pin leaves the pinned snapshot where it was": now == pinned,
        "the table as it is now has the added column": "added_after_the_pin" in spark.table(table).columns,
        "the pinned snapshot keeps the columns it had at the pin": at_pin == before and "added_after_the_pin" not in at_pin,
    }


def source_scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """The pin lists the tables a silver source declares, not every mapped table [891]."""
    from scripts.lakehouse.session import CATALOG

    checkout = root / "checkout"
    (checkout / manifest_source.TABLE_MAP.parent).mkdir(parents=True)
    (checkout / manifest_source.SOURCES_PATH.parent).mkdir(parents=True)
    table_map = checkout / manifest_source.TABLE_MAP
    table_map.write_text(json.dumps({"tables": [{"table": name} for name in ("first", "second", "never_loaded")]}))
    sources = "sources:\n  - name: bronze\n    tables:\n      - name: file_metadata\n      - name: first\n      - name: second\n"
    (checkout / manifest_source.SOURCES_PATH).write_text(sources)
    tables = manifest_source.mapped_tables(table_map)
    results = {
        "the pin lists the declared tables and the loader tables silver reads, not a mapped table no silver source declares": tables
        == ["column_map", "file_metadata", "file_periods", "file_preambles", "first", "second", "stored_copies"],
        "a mapped table that no source declares and bronze lacks does not stop the pin": sorted(pins.current_snapshots(spark, CATALOG, NAMESPACE, tables))
        == tables,
    }
    (checkout / manifest_source.SOURCES_PATH).write_text(sources + "      - name: never_loaded\n")
    declared = manifest_source.mapped_tables(table_map)
    results["a declared table that bronze lacks stops the pin"] = refused(
        lambda: pins.current_snapshots(spark, CATALOG, NAMESPACE, declared), "never_loaded cannot be read"
    )
    return results


def main() -> int:
    """Run the scenarios and write an outcomes-only report."""
    from scripts.lakehouse.session import spark_session

    root = Path(tempfile.mkdtemp(prefix="pins_e2e_"))
    spark = spark_session("pins-e2e", warehouse=root / "warehouse")
    try:
        results = scenarios(spark, root)
    finally:
        spark.stop()
        shutil.rmtree(root, ignore_errors=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    report = {"run_at_utc": stamp, "inputs": "synthetic only, throwaway catalog", "scenarios": results, "passed": sum(results.values()), "total": len(results)}
    REPORT_ROOT.mkdir(parents=True, exist_ok=True)
    (REPORT_ROOT / f"report_{stamp}.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    for name, passed in sorted(results.items()):
        sys.stdout.write(f"{'PASS' if passed else 'FAIL'} {name}\n")
    sys.stdout.write(f"{report['passed']} of {report['total']} scenarios passed\n")
    return 0 if all(results.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
