"""The loader's identical retry writes nothing: a rerun on unchanged records reaches no table write and no data load (inert Spark, real bronze.main).

The one exception is a copies table that holds no object counts: the retry writes it again, as a new load generation, with metadata that names it."""

from __future__ import annotations

import copy
import importlib
import io
import json
import re
import sys
import types
from collections.abc import Callable
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from scripts.lakehouse import bronze, bronze_metadata, bronze_pin, dictionary, glue_mirror, period_receipts, person_fields, session
from scripts.lakehouse.run_glue_mirror_e2e import FakeGlue
from tests import test_bronze_completion_records as f
from tests import test_pin_tables as sql
from tests.support import check
from tests.test_bronze_glue_mirror_hook import Source


class Expression:
    def __init__(self, values: Any = ()) -> None:
        self.values = values

    def isin(self, values: Any) -> Expression:
        return Expression(values)


def harness(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> types.SimpleNamespace:
    """The real ``bronze.main`` over the reversion records with an inert Spark: ``run`` starts a load (``bootstrap`` with ``repair`` repairs that table),
    ``state`` holds the published metadata rows and the stored period rows (``periods``, None while the table does not exist)
    with their newest snapshot (``period_snapshot``), ``glue`` the stand-in Glue catalog of the mirror, ``writes`` and ``loads``
    what each run wrote and loaded, ``stamped`` the load generation each run gives the copies it writes or counts."""
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    f.list_raw(tmp_path, f.COLLECTION)
    lake = f.Lake()
    first, _, previous = f.first_then_second(lake, tmp_path)
    f.write_completion(lake, first, f.UNIT_A, f.NEW, run=f.REVERTED)
    config = f.config(tmp_path)
    inventory = bronze_pin.build_inventory(lake, f.BUCKET, config, f.BOTH)
    inventory_file = tmp_path / "inventory.json"
    inventory_file.write_bytes(bronze_pin.inventory_bytes(inventory))
    state: dict[str, Any] = {"rows": copy.deepcopy(previous), "periods": None, "period_snapshot": None, "printed": ""}
    writes: list[str] = []
    loads: list[int] = []
    metadata_target = f"bronze.{bronze_metadata.TABLE}"

    class Writer:
        def __init__(self, rows: list, target: str) -> None:
            self.rows, self.target = rows, target

        def option(self, *args: Any) -> Writer:
            return self

        def overwrite(self, predicate: Any) -> None:
            writes.append(self.target)
            if self.target == metadata_target:
                state["rows"] = [dict(zip(bronze_metadata.FIELDS, row, strict=True)) for row in self.rows]
            elif self.target == "bronze.file_periods":
                state["periods"] = [row for row in state["periods"] if row[0] not in predicate.values] + self.rows
                state["period_snapshot"] = (state["period_snapshot"] or 7) + 1
            elif self.rows:
                state["copies"] = self.rows[0][bronze.copies_columns().index("generation")]

    class Frame:
        def __init__(self, rows: list) -> None:
            self.rows = rows

        def writeTo(self, target: str) -> Writer:
            return Writer(self.rows, target)

    class Spark:
        def __init__(self) -> None:
            self.catalog = types.SimpleNamespace(
                tableExists=lambda name: name.startswith("bronze_dictionary.") or (name == "bronze.file_periods" and state["periods"] is not None)
            )

        def sql(self, statement: str) -> None:
            if statement.startswith("CREATE TABLE IF NOT EXISTS bronze.file_periods ") and state["periods"] is None:
                state["periods"], state["period_snapshot"] = [], None

        def createDataFrame(self, rows: list, schema: Any) -> Frame:
            return Frame(rows)

        def table(self, name: str) -> types.SimpleNamespace:
            if name.endswith(".snapshots"):
                snapshot = state["period_snapshot"] if name == "bronze.file_periods.snapshots" else 5
                newest = types.SimpleNamespace(collect=lambda: [] if snapshot is None else [{"snapshot_id": snapshot}])
                return types.SimpleNamespace(orderBy=lambda order: types.SimpleNamespace(limit=lambda count: newest))
            return types.SimpleNamespace(columns=list(bronze.COUNT_COLUMNS), collect=lambda: list(state["periods"]))

        def stop(self) -> None:
            return None

    def load_objects(spark: Any, inputs: list[dict], *args: Any) -> dict:
        loads.append(len(inputs))
        return {}

    functions = types.ModuleType("pyspark.sql.functions")
    functions.__dict__.update(col=lambda name: Expression(), lit=lambda value: Expression(), desc=lambda name: Expression())
    monkeypatch.setitem(sys.modules, "pyspark", types.ModuleType("pyspark"))
    monkeypatch.setitem(sys.modules, "pyspark.sql", types.ModuleType("pyspark.sql"))
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions)
    monkeypatch.setattr(bronze, "S3Storage", lambda **kwargs: lake)
    monkeypatch.setattr(bronze, "load_table_map", lambda: config)
    monkeypatch.setattr(person_fields, "check_tables", lambda _tables: None)
    monkeypatch.setattr(bronze, "load_retired", bronze.RetiredObjects)
    monkeypatch.setattr(bronze, "REPORT_ROOT", tmp_path / "reports")
    monkeypatch.setattr(session, "job_memory", lambda: "1g")
    monkeypatch.setattr(session, "spark_session", lambda *args, **kwargs: Spark())
    monkeypatch.setattr(bronze_metadata, "read", lambda *args: copy.deepcopy(state["rows"]))
    monkeypatch.setattr(bronze_metadata, "snapshot", lambda *args: 99)
    monkeypatch.setattr(bronze_metadata, "write_bootstrap", lambda *args: f.digest(b"index"))
    monkeypatch.setattr(bronze, "load_objects", load_objects)
    monkeypatch.setattr(bronze, "prune", lambda *args: {})
    counted = {"recorded": True}
    monkeypatch.setattr(bronze, "object_counts", lambda *args: {name: {} for name in f.BOTH}, raising=False)
    monkeypatch.setattr(bronze, "counts_recorded", lambda *args: counted["recorded"], raising=False)
    monkeypatch.setattr(bronze, "copies_settled", lambda spark, namespace, names, loads: {loads.get(name) for name in names} == {state.get("copies")})
    monkeypatch.setattr(bronze, "changed_counts", lambda *args: {}, raising=False)
    backfilled: list[list[str]] = []
    stamped: list[str | None] = []

    def record_backfill(spark: Any, namespace: str, tables: list[str], counts: dict, generation: str, seconds: bronze.StageSeconds) -> int:
        backfilled.append(sorted(tables))
        stamped.append(generation)
        return 0

    monkeypatch.setattr(bronze, "backfill_counts", record_backfill)
    passing = {"verify": True}
    monkeypatch.setattr(bronze, "verify", lambda *args: {name: {"passed": passing["verify"]} for name in f.BOTH})
    monkeypatch.setattr(bronze, "table_snapshots", lambda spark, namespace, names: {name: 7 for name in names})
    monkeypatch.setattr(dictionary, "build", lambda *args, **kwargs: {})
    glue = FakeGlue()
    monkeypatch.setattr(glue_mirror, "glue_client", lambda: glue)
    monkeypatch.setattr(glue_mirror, "SparkSource", lambda *args: Source())

    pinned: dict[str, Any] = {"on": True, "bucket": f.BUCKET}  # the inventory is pinned unless a fixture runs its own storage
    marks = {"listed": 0, "read": 0}  # the requests the lake had received when the load started: the pin's own are before it

    def invoke(arguments: list[str], inventoried: list[str]) -> tuple[int, str]:
        """Run ``bronze.main`` with ``arguments`` against an inventory of the tables ``inventoried``, as a staged run pins them."""
        stdout, stderr = io.StringIO(), io.StringIO()
        pin: list[str] = []
        if pinned["on"]:
            inventory_file.write_bytes(bronze_pin.inventory_bytes(bronze_pin.build_inventory(lake, f.BUCKET, config, inventoried)))
            pin = ["--inventory", str(inventory_file)]
        marks.update(listed=len(lake.listed), read=len(lake.read))
        with redirect_stdout(stdout), redirect_stderr(stderr):
            status = bronze.main([*arguments, "--bucket", pinned["bucket"], "--task-role", *pin])
        state["printed"] = stdout.getvalue()
        return status, stderr.getvalue()

    def run(*repair: str, tables: list[str] = f.BOTH, bootstrap: bool = False, unsourced: tuple[str, ...] = ()) -> tuple[int, str]:
        whole = bool(repair) or bootstrap
        mode = ["--bootstrap-all", *(["--repair-tables", *repair] if repair else [])] if whole else ["--tables", ",".join(tables)]
        mapped = [table["table"] for table in config["tables"] if table["table"] not in unsourced]
        return invoke([*mode, *(["--unsourced-tables", ",".join(unsourced)] if unsourced else [])], mapped if whole else tables)

    return types.SimpleNamespace(
        run=run,
        invoke=invoke,
        lake=lake,
        marks=marks,
        inventory_file=inventory_file,
        pinned=pinned,
        state=state,
        glue=glue,
        writes=writes,
        loads=loads,
        counted=counted,
        passing=passing,
        backfilled=backfilled,
        stamped=stamped,
        config=config,
    )


def test_an_identical_retry_of_a_reversion_run_makes_no_write_and_no_data_load(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = harness(tmp_path, monkeypatch)
    status, error = case.run()
    check(status == 0, error)
    check(
        metadata_target_of() in case.writes and "bronze.stored_copies" in case.writes and case.loads == [2],
        f"the reversion run writes and loads: {case.writes}",
    )
    published = copy.deepcopy(case.state["rows"])
    load = published[0]["load_generation"]
    check({row["load_generation"] for row in published} == {case.stamped[0]}, "the metadata names the load generation the run stamped on the copies")
    case.writes.clear()
    case.loads.clear()
    status, error = case.run()
    check(status == 0, error)
    check(case.writes == [] and case.loads == [], f"an identical retry writes and loads nothing: {case.writes} {case.loads}")
    check(case.state["rows"] == published, "the metadata is the one the first run published")
    case.counted["recorded"] = False
    status, error = case.run()
    check(status == 0, error)
    check(
        case.writes == ["bronze.stored_copies", metadata_target_of()] and case.loads == [], f"counting the copies again is a new load generation: {case.writes}"
    )
    rows = case.state["rows"]
    check(rows[0]["generation"] == published[0]["generation"], "the content digest of the metadata is unchanged")
    check({row["load_generation"] for row in rows} == {case.stamped[2]} and case.stamped[2] != load, "the metadata names the new load generation")
    check(case.backfilled == [sorted(f.BOTH)] * 3, f"every run, an unchanged retry too, counts the loaded copies of the whole map: {case.backfilled}")
    check(len(set(case.stamped)) == 3, f"every attempt has a load generation of its own: {case.stamped}")


# --- a table of a listed collection without a file: a requested one stops the load, one the stage left out does not ---


@pytest.mark.parametrize("pinned", [True, False], ids=["with an inventory", "without an inventory"])
def test_a_newer_record_that_leaves_a_requested_table_without_a_file_stops_the_load_and_the_hand_tools(
    pinned: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = harness(tmp_path, monkeypatch)
    case.pinned["on"] = pinned
    status, error = case.run()
    check(status == 0, error)
    published = copy.deepcopy(case.state["rows"])
    case.writes.clear()
    case.loads.clear()
    f.write_completion(case.lake, f.capture(case.lake, root="raw/", snapshot="CA__third", files=[("data", "data.csv", f.ROWS_OLD)]), f.UNIT_A, f.LATER)
    status, error = case.run()
    refusal = "hospital_notes: no completion or stale record names an object this table loads"
    check(status == 1 and refusal in error, f"the load retires every observation of the table: {status} {error}")
    check(case.writes == [] and case.loads == [] and case.state["rows"] == published, f"nothing is written: {case.writes}")
    monkeypatch.setattr(period_receipts, "source", lambda: (case.lake, f.BUCKET, case.config, bronze.RetiredObjects()))
    check(f.refused(lambda: period_receipts.loaded(f.BOTH), refusal), "a hand tool that reads the loaded files stops too")


@pytest.mark.parametrize("pinned", [True, False], ids=["with an inventory", "without an inventory"])
def test_a_table_without_a_file_that_the_stage_left_out_does_not_stop_the_load(pinned: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = harness(tmp_path, monkeypatch)
    case.pinned["on"] = pinned
    case.config["tables"].append({**case.config["tables"][0], "table": "hospital_unused", "member_pattern": r"absent\.csv$"})
    status, error = case.run(unsourced=("hospital_unused",))
    check(status == 0 and case.loads == [2], f"the load passes: {status} {error}")
    status, error = case.run(tables=[*f.BOTH, "hospital_unused"])
    check(status == 1 and "hospital_unused: no completion or stale record" in error, f"a request that names it stops: {status} {error}")


# --- a repair that fails after its data and copies is refused by silver, the content digest unchanged ---


def test_a_repair_that_fails_after_its_data_and_copies_is_refused_by_silver(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = harness(tmp_path, monkeypatch)
    status, error = case.run()
    check(status == 0, error)
    published = copy.deepcopy(case.state["rows"])
    case.writes.clear()
    case.passing["verify"] = False
    status, error = case.run(f.BOTH[0])
    check(status == 1 and "bronze.stored_copies" in case.writes, f"the repair reaches its copies and fails its verification: {status} {case.writes}")
    check(metadata_target_of() not in case.writes and case.state["rows"] == published, "the failed repair publishes no metadata")
    copies, metadata = case.stamped[-1], published[0]["load_generation"]
    check(copies != metadata, f"the repair's copies name its own load generation: {copies} {metadata}")
    lake = sql.bronze_lake(copies, metadata, "9")
    with pytest.raises(sql.Refused, match="another bronze load generation"):
        sql.render_file_copies(sql.GENERATION_PINS, answer=sql.lake_answer(lake))
    duckdb: Any = importlib.import_module("duckdb")
    with pytest.raises(duckdb.Error, match="another bronze load generation"):
        sql.metadata_guard(lake)


def metadata_target_of() -> str:
    return f"bronze.{bronze_metadata.TABLE}"


# --- a load stamps and publishes the load generation of the tables it wrote and verified, and no other table's ---


LOADER_STEPS = {
    name: getattr(bronze, name) for name in ("counts_recorded", "copies_settled", "changed_counts", "backfill_counts")
}  # the real steps the harness stubs


class Column:
    """A column expression of the copies stand-in, evaluated on one row (a dict)."""

    def __init__(self, test: Any) -> None:
        self.test = test

    def isin(self, values: Any) -> Column:
        return Column(lambda row: self.test(row) in set(values))

    def isNotNull(self) -> Column:
        return Column(lambda row: self.test(row) is not None)

    def __invert__(self) -> Column:
        return Column(lambda row: not self.test(row))

    def __and__(self, other: Column) -> Column:
        return Column(lambda row: self.test(row) and other.test(row))


class Rows:
    """A frame of the copies stand-in: rows as dicts, read as Spark reads them."""

    def __init__(self, rows: list[dict[str, Any]], columns: list[str]) -> None:
        self.rows, self.columns = rows, columns

    def where(self, column: Column) -> Rows:
        return Rows([row for row in self.rows if column.test(row)], self.columns)

    def select(self, *names: str) -> Rows:
        return Rows([{name: row[name] for name in names} for row in self.rows], list(names))

    def distinct(self) -> Rows:
        return Rows([dict(items) for items in dict.fromkeys(tuple(row.items()) for row in self.rows)], self.columns)

    def limit(self, count: int) -> Rows:
        return Rows(self.rows[:count], self.columns)

    def count(self) -> int:
        return len(self.rows)

    def collect(self) -> list[dict[str, Any]]:
        return self.rows


@pytest.mark.parametrize("interruption", ["a repair that fails its verification", "a rewrite stopped before its copies"])
def test_a_failed_repair_of_one_table_then_a_passing_load_of_another_refuses_the_first_and_accepts_the_second(
    interruption: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = harness(tmp_path, monkeypatch)
    first, second = f.BOTH
    snapshots = {first: "9", second: "5"}
    copies: list[dict[str, Any]] = []
    columns = bronze.copies_columns()

    class Written:
        def __init__(self, rows: list, target: str) -> None:
            self.rows, self.target = rows, target

        def option(self, *args: Any) -> Written:
            return self

        def overwrite(self, predicate: Column) -> None:
            case.writes.append(self.target)
            if self.target == metadata_target_of():
                case.state["rows"] = [dict(zip(bronze_metadata.FIELDS, row, strict=True)) for row in self.rows]
                return
            copies[:] = [row for row in copies if not predicate.test(row)] + [dict(zip(columns, row, strict=True)) for row in self.rows]

    class Spark:
        catalog = types.SimpleNamespace(tableExists=lambda target: True)

        def sql(self, statement: str) -> None:
            return None

        def createDataFrame(self, rows: list, schema: Any) -> Any:
            return types.SimpleNamespace(writeTo=lambda target: Written(rows, target))

        def table(self, name: str) -> Rows:
            return Rows([{"snapshot_id": 1}] if name.endswith(".snapshots") and copies else [] if name.endswith(".snapshots") else copies, columns)

        def stop(self) -> None:
            return None

    def object_counts(spark: Any, namespace: str, names: Any) -> dict[str, bronze.TableCounts]:
        keys = {row["_object_key"] for row in copies} | {key for key in loaded_keys}
        return {name: bronze.TableCounts(snapshots[name], dict.fromkeys(keys, (1, 1))) for name in sorted(set(names)) if name in snapshots}

    loaded_keys: set[str] = set()

    def load_objects(spark: Any, inputs: list[dict], *args: Any) -> dict:
        loaded_keys.update(item["object_key"] for item in inputs)
        for table in {item["table"] for item in inputs}:
            snapshots[table] = str(int(snapshots[table]) + 1)
        return {table: {"rows": 1} for table in {item["table"] for item in inputs}}

    failing: set[str] = set()
    monkeypatch.setattr(session, "spark_session", lambda *args, **kwargs: Spark())
    monkeypatch.setitem(sys.modules["pyspark.sql.functions"].__dict__, "col", lambda name: Column(lambda row: row[name]))
    monkeypatch.setitem(sys.modules["pyspark.sql.functions"].__dict__, "expr", lambda text: Column(lambda row: row["loaded"] and row["row_count"] is None))
    monkeypatch.setattr(bronze, "object_counts", object_counts)
    monkeypatch.setattr(bronze, "load_objects", load_objects)
    monkeypatch.setattr(bronze, "main_snapshot", lambda spark, namespace, name: snapshots.get(name))
    for name, function in LOADER_STEPS.items():
        monkeypatch.setattr(bronze, name, function)
    monkeypatch.setattr(bronze, "verify", lambda spark, config, inputs, *args: {item["table"]: {"passed": item["table"] not in failing} for item in inputs})

    def generations(rows: list[dict[str, Any]], field: str) -> dict[str, set[Any]]:
        found: dict[str, set[Any]] = {}
        for row in rows:
            found.setdefault(row["table_name"], set()).add(row[field])
        return found

    status, error = case.run()
    check(status == 0, error)
    published = generations(case.state["rows"], "load_generation")
    check(published == generations(copies, "generation") and all(len(value) == 1 for value in published.values()), f"one load: {published}")
    if interruption == "a rewrite stopped before its copies":
        snapshots[first] = str(int(snapshots[first]) + 1)
    else:
        failing.add(first)
        status, error = case.run(first)
        check(status == 1 and case.state["rows"] and generations(case.state["rows"], "load_generation") == published, "the failed repair publishes nothing")
        check(generations(copies, "generation")[first] != published[first], "the failed repair's copies name its own load generation")
        failing.clear()
    status, error = case.run(tables=[second])
    check(status == 0, error)
    metadata, stamped = generations(case.state["rows"], "load_generation"), generations(copies, "generation")
    check(stamped[first] != published[first], f"after the load of {second} the copies of {first} still name a load that {first}'s metadata does not: {stamped}")
    check(metadata[first] == published[first], f"the metadata of {first} keeps the load generation of its last verified load: {metadata}")
    check(metadata[second] == stamped[second], f"the copies and the metadata of {second} name one load: {metadata} {stamped}")
    if interruption == "a repair that fails its verification":
        check(metadata[second] != published[second], f"{second}, whose copies the failed repair wrote, is published with this load: {metadata}")
    lake = guard_lake(copies, case.state["rows"])
    with pytest.raises(sql.Refused, match="another bronze load generation") as refused:
        silver_guards(lake, copies, f.BOTH)
    held = sum(row["table_name"] == first for row in copies)
    check(f"{held} copies" in str(refused.value), f"only the copies of {first} are refused: {refused.value}")
    duckdb: Any = importlib.import_module("duckdb")
    with pytest.raises(duckdb.Error, match="another bronze load generation"):
        sql.metadata_guard(lake, dict.fromkeys(f.BOTH, "fam"))
    kept = [row for row in copies if row["table_name"] == second]
    check(silver_guards(guard_lake(kept, case.state["rows"]), kept, [second]) == [(True,)], f"the copies of {second} pass both guards")


def silver_guards(lake: Any, copies: list[dict[str, Any]], tables: list[str]) -> list[tuple[Any, ...]]:
    """Both silver guards on ``lake`` for a build that reads ``tables`` (its copy_tables), each pinned at the snapshot its loaded copies were counted at:
    the copies model's count guard raises ``sql.Refused``; the metadata guard's rows are returned (it raises ``duckdb.Error`` when it refuses)."""
    pins = {**sql.GENERATION_PINS, **{table: "0" for table in tables}}
    pins.update({row["table_name"]: row["counted_snapshot"] for row in copies if row["table_name"] in tables and row["loaded"] and row["counted_snapshot"]})
    read = dict.fromkeys(tables, "fam")
    sql.render_file_copies(pins, variables={"copy_tables": read}, answer=sql.lake_answer(lake))
    return sql.metadata_guard(lake, read)


def guard_lake(copies: list[dict[str, Any]], metadata: list[dict[str, Any]]) -> Any:
    """A DuckDB catalog ``lakehouse`` holding the copies and the metadata a run left, with the columns both silver guards read."""
    lake = sql.bronze_lake(None, None, "9")
    lake.execute("delete from lakehouse.bronze.stored_copies")
    lake.execute("delete from lakehouse.bronze.file_metadata")
    for row in copies:
        lake.execute(
            "insert into lakehouse.bronze.stored_copies values (?, ?, ?, ?, ?, ?, ?)",
            [row["table_name"], row["_object_key"], row["loaded"], row["row_count"], row["checksum_count"], row["counted_snapshot"], row["generation"]],
        )
    for row in metadata:
        lake.execute(
            "insert into lakehouse.bronze.file_metadata values (?, ?, ?, ?, ?, ?, ?, ?)",
            [
                row["generation"],
                row["load_generation"],
                row["kind"],
                row["retired"],
                row["failed_attempt"],
                row["generation_row_count"],
                row["generation_object_count"],
                row["table_name"],
            ],
        )
    return lake


# --- bronze publishes metadata only for the tables of the current table map, and never a row without a load generation ---


def departure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: types.SimpleNamespace) -> tuple[str, str]:
    """The second table of the reversion records leaves the scope: off the table map, on the leaving list. Returns (retained, departed)."""
    kept, gone = f.BOTH
    case.config["tables"] = [table for table in case.config["tables"] if table["table"] == kept]
    leaving = tmp_path / "leaving.json"
    leaving.write_text(json.dumps({"tables": [{"table": gone, "reason": "synthetic departure", "decision": "fixture"}]}))
    monkeypatch.setattr(bronze, "LEAVING", leaving)
    monkeypatch.setattr(bronze, "verify", lambda spark, config, inputs, *args: {item["table"]: {"passed": True} for item in inputs})
    return kept, gone


def departed_copies(case: types.SimpleNamespace, kept: str, gone: str) -> list[dict[str, Any]]:
    """The stored copies after a load of ``kept``: its copy of this load, and the departed table's copy a load before load generations wrote (history)."""
    return [
        {
            "table_name": kept,
            "_object_key": "retained",
            "loaded": True,
            "row_count": 1,
            "checksum_count": 1,
            "counted_snapshot": "9",
            "generation": case.state["copies"],
        },
        {
            "table_name": gone,
            "_object_key": "departed",
            "loaded": True,
            "row_count": None,
            "checksum_count": None,
            "counted_snapshot": None,
            "generation": None,
        },
    ]


def test_a_legacy_catalog_with_a_departed_table_upgrades_in_one_load_and_silver_reads_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = harness(tmp_path, monkeypatch)
    kept, gone = departure(tmp_path, monkeypatch, case)
    check(all(row["load_generation"] is None for row in case.state["rows"]), "the catalog begins with metadata published before load generations")
    for attempt in (1, 2):
        status, error = case.run(tables=[kept])
        check(status == 0, f"load {attempt} of the retained table: {error}")
        rows = case.state["rows"]
        check(
            {row["table_name"] for row in rows} == {kept},
            f"load {attempt}: the departed table's rows left the metadata: {sorted({row['table_name'] for row in rows})}",
        )
        check({row["load_generation"] for row in rows} == {case.state["copies"]}, f"load {attempt}: every row names the load that wrote its copies")
        copies = departed_copies(case, kept, gone)
        check(silver_guards(guard_lake(copies, rows), copies, [kept]) == [(True,)], f"load {attempt}: both silver guards pass")


def test_a_stamped_catalog_whose_table_departs_publishes_the_current_table_and_drops_the_departed_one(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = harness(tmp_path, monkeypatch)
    status, error = case.run()
    check(status == 0, error)
    before = {row["table_name"] for row in case.state["rows"]}
    check(before == set(f.BOTH) and None not in {row["load_generation"] for row in case.state["rows"]}, "the full load stamps both tables")
    kept, gone = departure(tmp_path, monkeypatch, case)
    status, error = case.run(tables=[kept])
    check(status == 0, error)
    rows = case.state["rows"]
    check({row["table_name"] for row in rows} == {kept}, f"only the current table is published: {sorted({row['table_name'] for row in rows})}")
    check(None not in {row["load_generation"] for row in rows}, "no row publishes without a load generation")
    copies = departed_copies(case, kept, gone)
    check(silver_guards(guard_lake(copies, rows), copies, [kept]) == [(True,)], "both silver guards pass with the departed copies kept as history")


def physical(case: types.SimpleNamespace, monkeypatch: pytest.MonkeyPatch, held: dict[str, set[str]] | None = None) -> dict[str, bool]:
    """Data stand-ins that keep the objects each table holds, from the published metadata on (``held``, which the caller may change): a load adds its
    inputs, a prune keeps only a table's inputs, and verification passes a table only when it holds exactly the objects of its inputs, as the real
    verification compares them. Returns the last verification, by table."""
    held = {table: set() for table in f.BOTH} if held is None else held
    for row in case.state["rows"]:
        if row["kind"] == "object":
            held[row["table_name"]].add(row["_object_key"])
    verified: dict[str, bool] = {}
    record = bronze.load_objects

    def load_objects(spark: Any, inputs: list[dict[str, Any]], *args: Any) -> Any:
        for item in inputs:
            held[item["table"]].add(item["object_key"])
        return record(spark, inputs, *args)

    def prune(spark: Any, config: Any, names: list[str], inputs: list[dict[str, Any]], *args: Any) -> dict[str, int]:
        for name in names:
            if wanted := {item["object_key"] for item in inputs if item["table"] == name}:
                held[name] &= wanted
        return {}

    def verify(spark: Any, config: Any, inputs: list[dict[str, Any]], *args: Any) -> dict[str, dict[str, Any]]:
        wanted = {table: {item["object_key"] for item in inputs if item["table"] == table} for table in f.BOTH}
        verified.clear()
        verified.update({table: held[table] == keys for table, keys in wanted.items() if keys})
        return {table: {"passed": passed} for table, passed in verified.items()}

    monkeypatch.setattr(bronze, "load_objects", load_objects)
    monkeypatch.setattr(bronze, "prune", prune)
    monkeypatch.setattr(bronze, "verify", verify)
    return verified


# --- the full table-map load upgrades a refused partial load of a legacy catalog in one run ---


def test_a_partial_load_of_a_legacy_catalog_is_refused_before_any_write_and_the_full_map_load_upgrades_it_after_a_new_capture(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = harness(tmp_path, monkeypatch)
    verified = physical(case, monkeypatch)
    first, second = f.BOTH
    legacy = copy.deepcopy(case.state["rows"])
    check(all(row["load_generation"] is None for row in legacy), "the catalog begins with metadata published before load generations")
    status, error = case.run(tables=[first])
    check(status == 1, f"a load of {first} alone would publish {second} without a load generation: {status}")
    check(case.writes == [] and case.loads == [] and case.backfilled == [] and case.state["rows"] == legacy, f"nothing is written: {case.writes} {case.loads}")
    check(f"{second}: " in error and COMMAND_FLAGS.search(error) is None, f"the refusal names the table and prints no command: {error}")
    tables = [table["table"] for table in case.config["tables"]]
    status, error = case.run(tables=tables)
    check(status == 0, f"the full table-map load upgrades the catalog in one run: {error}")
    check(case.loads != [] and set(verified) == set(f.BOTH) and all(verified.values()), f"it loads and prunes every table, which all pass: {verified}")
    rows = case.state["rows"]
    check({row["load_generation"] for row in rows} == {case.state["copies"]} and None not in {case.state["copies"]}, "every row names the one load")
    copies = [
        {
            "table_name": table,
            "_object_key": table,
            "loaded": True,
            "row_count": 1,
            "checksum_count": 1,
            "counted_snapshot": "9",
            "generation": case.state["copies"],
        }
        for table in f.BOTH
    ]
    check(silver_guards(guard_lake(copies, rows), copies, list(f.BOTH)) == [(True,)], "both silver guards pass after the upgrade")
    status, error = case.run(tables=[first])
    check(status == 0, f"after the upgrade a load of {first} alone passes: {error}")


# --- the refusal of a table without a load generation comes before the first write, the unchanged path too ---


def test_an_unchanged_load_of_a_table_that_names_no_load_generation_and_holds_no_copies_is_refused_before_any_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = harness(tmp_path, monkeypatch)
    status, error = case.run()
    check(status == 0, error)
    selected = f.BOTH[0]
    for row in case.state["rows"]:
        if row["table_name"] == selected:
            row["load_generation"] = None
    before = copy.deepcopy(case.state["rows"])
    case.writes.clear()
    case.loads.clear()
    case.backfilled.clear()
    # The real settlement over a copies table that holds no copy of the selected table: it finds nothing unsettled.
    empty = types.SimpleNamespace(catalog=types.SimpleNamespace(tableExists=lambda target: True), table=lambda target: Rows([], ["table_name", "generation"]))
    monkeypatch.setattr(bronze, "copies_settled", lambda spark, *args: LOADER_STEPS["copies_settled"](empty, *args))
    status, error = case.run(tables=[selected])
    check(
        case.writes == [] and case.loads == [] and case.backfilled == [] and case.state["rows"] == before,
        f"nothing is written or counted before the refusal: {case.writes} {case.loads} {case.backfilled}",
    )
    check(status == 1 and f"the metadata of {selected} names no load generation" in error, f"the load is refused, naming {selected}: {status} {error}")
    check(f"{selected}: " in error and COMMAND_FLAGS.search(error) is None, f"the refusal names the table and why, and prints no command: {error}")


def test_metadata_with_a_row_without_a_load_generation_is_never_published(monkeypatch: pytest.MonkeyPatch) -> None:
    rows: list[dict[str, Any]] = [{"table_name": "t_a", "load_generation": "a" * 32}, {"table_name": "t_b", "load_generation": None}]
    monkeypatch.setattr(bronze_metadata, "validate", lambda rows: None)
    with pytest.raises(bronze_metadata.MetadataError, match="t_b") as refused:
        bronze_metadata.publish(None, "bronze", rows)
    check(
        "bronze --tables" not in str(refused.value) and "--bootstrap-all" not in str(refused.value), f"it names no command it has not checked: {refused.value}"
    )


# --- a refusal prints no command, names each table and why, and reads only its selection ---

COMMAND_FLAGS = re.compile(r"--(?:tables|bootstrap-all|repair-tables|unsourced-tables|group)\b|\bbronze --")
NO_STORED_COPY = "it has no stored copy"  # the reason of a selected table whose copies the catalog does not hold, which a load then writes none of
RUNBOOK = "Recovery from a refused load"  # the section of the Bronze module documentation that the refusal points to


@dataclass(frozen=True)
class Scenario:
    """A load of a catalog that names no load generation, which is refused: its arguments (``request``), the tables the refusal names with the words of
    each one's reason (``reasons``), the load the Bronze runbook documents for it (``procedure``) and the requests the refused load made outside its
    selection (``outside``), and what to put in the storage before the refused load (``plant``)."""

    request: dict[str, Any]
    reasons: dict[str, str]
    procedure: list[str]
    outside: Callable[[], list[str]]
    plant: Callable[[], None] = lambda: None


def option(arguments: list[str], name: str) -> list[str]:
    return arguments[arguments.index(name) + 1].split(",") if name in arguments else []


def tables_of_command(case: types.SimpleNamespace, arguments: list[str]) -> list[str]:
    """The tables a command selects: its ``--tables``, or every table of the map but those it leaves out, for a bootstrap."""
    left_out = option(arguments, "--unsourced-tables")
    return option(arguments, "--tables") or [table["table"] for table in case.config["tables"] if table["table"] not in left_out]


def pinned_outside(case: types.SimpleNamespace) -> Callable[[], list[str]]:
    """The requests the lake received since the load started that its pinned inventory does not name: every listing, and every read of a key outside it."""

    def outside() -> list[str]:
        inventory = bronze_pin.read_inventory(case.inventory_file.read_bytes())
        named = {row[0] for row in inventory["manifests"]} | {row[1] for row in inventory["objects"]} | {row[0] for row in inventory["documents"]}
        return [*case.lake.listed[case.marks["listed"] :], *(key for key in case.lake.read[case.marks["read"] :] if key not in named)]

    return outside


def changed_capture(case: types.SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> Scenario:
    """The catalog begins with metadata published before load generations, and the sources hold a capture newer than the published generation."""
    physical(case, monkeypatch)
    first, second = f.BOTH
    return Scenario({"tables": [first]}, {second: "not selected by this load"}, ["--tables", ",".join(f.BOTH)], pinned_outside(case))


def unchanged_inputs_with_missing_copies(case: types.SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> Scenario:
    """The sources equal the published generation, the first table's metadata names no load generation and the copies table holds none of its copies: the
    real settlement and count checks over the copies of the other table find nothing unsettled."""
    status, error = case.run()
    check(status == 0, error)
    first, second = f.BOTH
    for row in case.state["rows"]:
        if row["table_name"] == first:
            row["load_generation"] = None
    case.writes.clear()
    case.loads.clear()
    case.backfilled.clear()
    columns = [*bronze.COUNT_COLUMNS, "table_name", "generation", "loaded"]
    other = {"table_name": second, "generation": case.state["copies"], "loaded": True, "row_count": 1, "counted_snapshot": "7"}
    copies = Rows([other], columns)
    settled = False

    def read_copies(target: str) -> Rows:
        check(not settled, "the refusal reread the copies table after deciding which tables to stamp")
        return copies

    def settle(_: Any, *args: Any) -> bool:
        nonlocal settled
        settled = LOADER_STEPS["copies_settled"](spark, *args)
        return settled

    spark = types.SimpleNamespace(catalog=types.SimpleNamespace(tableExists=lambda target: True), table=read_copies)
    functions = sys.modules["pyspark.sql.functions"]
    monkeypatch.setattr(functions, "col", lambda name: Column(lambda row: row[name]))
    monkeypatch.setattr(functions, "expr", lambda text: Column(lambda row: row["loaded"] and row["row_count"] is None), raising=False)
    monkeypatch.setattr(bronze, "main_snapshot", lambda *args: "7")
    monkeypatch.setattr(bronze, "counts_recorded", lambda _, *args: LOADER_STEPS["counts_recorded"](spark, *args))
    monkeypatch.setattr(bronze, "copies_settled", settle)
    return Scenario({"tables": [first]}, {first: NO_STORED_COPY}, ["--bootstrap-all"], pinned_outside(case))


def object_missing(case: types.SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> Scenario:
    """The sources equal the published generation, the metadata names no load generation and the Bronze table of the second table lacks an object of it."""
    first, second = f.BOTH
    held: dict[str, set[str]] = {table: set() for table in f.BOTH}
    physical(case, monkeypatch, held)
    status, error = case.run()
    check(status == 0, error)
    for row in case.state["rows"]:
        row["load_generation"] = None
    held[second].clear()
    case.writes.clear()
    case.loads.clear()
    case.backfilled.clear()
    return Scenario({"tables": [first]}, {second: "not selected by this load"}, ["--bootstrap-all", "--repair-tables", second], pinned_outside(case))


def unsourced_table(case: types.SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> Scenario:
    """The request leaves out a declared table that has no source object, as the stage does: the catalog was published by a load before load generations,
    for the two tables that have one. The storage logs every request; ``plant`` puts two manifests that cannot be read in the collection of the unselected
    table: one is not JSON and one is JSON without a manifest's fields."""
    from scripts.lakehouse import run_bronze_e2e as e2e

    class Logged(e2e.FakeStorage):
        def __init__(self) -> None:
            super().__init__()
            self.requests: list[str] = []

        def list_keys(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
            self.requests.append(prefix)
            return super().list_keys(bucket, prefix)

        def get(self, bucket: str, key: str, version_id: str) -> bytes:
            self.requests.append(key)
            return super().get(bucket, key, version_id)

        def download(self, bucket: str, key: str, version_id: str, path: Path) -> None:
            self.requests.append(key)
            super().download(bucket, key, version_id, path)

    monkeypatch.setenv("HAI_READ_RAW_ROOT", "false")
    first, second = f.BOTH
    names = [first, second, "no_source"]
    tables = [
        {"table": name, "collection": "synthetic/" + name, "format": "csv", "encodings": ["utf-8"], "roles": ["data"], "dataset_ids": [name]} for name in names
    ]
    storage = Logged()
    for name in f.BOTH:
        e2e.store(storage, "synthetic/" + name, name, f"capture_{name}", [(None, "data.csv", e2e.csv_bytes(["value"], [[name]]))])
    config = {"namespace": "bronze", "tables": tables}
    selected, ignored = bronze.discover(storage, e2e.BUCKET, config, list(f.BOTH))
    case.state["rows"] = bronze_metadata.build(list(f.BOTH), selected, ignored, [], names, ["no_source"])
    check(all(row["load_generation"] is None for row in case.state["rows"]), "the catalog begins with metadata published before load generations")
    storage.requests.clear()
    case.config["tables"][:] = tables
    case.pinned.update(on=False, bucket=e2e.BUCKET)
    monkeypatch.setattr(bronze, "S3Storage", lambda **kwargs: storage)

    def outside() -> list[str]:
        return [request for request in storage.requests if not request.startswith((f"synthetic/{first}/", "synthetic/no_source/"))]

    def plant() -> None:
        storage.put(f"synthetic/{second}/manifests/release_date=2026-02-01/zz_one/{second}/manifest.json", b"{not json")
        storage.put(f"synthetic/{second}/manifests/release_date=2026-02-02/zz_two/{second}/manifest.json", b'{"objects": 1}')
        storage.requests.clear()

    return Scenario(
        {"tables": [first], "unsourced": ("no_source",)},
        {second: "not selected by this load", first: NO_STORED_COPY},
        ["--bootstrap-all", "--unsourced-tables", "no_source"],
        outside,
        plant,
    )


def changed_capture_with_exclusion(case: types.SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> Scenario:
    """The catalog begins with metadata published before load generations for two sourced tables, a third table of the map has no source object and is left
    out, and the sources hold a capture of the first table newer than the published generation: the recovery that the runbook documents combines both."""
    from scripts.lakehouse import run_bronze_e2e as e2e

    scenario = unsourced_table(case, monkeypatch)
    first, _ = f.BOTH
    storage: Any = bronze.S3Storage(task_role=True)  # the fake that unsourced_table put in its place
    e2e.store(storage, f"synthetic/{first}", first, "later", [(None, "new.csv", e2e.csv_bytes(["value"], [["new"]]))], "2026-02-01")
    storage.requests.clear()
    reasons = {table: reason for table, reason in scenario.reasons.items() if table != first}
    return Scenario({"tables": [first], "unsourced": ("no_source",)}, reasons, documented_load(case, ("no_source",)), scenario.outside, scenario.plant)


def documented_load(case: types.SimpleNamespace, unsourced: tuple[str, ...]) -> list[str]:
    """The load that step 1 of the Bronze runbook describes: ``--tables`` with the name of every table of the map that ``--unsourced-tables`` does not name, and
    ``--unsourced-tables`` with the names of the tables that have no source object."""
    sourced = [table["table"] for table in case.config["tables"] if table["table"] not in unsourced]
    return ["--tables", ",".join(sourced), *(["--unsourced-tables", ",".join(unsourced)] if unsourced else [])]


SCENARIOS = {
    "a changed capture": changed_capture,
    "a changed capture and a table left out for lack of a source": changed_capture_with_exclusion,
    "unchanged inputs and missing copies": unchanged_inputs_with_missing_copies,
    "unchanged inputs and a missing object": object_missing,
    "a table left out for lack of a source": unsourced_table,
}


def guards_pass_after(case: types.SimpleNamespace, tables: list[str]) -> bool:
    """Both silver guards on the copies the last load wrote (every table of ``tables``, each counted and named with that load's generation) and the
    metadata it published."""
    copies = [
        {
            "table_name": table,
            "_object_key": table,
            "loaded": True,
            "row_count": 1,
            "checksum_count": 1,
            "counted_snapshot": "9",
            "generation": case.state["copies"],
        }
        for table in tables
    ]
    return silver_guards(guard_lake(copies, case.state["rows"]), copies, tables) == [(True,)]


@pytest.mark.parametrize("fixture", sorted(SCENARIOS))
def test_a_refusal_names_each_table_and_why_prints_no_command_and_reads_nothing_outside_the_selection(
    fixture: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = harness(tmp_path, monkeypatch)
    scenario = SCENARIOS[fixture](case, monkeypatch)
    scenario.plant()
    before = copy.deepcopy(case.state["rows"])
    status, error = case.run(**scenario.request)
    check(status == 1 and "names no load generation" in error, f"{fixture}: the request is refused with a message, not a traceback: {status} {error}")
    check(case.writes == [] and case.loads == [] and case.backfilled == [] and case.state["rows"] == before, f"{fixture}: nothing is written")
    check(COMMAND_FLAGS.search(error) is None, f"{fixture}: the refusal prints no command: {error}")
    named = re.search(r"the metadata of (.+?) names? no load generation", error)
    check(named is not None and set(named.group(1).split(", ")) == set(scenario.reasons), f"{fixture}: it names exactly {sorted(scenario.reasons)}: {error}")
    for table, words in scenario.reasons.items():
        check(re.search(rf"\b{table}: [^;)]*{re.escape(words)}", error) is not None, f"{fixture}: {table} is named with its reason ({words}): {error}")
    check(RUNBOOK in error, f"{fixture}: it points to the recovery procedure of the runbook: {error}")
    check("manifest" not in error and "release_date" not in error and "synthetic/" not in error, f"{fixture}: it names no key and no value: {error}")
    check(scenario.outside() == [], f"{fixture}: requests outside the selection: {scenario.outside()}")


@pytest.mark.parametrize("fixture", sorted(SCENARIOS))
def test_the_load_the_runbook_documents_passes_after_the_refusal_and_both_silver_guards_pass_after_it(
    fixture: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = harness(tmp_path, monkeypatch)
    scenario = SCENARIOS[fixture](case, monkeypatch)
    status, error = case.run(**scenario.request)
    check(status == 1, f"{fixture}: the request is refused: {error}")
    status, error = case.invoke(scenario.procedure, tables_of_command(case, scenario.procedure))
    check(status == 0, f"{fixture}: the documented load does not refuse again: {error}")
    rows = case.state["rows"]
    check(None not in {row["load_generation"] for row in rows} and {row["load_generation"] for row in rows} == {case.state["copies"]}, f"{fixture}: stamped")
    check(guards_pass_after(case, list(f.BOTH)), f"{fixture}: both silver guards pass after the documented load")


def test_a_selected_legacy_table_can_be_settled_only_if_it_has_no_stored_copy() -> None:
    """A stored row cannot carry a non-null generation equal to the table's missing load generation."""
    rows = Rows([], ["table_name", "generation"])
    present = types.SimpleNamespace(catalog=types.SimpleNamespace(tableExists=lambda target: True), table=lambda target: rows)
    absent = types.SimpleNamespace(catalog=types.SimpleNamespace(tableExists=lambda target: False), table=lambda target: rows)
    functions = sys.modules["pyspark.sql.functions"] if "pyspark.sql.functions" in sys.modules else types.ModuleType("pyspark.sql.functions")
    read = LOADER_STEPS["copies_settled"]
    with pytest.MonkeyPatch.context() as patch:
        patch.setitem(sys.modules, "pyspark", types.ModuleType("pyspark"))
        patch.setitem(sys.modules, "pyspark.sql", types.ModuleType("pyspark.sql"))
        patch.setitem(sys.modules, "pyspark.sql.functions", functions)
        patch.setattr(functions, "col", lambda name: Column(lambda row: row[name]), raising=False)
        loads = {"one": None, "two": "current"}
        check(not read(absent, "bronze", ["one"], loads), "a missing copies table is never settled")
        for generation in (None, "current", "old"):
            for count in (0, 1, 2):
                data = [{"table_name": "two", "generation": "current"}] + [{"table_name": "one", "generation": generation}] * count
                rows = Rows(data, ["table_name", "generation"])
                check(read(present, "bronze", ["one", "two"], loads) == (count == 0), "a stored copy requires a generation")
                check(read(present, "bronze", ["two"], loads), "an unselected legacy table must not affect settlement")


def test_a_bootstrap_that_does_not_repair_the_missing_object_publishes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Why the runbook names ``--repair-tables`` for a table that lacks an object: the bootstrap alone loads no data, so its verification fails.
    case = harness(tmp_path, monkeypatch)
    object_missing(case, monkeypatch)
    before = copy.deepcopy(case.state["rows"])
    status, error = case.invoke(["--bootstrap-all"], list(f.BOTH))
    check(status == 1 and case.state["rows"] == before, f"the bootstrap alone fails its verification and publishes nothing: {status} {error}")


def test_the_bronze_runbook_documents_the_recovery_the_refusal_points_to() -> None:
    text = bronze.__doc__ or ""
    section = text[text.index(RUNBOOK) :] if RUNBOOK in text else ""
    check(section != "", "the module documentation has the recovery section")
    for flag in ("--tables", "--bootstrap-all", "--repair-tables", "--unsourced-tables"):
        check(flag in section, f"the recovery section names {flag}")
    step = re.search(r"^1\. (.+?)(?=^2\. )", section, re.S | re.M)
    check(
        step is not None and "--unsourced-tables" in step.group(1) and "not name" in step.group(1),
        "step 1 loads the tables that --unsourced-tables does not name",
    )


def test_a_table_named_in_both_tables_and_unsourced_tables_or_in_neither_is_refused_so_the_runbook_names_each_table_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = harness(tmp_path, monkeypatch)
    changed_capture_with_exclusion(case, monkeypatch)
    first, second = f.BOTH
    before = copy.deepcopy(case.state["rows"])
    status, error = case.invoke(["--tables", f"{first},{second},no_source", "--unsourced-tables", "no_source"], [first, second])
    check(status == 1 and "no_source: also requested" in error, f"a table both requested and left out is refused: {status} {error}")
    status, error = case.invoke(["--tables", f"{first},{second},no_source"], [first, second])
    check(status == 1 and "missing a committed bronze table" in error, f"a table of the map named in neither list is refused: {status} {error}")
    check(case.state["rows"] == before and not (case.writes or case.loads or case.backfilled), "neither refused load writes")


# --- the native scenarios judge the silver guards by the rule the SQL states ---


def guard_states(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]]:
    """Copies and metadata after a full load, and the states a failed or partial load leaves: each with the rows the guards read."""
    case = harness(tmp_path, monkeypatch)
    status, error = case.run()
    check(status == 0, error)
    metadata = case.state["rows"]
    copies = [
        {
            "table_name": table,
            "_object_key": table,
            "loaded": True,
            "row_count": 1,
            "checksum_count": 1,
            "counted_snapshot": "9",
            "generation": case.state["copies"],
        }
        for table in f.BOTH
    ]
    first = f.BOTH[0]

    def changed(rows: list[dict[str, Any]], table: str, **fields: Any) -> list[dict[str, Any]]:
        return [{**row, **fields} if row["table_name"] == table else row for row in rows]

    return {
        "a full load": (copies, metadata),
        "copies of another load": (changed(copies, first, generation="f" * 32), metadata),
        "copies that name no load": (changed(copies, first, generation=None), metadata),
        "metadata that names no load": (copies, changed(metadata, first, load_generation=None)),
        "metadata of two loads for one table": (
            copies,
            [*metadata, {**next(row for row in metadata if row["table_name"] == first), "load_generation": "f" * 32}],
        ),
        "metadata of two loads for a table without copies": (
            [row for row in copies if row["table_name"] != first],
            [*metadata, {**next(row for row in metadata if row["table_name"] == first), "load_generation": "f" * 32}],
        ),
        "metadata that names no load for a table without copies": (
            [row for row in copies if row["table_name"] != first],
            changed(metadata, first, load_generation=None),
        ),
        "an uncounted copy": (changed(copies, first, row_count=None), metadata),
        "a table without metadata": (copies, [row for row in metadata if row["table_name"] != first]),
    }


def test_the_native_scenarios_judge_the_silver_guards_as_the_sql_does(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.lakehouse import run_bronze_e2e as e2e

    duckdb: Any = importlib.import_module("duckdb")
    seen = set()
    for label, (copies, metadata) in guard_states(tmp_path, monkeypatch).items():
        try:
            silver_guards(guard_lake(copies, metadata), copies, list(f.BOTH))
            sql_passes = True
        except (sql.Refused, duckdb.Error):
            sql_passes = False
        seen.add(sql_passes)
        check(e2e.silver_guards_pass(copies, metadata, list(f.BOTH)) is sql_passes, f"{label}: the SQL says {sql_passes}")
    check(seen == {True, False}, "the states cover a pass and refusals")
